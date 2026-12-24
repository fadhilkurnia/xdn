#!/usr/bin/env bash
# Maps the XDN_CLUSTER_* env contract (set by `xdn cluster launch`) onto MySQL 8
# Group Replication. XDN provides identity + overlay networking (stable replica-N
# hostnames); MySQL handles its own (single-primary) consensus inside the group.
#
# Required env (provided by XdnGigapaxosApp.initContainerizedClusterService):
#   XDN_CLUSTER_ORDINAL   this replica's 0-based ordinal  -> server_id, bootstrap-or-join
#   XDN_CLUSTER_SIZE      total cluster size              (informational)
#   XDN_CLUSTER_SELF      stable hostname (replica-N)     -> report_host, local_address
#   XDN_CLUSTER_PEERS     comma-separated replica names   -> group_seeds
#   XDN_CLUSTER_PEER_PORT GR group-communication port (default 33061; NOT the 3306 client port)
#   XDN_CLUSTER_PHASE     "bootstrap" on epoch 0, "join" when added later
#   MYSQL_ROOT_PASSWORD   root password (also what the WordPress sidecar connects with)
#
# First boot vs restart: a member whose data dir already carries the marker written below
# (container restart, or an identity-preserving relocation where the joiner inherits the
# departing member's data dir and replica-N alias) keeps its GTID history and simply rejoins
# the group with a plain START GROUP_REPLICATION, whatever its ordinal or phase. Re-running
# the first-boot path there (RESET MASTER, and for ordinal 0 a fresh bootstrap) would fork
# the group: the relocated ordinal 0 would form a second group under the same name and the
# other members would be refused for carrying transactions that group never saw.
#
# Optional:
#   XDN_MYSQL_GROUP_UUID, XDN_MYSQL_REPL_USER, XDN_MYSQL_REPL_PASSWORD, XDN_MYSQL_DATABASE
#
# Why the dance below (RESET MASTER, recovery user with sql_log_bin=0): the stock mysql
# init creates system objects under gtid_mode=ON, so each freshly-initialized node has a
# different GTID_EXECUTED. Group Replication refuses to let a joiner in if it carries
# transactions the group never saw. Clearing GTIDs on every node right before START makes
# them all start from an empty, compatible history; the group's data (the app database) is
# then created once on the primary and replicated out.
set -euo pipefail

: "${XDN_CLUSTER_ORDINAL:?XDN_CLUSTER_ORDINAL is required}"
: "${XDN_CLUSTER_SELF:?XDN_CLUSTER_SELF is required}"
: "${XDN_CLUSTER_PEERS:?XDN_CLUSTER_PEERS is required}"
: "${MYSQL_ROOT_PASSWORD:?MYSQL_ROOT_PASSWORD is required}"

PEER_PORT="${XDN_CLUSTER_PEER_PORT:-33061}"
PHASE="${XDN_CLUSTER_PHASE:-bootstrap}"
GROUP_UUID="${XDN_MYSQL_GROUP_UUID:-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee}"
REPL_USER="${XDN_MYSQL_REPL_USER:-xdnrepl}"
REPL_PW="${XDN_MYSQL_REPL_PASSWORD:-xdnreplpass}"
APP_DB="${XDN_MYSQL_DATABASE:-wordpress}"
SERVER_ID="$(( XDN_CLUSTER_ORDINAL + 1 ))"

# group_seeds = "replica-0:33061,replica-1:33061,..."
SEEDS=""
old_ifs="$IFS"; IFS=,
for name in $XDN_CLUSTER_PEERS; do
  entry="${name}:${PEER_PORT}"
  SEEDS="${SEEDS:+$SEEDS,}$entry"
done
IFS="$old_ifs"

cat > /etc/mysql/conf.d/zz-xdn-group-replication.cnf <<EOF
[mysqld]
server_id                         = ${SERVER_ID}
gtid_mode                         = ON
enforce_gtid_consistency          = ON
binlog_checksum                   = NONE
log_bin                           = binlog
relay_log                         = relay-bin
log_replica_updates               = ON
binlog_format                     = ROW
report_host                       = ${XDN_CLUSTER_SELF}
plugin_load_add                         = group_replication.so
# The "loose-" prefix is essential: during the stock image's "mysqld --initialize" phase the
# group_replication plugin is not loaded yet, so without it these would be fatal "unknown
# variable" errors and mysqld would crash-loop. With it, they are warnings until the plugin
# loads on real startup.
loose-group_replication_group_name      = ${GROUP_UUID}
loose-group_replication_local_address   = ${XDN_CLUSTER_SELF}:${PEER_PORT}
loose-group_replication_group_seeds     = ${SEEDS}
loose-group_replication_start_on_boot   = OFF
loose-group_replication_bootstrap_group = OFF
# Let distributed recovery fetch the donor's public key so caching_sha2_password auth works
# over the (non-TLS) recovery connection. This is a system variable — it canNOT be set via
# CHANGE REPLICATION SOURCE on the recovery channel (that fails with ER 3139).
loose-group_replication_recovery_get_public_key = ON
# Slow hosts (CI runners with 3 concurrent members) can exhaust the default
# distributed-recovery budget (10 tries x 60s apart) and land the joiner in the
# terminal ERROR state. Retry more times, faster, to ride out a busy donor.
loose-group_replication_recovery_retry_count        = 30
loose-group_replication_recovery_reconnect_interval = 10
loose-group_replication_exit_state_action        = READ_ONLY
# keep memory modest: up to N of these run on one CI runner alongside the JVM
innodb_buffer_pool_size           = 128M
performance_schema                = ON
EOF

# Optional multi-primary mode (XDN_MYSQL_MULTI_PRIMARY=1): every member
# accepts writes under certification-based conflict detection. Used by the
# dumb-frontend measurement pods, where each shim only ever talks to its
# co-located member; default stays single-primary (the WordPress pod shape).
if [ "${XDN_MYSQL_MULTI_PRIMARY:-0}" = "1" ]; then
  cat >> /etc/mysql/conf.d/zz-xdn-group-replication.cnf <<EOF
loose-group_replication_single_primary_mode          = OFF
loose-group_replication_enforce_update_everywhere_checks = ON
EOF
fi

MARKER="${XDN_MYSQL_DATADIR:-/var/lib/mysql}/.xdn-gr-configured"
if [ -f "$MARKER" ]; then
  echo "[xdn-mysql] ${XDN_CLUSTER_SELF} server_id=${SERVER_ID} restart with preserved data (marker present): rejoining, phase=${PHASE} ignored"
  # A restarted member must not accept client writes before it is back in the group:
  # on a relocation the HTTP shim is reachable as soon as mysqld listens, and a write
  # committed outside the group (local server UUID) makes the member unjoinable for
  # good ("contains transactions not present in the group"), after which its join
  # retries stall the whole group with a view change every few seconds (2026-11-15).
  # The plugin lifts super_read_only itself once the member is ONLINE (multi-primary)
  # and sets it again on exit (exit_state_action=READ_ONLY). Only on the restart path:
  # the first boot runs the official image's initialization, which needs a writable
  # server, and the first boot ends with RESET MASTER before joining anyway.
  cat >> /etc/mysql/conf.d/zz-xdn-group-replication.cnf <<EOF
super_read_only                   = ON
EOF
else
  echo "[xdn-mysql] ${XDN_CLUSTER_SELF} server_id=${SERVER_ID} first boot phase=${PHASE} seeds=${SEEDS}"
fi

# Hand off to the stock entrypoint to initialize the datadir + root password, in the
# background. We deliberately do NOT set MYSQL_DATABASE — the app DB is created once on the
# primary after the group is up so it replicates with a clean GTID.
docker-entrypoint.sh mysqld &
MYSQLD_PID=$!

# All admin SQL goes over TCP so we never accidentally talk to the stock entrypoint's
# temporary (skip-networking) init server — only the real server listens on 3306.
mysql_tcp() { mysql --protocol=tcp -h127.0.0.1 -uroot -p"${MYSQL_ROOT_PASSWORD}" -N -B -e "$1"; }

echo "[xdn-mysql] waiting for mysqld to accept TCP connections ..."
ready=0
for _ in $(seq 1 150); do
  if mysqladmin --protocol=tcp -h127.0.0.1 -uroot -p"${MYSQL_ROOT_PASSWORD}" ping >/dev/null 2>&1; then
    ready=1; break
  fi
  if ! kill -0 "$MYSQLD_PID" 2>/dev/null; then
    echo "[xdn-mysql] mysqld exited during startup" >&2; wait "$MYSQLD_PID"; exit 1
  fi
  sleep 2
done
[ "$ready" = 1 ] || { echo "[xdn-mysql] timed out waiting for mysqld" >&2; exit 1; }

join_group() {
  # Stagger joiners by ordinal so they do not all race distributed recovery
  # against the same donor at once — simultaneous recovery from one donor is
  # a common way for the loser to exhaust its retries on a slow host.
  [ -f "$MARKER" ] || sleep "$(( XDN_CLUSTER_ORDINAL * 5 ))"   # seed stagger is a first-boot thing
  echo "[xdn-mysql] joining the group (retrying until the seed is reachable)"
  # 6 min: at larger cluster sizes many joiners race distributed recovery
  # against the same donors and later ordinals wait through several rounds.
  # super_read_only is forced ON first: a START that is refused (or a member that later
  # errors out of the group) must not fall back to accepting local writes, which in
  # multi-primary mode would commit transactions the group never saw and keep the member
  # out for good.
  joined=0
  for _ in $(seq 1 120); do
    if mysql_tcp "SET GLOBAL super_read_only=ON; START GROUP_REPLICATION;" 2>/dev/null; then joined=1; break; fi
    sleep 3
  done
  [ "$joined" = 1 ] || echo "[xdn-mysql] WARNING: START GROUP_REPLICATION never succeeded" >&2
}

state="$(mysql_tcp "SELECT MEMBER_STATE FROM performance_schema.replication_group_members WHERE MEMBER_HOST='${XDN_CLUSTER_SELF}'" 2>/dev/null || true)"
if [ -f "$MARKER" ]; then
  # Restart or relocation with the data dir intact: never RESET MASTER, never bootstrap.
  [ "$state" = "ONLINE" ] || [ "$state" = "RECOVERING" ] || join_group
elif [ "$state" != "ONLINE" ] && [ "$state" != "RECOVERING" ]; then
  echo "[xdn-mysql] configuring group replication recovery user + channel"
  mysql_tcp "SET GLOBAL super_read_only=ON;"
  # Recovery user is local to each node (sql_log_bin=0 -> no GTID), so creating it can't
  # desync GTID histories. The caching_sha2 public-key fetch needed for non-TLS recovery is
  # enabled via the group_replication_recovery_get_public_key system variable (see config above).
  mysql_tcp "SET GLOBAL super_read_only=OFF;
             SET SESSION sql_log_bin=0;
             CREATE USER IF NOT EXISTS '${REPL_USER}'@'%' IDENTIFIED BY '${REPL_PW}';
             GRANT REPLICATION SLAVE, BACKUP_ADMIN, GROUP_REPLICATION_STREAM ON *.* TO '${REPL_USER}'@'%';
             FLUSH PRIVILEGES;
             SET SESSION sql_log_bin=1;"
  mysql_tcp "CHANGE REPLICATION SOURCE TO SOURCE_USER='${REPL_USER}', SOURCE_PASSWORD='${REPL_PW}' FOR CHANNEL 'group_replication_recovery';"

  # Clear the GTIDs the stock init generated so every node starts from a compatible history.
  mysql_tcp "RESET MASTER;"
  mysql_tcp "SET GLOBAL super_read_only=ON;"
  touch "$MARKER"   # from here on this data dir is a configured member: restarts only rejoin

  if [ "${XDN_CLUSTER_ORDINAL}" = "0" ] && [ "${PHASE}" = "bootstrap" ]; then
    echo "[xdn-mysql] bootstrapping the group"
    mysql_tcp "SET GLOBAL group_replication_bootstrap_group=ON;
               START GROUP_REPLICATION;
               SET GLOBAL group_replication_bootstrap_group=OFF;"
    # Create the app database once, on the bootstrap node, so it replicates
    # out. The member stays super-read-only until it reaches ONLINE (the
    # window is longest in multi-primary mode); a premature CREATE dies with
    # ER 1290 and, under set -e, would kill this entrypoint and restart the
    # container mid-formation — which also strands the netns-sharing
    # sidecars in the dead namespace. Retry until writable instead.
    created=0
    for _ in $(seq 1 90); do
      if mysql_tcp "CREATE DATABASE IF NOT EXISTS \`${APP_DB}\`;" 2>/dev/null; then
        # Optional KV schema for the measurement pods (XDN_MYSQL_KV_TABLE=1).
        # Schema is the SERVICE's job, created once here in-group: a sidecar
        # issuing DDL races group configuration — a joiner is briefly
        # writable before START GROUP_REPLICATION engages super_read_only,
        # and DDL landing in that window becomes a local GTID that diverges
        # the member from the group forever (ER "contains transactions not
        # present in the group").
        if [ "${XDN_MYSQL_KV_TABLE:-0}" = "1" ]; then
          mysql_tcp "CREATE TABLE IF NOT EXISTS \`${APP_DB}\`.kv
                     (k VARCHAR(190) PRIMARY KEY, v BLOB);" 2>/dev/null || continue
        fi
        created=1; break
      fi
      sleep 2
    done
    [ "$created" = 1 ] || \
      echo "[xdn-mysql] WARNING: app db not created (member never became writable)" >&2
  else
    join_group
  fi
fi

# Supervise group membership for the life of the container. START GROUP_REPLICATION
# can be accepted and the member still land in the terminal ERROR state later (e.g.
# distributed recovery exhausted its retries); nothing in MySQL retries a terminal
# member, so re-issue STOP/START whenever the member sits outside ONLINE/RECOVERING
# for two consecutive checks (one bad reading may just be a transient query failure,
# and needlessly bouncing a healthy member would drop it from the group). Never
# re-bootstraps — a plain START either rejoins the existing group or fails harmlessly.
(
  bad=0
  while true; do
    sleep 10
    st="$(mysql_tcp "SELECT MEMBER_STATE FROM performance_schema.replication_group_members WHERE MEMBER_HOST='${XDN_CLUSTER_SELF}'" 2>/dev/null || true)"
    case "$st" in
      ONLINE|RECOVERING) bad=0 ;;
      *)
        bad=$((bad + 1))
        if [ "$bad" -ge 2 ]; then
          echo "[xdn-mysql] supervisor: member state '${st:-<none>}'; retrying START GROUP_REPLICATION"
          mysql_tcp "STOP GROUP_REPLICATION;" >/dev/null 2>&1 || true
          mysql_tcp "SET GLOBAL super_read_only=ON; START GROUP_REPLICATION;" >/dev/null 2>&1 || true
          bad=0
        fi
        ;;
    esac
  done
) &

# Report final membership state (best effort; informational).
for _ in $(seq 1 60); do
  st="$(mysql_tcp "SELECT MEMBER_STATE FROM performance_schema.replication_group_members WHERE MEMBER_HOST='${XDN_CLUSTER_SELF}'" 2>/dev/null || true)"
  if [ "$st" = "ONLINE" ]; then echo "[xdn-mysql] ${XDN_CLUSTER_SELF} is ONLINE"; break; fi
  sleep 2
done

# Keep mysqld in the foreground so the container lives as long as the server does.
wait "$MYSQLD_PID"
