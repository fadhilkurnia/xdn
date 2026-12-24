#!/bin/bash
# Maps the XDN_CLUSTER_* contract onto PostgreSQL streaming replication with a
# fixed primary:
#   XDN_CLUSTER_ORDINAL    0 = primary, N > 0 = hot standby named s<N>
#   XDN_CLUSTER_SIZE       member count; the primary creates slots s1..s(N-1)
#   XDN_CLUSTER_PEER_PORT  postgres port (replication and clients share it)
#   XDN_PG_SYNC_MODE       async | any1..any9 | all (primary only; see init script)
#
# First bootstrap vs restart is decided by the data dir: an empty dir is
# bootstrapped (initdb on the primary, pg_basebackup from replica-0 on a
# standby); a dir with PG_VERSION is just started again, which is what a
# relocated member looks like (the joiner inherits the departing member's
# data dir, overlay alias and therefore its slot and application_name).
set -eu
: "${XDN_CLUSTER_ORDINAL:?XDN_CLUSTER_ORDINAL is required}"
: "${XDN_CLUSTER_SIZE:?XDN_CLUSTER_SIZE is required}"
PORT="${XDN_CLUSTER_PEER_PORT:-5432}"
export PGDATA="${PGDATA:-/var/lib/postgresql/data}"
export POSTGRES_USER="${POSTGRES_USER:-xdn}"
export POSTGRES_PASSWORD="${POSTGRES_PASSWORD:-xdnpass123}"
export POSTGRES_DB="${POSTGRES_DB:-bw}"
REPL_USER="${XDN_PG_REPL_USER:-replicator}"
REPL_PASSWORD="${XDN_PG_REPL_PASSWORD:-replpass}"
PRIMARY_HOST="replica-0"
ME="s${XDN_CLUSTER_ORDINAL}"

# One configuration for every role; the acknowledgment mode lives in
# postgresql.auto.conf (ALTER SYSTEM by the init script on the primary).
# Slots keep WAL for a standby that is down or being relocated, bounded by
# max_slot_wal_keep_size so a standby lost for good cannot fill the disk.
PG_ARGS=(
  -c listen_addresses='*'
  -c port="$PORT"
  -c wal_level=replica
  -c max_wal_senders=10
  -c max_replication_slots=10
  -c hot_standby=on
  -c hot_standby_feedback=on
  -c synchronous_commit=on
  -c wal_keep_size=512MB
  -c max_slot_wal_keep_size=8GB
  -c wal_sender_timeout=10s
  -c wal_receiver_timeout=10s
  -c shared_buffers=256MB
  -c log_min_messages=warning
  -c log_line_prefix='%m [%p] '
)

if [ -s "$PGDATA/PG_VERSION" ]; then
  echo "xdn-postgres: $ME restart with preserved data (role: $([ -f "$PGDATA/standby.signal" ] && echo standby || echo primary))"
  exec docker-entrypoint.sh postgres "${PG_ARGS[@]}"
fi

if [ "$XDN_CLUSTER_ORDINAL" = "0" ]; then
  echo "xdn-postgres: $ME first bootstrap as primary (sync mode ${XDN_PG_SYNC_MODE:-async})"
  # initdb + /docker-entrypoint-initdb.d/00-xdn-replication.sh, then postgres
  exec docker-entrypoint.sh postgres "${PG_ARGS[@]}"
fi

echo "xdn-postgres: $ME first bootstrap as standby of $PRIMARY_HOST:$PORT"
until pg_isready -h "$PRIMARY_HOST" -p "$PORT" -U "$POSTGRES_USER" -q; do sleep 2; done
# the primary's init script must have created the role and the slot
export PGPASSWORD="$REPL_PASSWORD"
until PGCONNECT_TIMEOUT=5 psql -h "$PRIMARY_HOST" -p "$PORT" -U "$REPL_USER" -d postgres -Atqc \
    "SELECT 1 FROM pg_replication_slots WHERE slot_name='$ME'" 2>/dev/null | grep -q 1; do
  sleep 2
done
# a failed earlier attempt may have left a partial copy behind
find "$PGDATA" -mindepth 1 -delete 2>/dev/null || true
# -R writes standby.signal and primary_conninfo (with this application_name) plus
# primary_slot_name into postgresql.auto.conf; both survive a relocation.
until pg_basebackup \
    -d "host=$PRIMARY_HOST port=$PORT user=$REPL_USER application_name=$ME" \
    -D "$PGDATA" -R -X stream -S "$ME" -c fast --no-password; do
  echo "xdn-postgres: $ME pg_basebackup failed, retrying"
  find "$PGDATA" -mindepth 1 -delete 2>/dev/null || true
  sleep 3
done
unset PGPASSWORD
echo "xdn-postgres: $ME base backup done, starting as hot standby"
exec docker-entrypoint.sh postgres "${PG_ARGS[@]}"
