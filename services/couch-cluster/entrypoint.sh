#!/bin/bash
# Maps the XDN_CLUSTER_* contract onto CouchDB in ASYNC (master-master) mode:
#   XDN_CLUSTER_SELF    this member's replica-N alias
#   XDN_CLUSTER_PEERS   all members; this node pulls from each of the others
#
# Each member runs standalone (single_node=true, so _users/_replicator exist),
# and a background loop creates one CONTINUOUS PULL replication per peer into
# the local `bw` database. Pull-per-peer (rather than push) means every node
# converges on its own schedule with no coordination at write time.
set -eu
: "${XDN_CLUSTER_SELF:?XDN_CLUSTER_SELF is required}"
: "${XDN_CLUSTER_PEERS:?XDN_CLUSTER_PEERS is required}"

USER_NAME="${COUCHDB_USER:-admin}"
PASS="${COUCHDB_PASSWORD:-xdnpass123}"
DB="${XDN_COUCH_DB:-bw}"
PORT=5984
LOCAL="http://127.0.0.1:${PORT}"
AUTH="-u ${USER_NAME}:${PASS}"

# single_node=true makes a standalone node create its system databases and
# skips the cluster-setup wizard; bind 0.0.0.0 so peers can pull from us.
cat > /opt/couchdb/etc/local.d/xdn.ini <<INI
[couchdb]
single_node=true
[chttpd]
bind_address=0.0.0.0
[admins]
${USER_NAME} = ${PASS}
[replicator]
; keep the changes feeds steady for the measurement window
interval = 5000
INI

setup() {
  # wait for the local node, then create the db and one continuous pull per peer
  for _ in $(seq 1 120); do
    curl -fsS -u "${USER_NAME}:${PASS}" "$LOCAL/_up" >/dev/null 2>&1 && break
    sleep 2
  done
  # system databases first: single_node=true did not reliably create them,
  # and _replicator must exist before any replication can be registered.
  for sys_db in _users _replicator _global_changes; do
    curl -fsS -u "${USER_NAME}:${PASS}" -X PUT "$LOCAL/${sys_db}?n=1&q=1" >/dev/null 2>&1 || true
  done
  curl -fsS -u "${USER_NAME}:${PASS}" -X PUT "$LOCAL/${DB}?n=1&q=1" >/dev/null 2>&1 || true

  for peer in $(echo "$XDN_CLUSTER_PEERS" | tr ',' ' '); do
    [ "$peer" = "$XDN_CLUSTER_SELF" ] && continue
    # Retry: a peer may still be booting. Replication docs are idempotent by _id.
    ( i=0
      while [ "$i" -lt 60 ]; do
        i=$((i+1))
        if curl -fsS -u "${USER_NAME}:${PASS}" -X PUT \
             "$LOCAL/_replicator/xdn-pull-$peer" \
             -H 'Content-Type: application/json' \
             -d "{\"_id\":\"xdn-pull-$peer\",\"source\":\"http://${USER_NAME}:${PASS}@${peer}:${PORT}/${DB}\",\"target\":\"http://${USER_NAME}:${PASS}@127.0.0.1:${PORT}/${DB}\",\"continuous\":true,\"create_target\":false}" \
             >/dev/null 2>&1; then
          echo "xdn-couch: continuous pull from $peer established"
          exit 0
        fi
        sleep 3
      done
      echo "xdn-couch: WARNING could not establish pull from $peer after 60 tries" >&2 ) &
  done
  wait
}

echo "xdn-couch: self=$XDN_CLUSTER_SELF peers=$XDN_CLUSTER_PEERS db=$DB (async pull mesh)"
setup &

exec /docker-entrypoint.sh /opt/couchdb/bin/couchdb
