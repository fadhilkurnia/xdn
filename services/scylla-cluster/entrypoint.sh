#!/bin/bash
# Maps the XDN_CLUSTER_* contract onto ScyllaDB:
#   XDN_CLUSTER_SELF       replica-N overlay alias -> listen/broadcast address
#   XDN_CLUSTER_PEERS      ALL peers -> seed list
#   XDN_CLUSTER_PEER_PORT  storage (gossip/streaming) port, default 7000
#   XDN_CLUSTER_ORDINAL    -> deterministic initial_token
#
# The container's own hostname resolves to the bridge IP first (dual-homed
# networking), so the overlay address peers can dial must come from the
# replica-N alias through Docker's embedded DNS.
set -eu
: "${XDN_CLUSTER_SELF:?XDN_CLUSTER_SELF is required}"
: "${XDN_CLUSTER_PEERS:?XDN_CLUSTER_PEERS is required}"

PEER_PORT="${XDN_CLUSTER_PEER_PORT:-7000}"
ORD="${XDN_CLUSTER_ORDINAL:-0}"
SIZE="${XDN_CLUSTER_SIZE:-3}"

resolve() {
  local ip
  for _ in $(seq 1 30); do
    ip=$(getent ahostsv4 "$1" 2>/dev/null | awk '/STREAM/{print $1; exit}') || true
    [ -z "${ip:-}" ] && ip=$(getent hosts "$1" | awk '$1 ~ /^[0-9]+\./ {print $1; exit}')
    [ -n "${ip:-}" ] && { echo "$ip"; return 0; }
    sleep 1
  done
  echo "failed to resolve $1" >&2
  return 1
}

SELF_IP=$(resolve "$XDN_CLUSTER_SELF")
# SEED = replica-0 ONLY, exactly like services/cassandra-cluster.
#
# Listing all five peers as seeds DEADLOCKS Scylla 6.x's Raft group0
# discovery: every member waits to contact the other seeds before deciding
# who founds group0, so nobody ever does and all five sit in
# "entering STARTING mode" forever (measured, twice). With a single seed,
# replica-0 logs "setup_group0: we're the only member of the cluster",
# founds group0 and reaches "init - serving" in under a second; the others
# then discover it and join.
SEED_NAME=$(echo "$XDN_CLUSTER_PEERS" | cut -d, -f1)
SEEDS=$(resolve "$SEED_NAME")

# Private conf tree: /etc/scylla in the image is owned by the scylla user and
# we run as an arbitrary non-root uid, so edits must happen on a copy we own.
# scylla honours SCYLLA_CONF for the directory holding scylla.yaml AND the
# snitch's cassandra-rackdc.properties.
export SCYLLA_CONF=/tmp/xdn-scyllaconf
mkdir -p "$SCYLLA_CONF"
cp -a /etc/scylla/. "$SCYLLA_CONF"/ 2>/dev/null || true
chmod -R u+w "$SCYLLA_CONF"

# dc1/rack1 so the shared cassandra-http shim's
# NetworkTopologyStrategy{'dc1': RF} keyspace is valid here unchanged
# (scylla's default SimpleSnitch would name the DC "datacenter1").
cat > "$SCYLLA_CONF/cassandra-rackdc.properties" <<RACKDC
dc=dc1
rack=rack1
RACKDC

# Scylla 6.x assigns token ranges through its Raft topology coordinator, so
# the deterministic-token + auto_bootstrap=false trick the cassandra-cluster
# image needs is NOT used here (it actively breaks the raft join). Instead
# give group0 a clear founder: ordinal 0 starts immediately and the others
# wait, so replica-0 establishes group0 before anyone tries to join it.
# Measured: with all five starting at once and auto-bootstrap disabled, every
# member hung in "entering STARTING mode" indefinitely.
STAGGER=$(( ORD * 15 ))
if [ "$STAGGER" -gt 0 ]; then
  echo "xdn-scylla: ordinal $ORD waiting ${STAGGER}s for replica-0 to establish raft group0"
  sleep "$STAGGER"
fi

echo "xdn-scylla: self=$XDN_CLUSTER_SELF ($SELF_IP) ord=$ORD/$SIZE"
echo "xdn-scylla: seed=$SEED_NAME ($SEEDS) conf=$SCYLLA_CONF"

# --developer-mode 1 skips the AIO/disk/clocksource production checks (no
# dedicated NVMe queue in a container), --overprovisioned 1 stops seastar
# from pinning/spinning as if it owned the box, and --smp 2 --memory 2G keeps
# five members comfortably inside one lab host.
exec /usr/bin/scylla \
  --options-file "$SCYLLA_CONF/scylla.yaml" \
  --workdir /var/lib/scylla \
  --listen-address "$SELF_IP" \
  --broadcast-address "$SELF_IP" \
  --broadcast-rpc-address "$SELF_IP" \
  --rpc-address 0.0.0.0 \
  --api-address 127.0.0.1 \
  --seed-provider-parameters "seeds=$SEEDS" \
  --endpoint-snitch GossipingPropertyFileSnitch \
  --cluster-name xdn-scylla \
  --storage-port="$PEER_PORT" \
  --developer-mode=1 \
  --overprovisioned \
  --smp=2 \
  --memory=2G \
  --default-log-level=info \
  --log-to-stdout=1
