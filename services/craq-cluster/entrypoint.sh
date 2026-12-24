#!/bin/sh
# Maps the XDN_CLUSTER_* contract onto go-craq:
#   XDN_CLUSTER_ORDINAL   0 also runs the coordinator
#   XDN_CLUSTER_SELF      replica-N; the node's PUBLIC address peers dial
#   XDN_CLUSTER_PEERS     first peer (replica-0) hosts the coordinator
#   XDN_CLUSTER_PEER_PORT node RPC port (default 1235)
set -eu
: "${XDN_CLUSTER_SELF:?XDN_CLUSTER_SELF is required}"
: "${XDN_CLUSTER_PEERS:?XDN_CLUSTER_PEERS is required}"

ORD="${XDN_CLUSTER_ORDINAL:-0}"
NODE_PORT="${XDN_CLUSTER_PEER_PORT:-1235}"
CDR_PORT="${CRAQ_COORDINATOR_PORT:-1234}"
HEAD=$(echo "$XDN_CLUSTER_PEERS" | cut -d, -f1)
DATA="${CRAQ_DATA_DIR:-/craq-data}"
mkdir -p "$DATA" 2>/dev/null || true

# The coordinator lives with ordinal 0. NOTE: cmd/coordinator dereferences
# flag.String BEFORE flag.Parse, so its -a flag never takes effect and it
# always listens on :1234 — hence CDR_PORT is fixed at the default rather
# than passed in.
if [ "$ORD" = "0" ]; then
  echo "xdn-craq: starting coordinator on :$CDR_PORT"
  craq-coordinator &
  sleep 2
fi

# Chain order == join order, so stagger by ordinal to make the chain come out
# head=replica-0 ... tail=replica-N-1 deterministically.
STAGGER=$(( ORD * 4 ))
if [ "$STAGGER" -gt 0 ]; then
  echo "xdn-craq: ordinal $ORD waiting ${STAGGER}s so the chain forms in ordinal order"
  sleep "$STAGGER"
fi

echo "xdn-craq: node self=$XDN_CLUSTER_SELF:$NODE_PORT coordinator=$HEAD:$CDR_PORT"
# -a listen on all addresses, -p the overlay address the coordinator and the
# neighbouring nodes dial (the container hostname is NOT the replica alias).
exec craq-node \
  -a ":$NODE_PORT" \
  -p "$XDN_CLUSTER_SELF:$NODE_PORT" \
  -c "$HEAD:$CDR_PORT" \
  -f "$DATA/craq.db"
