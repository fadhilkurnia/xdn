#!/bin/bash
# Maps the XDN_CLUSTER_* contract onto a Hibari release (chain replication).
#
#   XDN_CLUSTER_SELF       replica-N alias -> this node's erlang name
#   XDN_CLUSTER_PEERS      all members in ordinal order -> the chain order
#   XDN_CLUSTER_PEER_PORT  pinned erlang distribution port
#   XDN_CLUSTER_ORDINAL    0 also runs the one-shot cluster bootstrap
#
# Erlang long names need a dotted host, so each node is hibari@<overlay IPv4>
# (replica-N has no dot). The alias is resolved through Docker's embedded DNS
# because the container's own hostname maps to the BRIDGE ip, which peers
# cannot reach.
set -u
BASE=/src/rel/hibari
: "${XDN_CLUSTER_SELF:?XDN_CLUSTER_SELF is required}"
: "${XDN_CLUSTER_PEERS:?XDN_CLUSTER_PEERS is required}"
ORD="${XDN_CLUSTER_ORDINAL:-0}"
SIZE="${XDN_CLUSTER_SIZE:-5}"
DIST_PORT="${XDN_CLUSTER_PEER_PORT:-9100}"
HTTP_PORT="${XDN_HIBARI_HTTP_PORT:-8080}"

VSN=$(awk '{print $2}' "$BASE/releases/start_erl.data")
ERTS=$(awk '{print $1}' "$BASE/releases/start_erl.data")

# XDN bind-mounts the host /etc/passwd, so this uid's home (/users/<user>)
# does not exist inside the container. Erlang's run_erl and escript write
# there; Riak hit exactly this and every riak-admin call reported "Node did
# not respond to ping!". Point HOME somewhere writable.
export HOME="$BASE"

resolve() {
  local ip
  for _ in $(seq 1 60); do
    ip=$(getent ahostsv4 "$1" 2>/dev/null | awk '/STREAM/{print $1; exit}')
    if [ -z "${ip:-}" ]; then
      ip=$(getent hosts "$1" 2>/dev/null | awk '$1 ~ /^[0-9]+\./{print $1; exit}')
    fi
    if [ -n "${ip:-}" ]; then echo "$ip"; return 0; fi
    sleep 1
  done
  echo "failed to resolve $1" >&2
  return 1
}

SELF_IP=$(resolve "$XDN_CLUSTER_SELF") || exit 1
SELF_NODE="hibari@${SELF_IP}"

# Chain order == ordinal order: XDN_CLUSTER_PEERS is replica-0..replica-N-1,
# so the brick list handed to bootstrap puts replica-0 at the chain HEAD.
NODES=""
ERL_LIST=""
for name in $(echo "$XDN_CLUSTER_PEERS" | tr ',' ' '); do
  pip=$(resolve "$name") || exit 1
  if [ -z "$NODES" ]; then NODES="hibari@${pip}"; else NODES="$NODES hibari@${pip}"; fi
  if [ -z "$ERL_LIST" ]; then ERL_LIST="'hibari@${pip}'"; else ERL_LIST="$ERL_LIST,'hibari@${pip}'"; fi
done

echo "xdn-hibari: self=$XDN_CLUSTER_SELF ($SELF_NODE) ord=$ORD/$SIZE dist_port=$DIST_PORT"
echo "xdn-hibari: chain order: $NODES"

mkdir -p "$BASE/data/brick" "$BASE/log" "$BASE/tmp" 2>/dev/null || true

# ---- vm.args: node name and pinned distribution port
VA="$BASE/releases/$VSN/vm.args"
sed -i "s|^-name .*|-name ${SELF_NODE}|" "$VA"
if ! grep -q 'inet_dist_listen_min' "$VA"; then
  printf '\n-kernel inet_dist_listen_min %s inet_dist_listen_max %s\n-pa %s/lib/xdn_kv/ebin\n' \
    "$DIST_PORT" "$DIST_PORT" "$BASE" >> "$VA"
fi

# ---- sys.config: admin-server failover list + partition detector
# The stock file carries ['hibari@127.0.0.1'] in BOTH kernel's {distributed,
# [{gdss_admin,...}]} (the admin server's node list) and partition_detector's
# network_monitor_monitored_nodes. Replace with the real five.
SC="$BASE/releases/$VSN/sys.config"
sed -i "s|\['hibari@127\.0\.0\.1'\]|[${ERL_LIST}]|g" "$SC"
# The stock partition detector is hardwired to 127.0.0.1 for both networks and
# enabled; with five real nodes it mis-detects partitions and can take bricks
# down mid-measurement. No split-brain scenario is under test tonight.
sed -i "s|{network_monitor_enable, *true}|{network_monitor_enable, false}|" "$SC"
sed -i "s|\"127\.0\.0\.1\"|\"${SELF_IP}\"|g" "$SC"

echo "xdn-hibari: vm.args ->"
grep -E '^-name|^-setcookie|inet_dist|^-pa' "$VA" | sed 's/^/    /'

cd "$BASE" || exit 1

NT_ARGS="-name ${SELF_NODE} -setcookie hibari"
nt() {
  "$BASE/erts-$ERTS/bin/escript" "$BASE/erts-$ERTS/bin/nodetool" $NT_ARGS "$@"
}

# The HTTP KV frontend is started BY RPC once the node is up, not from
# vm.args -eval: at -eval time the module is not loaded yet and the resulting
# undef aborts the boot ("init terminating in do_boot"), leaving the node
# crash-looping. nodetool's rpcterms consults its argument as erlang terms.
start_frontend() {
  nt rpcterms code add_patha "\"$BASE/lib/xdn_kv/ebin\"." >/dev/null 2>&1
  nt rpcterms code load_file "xdn_kv." >/dev/null 2>&1
  nt rpcterms xdn_kv start "$HTTP_PORT."
}

echo "xdn-hibari: starting node"
./bin/hibari start
for i in $(seq 1 120); do
  if [ "$(./bin/hibari ping 2>/dev/null)" = "pong" ]; then
    echo "xdn-hibari: node up after ${i}s"
    break
  fi
  sleep 1
done

for i in $(seq 1 30); do
  out=$(start_frontend 2>&1)
  case "$out" in
    ok*) echo "xdn-hibari: HTTP KV frontend started on $HTTP_PORT"; break ;;
    *)   echo "xdn-hibari: frontend attempt $i -> $out"; sleep 3 ;;
  esac
done

# ---- ordinal 0 performs the one-shot cluster bootstrap.
# From rel/files/nodetool-admin: `bootstrap [-bigdata] [-disklogging]
# [-syncwrites] [-bricksperchain N] <brick> ...`. Five bricks with
# -bricksperchain 5 is ONE chain of length five, head first.
if [ "$ORD" = "0" ]; then
  (
    for i in $(seq 1 90); do
      if ./bin/hibari-admin bootstrap -bigdata -disklogging -bricksperchain "$SIZE" $NODES \
           > "$BASE/log/xdn-bootstrap.log" 2>&1; then
        echo "xdn-hibari: BOOTSTRAP OK after ${i} tries"
        cat "$BASE/log/xdn-bootstrap.log"
        exit 0
      fi
      sleep 5
    done
    echo "xdn-hibari: WARNING bootstrap never succeeded; last output:" >&2
    cat "$BASE/log/xdn-bootstrap.log" >&2
  ) &
fi

# Supervise IN-CONTAINER: never let the container exit. A container restart
# would recreate the netns, strand the netns-sharing sidecars and churn the
# overlay IP that peers carry inside their erlang node names.
echo "xdn-hibari: entering supervision loop"
touch "$BASE/log/console.log" "$BASE/log/error.log" 2>/dev/null || true
tail -F "$BASE/log/console.log" "$BASE/log/error.log" 2>/dev/null &
while true; do
  if [ "$(./bin/hibari ping 2>/dev/null)" != "pong" ]; then
    echo "xdn-hibari: node not responding; restarting it in place"
    ./bin/hibari start || true
    sleep 20
    start_frontend >/dev/null 2>&1 || true
  fi
  sleep 10
done
