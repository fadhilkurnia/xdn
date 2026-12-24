#!/bin/bash
# Maps the XDN_CLUSTER_* contract onto Riak KV 2.2.3.
#
# The stock /usr/lib/riak/riak-cluster.sh derives the node's address from
# `ping -c1 $HOSTNAME`. The container's real hostname is its container name,
# which resolves to the BRIDGE ip — unreachable from peers on other hosts.
# Overriding the HOSTNAME *variable* (not the hostname itself) to the
# replica-N alias makes that lookup return the OVERLAY ip, so the node names
# itself riak@<overlay-ip> and peers can dial it.
#
# Cluster formation (join / plan / commit) is driven here with riak-admin
# rather than by the image's riak_control hook.
set -eu
: "${XDN_CLUSTER_SELF:?XDN_CLUSTER_SELF is required}"
: "${XDN_CLUSTER_PEERS:?XDN_CLUSTER_PEERS is required}"

ORD="${XDN_CLUSTER_ORDINAL:-0}"
SIZE="${XDN_CLUSTER_SIZE:-3}"
HEAD=$(echo "$XDN_CLUSTER_PEERS" | cut -d, -f1)
BUCKET="${XDN_RIAK_BUCKET:-bw}"
# Replicate across the whole ring, matching the RF=N convention the other
# systems in this figure use (cassandra/scylla take RF=XDN_CLUSTER_SIZE).
NVAL="${XDN_RIAK_N_VAL:-$SIZE}"
# w=1, dw=0: acknowledge as soon as ONE vnode has accepted the write and do
# not wait for any durable write. This is what makes Riak asynchronous here;
# its default (w=quorum, dw=quorum of n_val=3) is a quorum shape.
W="${XDN_RIAK_W:-1}"
DW="${XDN_RIAK_DW:-0}"

# Erlang needs a DOTTED long node name, so riak names itself riak@<overlay-ip>
# (replica-N has no dot and cannot be used with -name). The overlay IP is not
# guaranteed stable across a container restart, and a ring written under the
# old name makes riak_core crash-loop. Self-heal: if the ring on disk belongs
# to a different nodename, this is a fresh start -- wipe it. Safe here because
# measurement clusters always begin empty.
SELF_IP_NOW=$(getent ahostsv4 "$XDN_CLUSTER_SELF" 2>/dev/null | awk '/STREAM/{print $1; exit}')
[ -z "${SELF_IP_NOW:-}" ] && SELF_IP_NOW=$(getent hosts "$XDN_CLUSTER_SELF" | awk '$1 ~ /^[0-9]+\./{print $1; exit}')
STAMP=/var/lib/riak/.xdn-nodename
if [ -n "${SELF_IP_NOW:-}" ]; then
  if [ -f "$STAMP" ] && [ "$(cat "$STAMP")" != "riak@${SELF_IP_NOW}" ]; then
    echo "xdn-riak: overlay ip changed ($(cat "$STAMP") -> riak@${SELF_IP_NOW}); wiping stale ring"
    rm -rf /var/lib/riak/ring /var/lib/riak/bitcask /var/lib/riak/anti_entropy \
           /var/lib/riak/kv_vnode /var/lib/riak/generated.configs 2>/dev/null || true
  fi
  echo "riak@${SELF_IP_NOW}" > "$STAMP" 2>/dev/null || true
fi
# riak.conf is APPENDED to by the prestart hook on every boot; strip the keys
# it adds so a restart does not leave duplicate nodename/listener entries.
sed -i '/^nodename = /d;/^distributed_cookie = /d;/^listener\.protobuf\.internal = /d;/^listener\.http\.internal = /d' \
    /etc/riak/riak.conf 2>/dev/null || true

export CLUSTER_NAME="${CLUSTER_NAME:-riak}"
export COORDINATOR_NODE="$HEAD"
export HOSTNAME="$XDN_CLUSTER_SELF"
# vnode_parallel_start etc. — a fresh 5-node ring converges much faster.
export CLUSTER_CONVERGENCE="${CLUSTER_CONVERGENCE:-fast}"
export HTTP_PORT="${HTTP_PORT:-8098}"
export PB_PORT="${PB_PORT:-8087}"

# XDN bind-mounts the host's /etc/passwd, so this container's uid resolves to
# a user whose home (/users/<user>) does not exist INSIDE the container.
# riak-admin/nodetool starts a maintenance Erlang node that must write
# ~/.erlang.cookie and dies with
#   Failed to create cookie file '/users/<user>/.erlang.cookie': enoent
# so every cluster join/plan/commit reported "Node did not respond to ping!"
# while riak itself served HTTP happily. Point HOME at the writable state dir
# and pre-seed the cookie so riak and riak-admin agree on it.
export HOME=/var/lib/riak
mkdir -p "$HOME" 2>/dev/null || true
if [ ! -f "$HOME/.erlang.cookie" ]; then
  printf '%s' "${CLUSTER_NAME:-riak}" > "$HOME/.erlang.cookie" 2>/dev/null || true
fi
chmod 400 "$HOME/.erlang.cookie" 2>/dev/null || true

# Riak warns "ulimit -n is 1024; 65536 is the recommended minimum". Docker's
# default HARD limit is high, so an unprivileged process can still raise its
# own SOFT limit.
ulimit -n 65536 2>/dev/null || ulimit -n unlimited 2>/dev/null || true
echo "xdn-riak: ulimit -n = $(ulimit -n)"

RIAK_ADMIN=/usr/sbin/riak-admin
[ -x "$RIAK_ADMIN" ] || RIAK_ADMIN=/usr/lib/riak/bin/riak-admin

resolve() {
  for _ in $(seq 1 30); do
    ip=$(getent hosts "$1" | awk '{print $1; exit}') || true
    [ -n "${ip:-}" ] && { echo "$ip"; return 0; }
    sleep 1
  done
  echo "failed to resolve $1" >&2; return 1
}

form_cluster() {
  SELF_IP=$(resolve "$XDN_CLUSTER_SELF")
  HEAD_IP=$(resolve "$HEAD")

  # Wait for the ERLANG node to be reachable, not just the HTTP listener.
  # riak's HTTP /ping answers within a few seconds of `riak start`, but
  # riak-admin talks to the node over Erlang distribution and answers
  # "Node did not respond to ping!" until the node is actually up -- which is
  # what every join/plan/commit below needs.
  for _ in $(seq 1 180); do
    $RIAK_ADMIN member-status >/dev/null 2>&1 && break
    sleep 2
  done
  if ! $RIAK_ADMIN member-status >/dev/null 2>&1; then
    echo "xdn-riak: WARNING erlang node never became reachable; skipping formation" >&2
    return 0
  fi
  echo "xdn-riak: erlang node reachable after $(date -u +%H:%M:%S)"

  if [ "$ORD" != "0" ]; then
    for _ in $(seq 1 60); do
      if $RIAK_ADMIN cluster join "riak@${HEAD_IP}" 2>&1 | tee /tmp/join.log \
           | grep -qiE "success|already a member"; then
        echo "xdn-riak: join to riak@${HEAD_IP} staged"
        return 0
      fi
      sleep 5
    done
    echo "xdn-riak: WARNING join never succeeded" >&2
    return 0
  fi

  # ordinal 0 is the coordinator: wait for every peer to stage a join, then
  # commit the whole plan at once (one ring transition instead of N-1).
  for _ in $(seq 1 90); do
    staged=$($RIAK_ADMIN cluster plan 2>/dev/null | grep -ciE "^join" || true)
    if [ "$staged" -ge "$((SIZE - 1))" ]; then
      echo "xdn-riak: $staged joins staged; committing"
      $RIAK_ADMIN cluster commit || true
      break
    fi
    sleep 5
  done

  # wait for the ring to settle with all members valid
  for _ in $(seq 1 90); do
    valid=$($RIAK_ADMIN member-status 2>/dev/null | grep -c "^valid" || true)
    [ "$valid" -ge "$SIZE" ] && { echo "xdn-riak: ring valid with $valid members"; break; }
    sleep 5
  done
  $RIAK_ADMIN member-status 2>&1 | head -12

  # the async write profile, set once on the measurement bucket
  for _ in $(seq 1 30); do
    if curl -fsS -m 5 -XPUT "http://127.0.0.1:${HTTP_PORT}/buckets/${BUCKET}/props" \
         -H 'Content-Type: application/json' \
         -d "{\"props\":{\"n_val\":${NVAL},\"w\":${W},\"dw\":${DW},\"r\":1,\"pr\":0,\"pw\":0}}" \
         >/dev/null 2>&1; then
      echo "xdn-riak: bucket ${BUCKET} props set n_val=${NVAL} w=${W} dw=${DW} r=1 (ASYNC)"
      return 0
    fi
    sleep 3
  done
  echo "xdn-riak: WARNING could not set bucket props" >&2
}

echo "xdn-riak: self=$XDN_CLUSTER_SELF ord=$ORD/$SIZE coordinator=$HEAD n_val=$NVAL w=$W dw=$DW"
form_cluster &

exec /usr/lib/riak/riak-cluster.sh
