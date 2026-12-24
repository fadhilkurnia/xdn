# Riak KV for XDN cluster mode, configured for ASYNCHRONOUS writes.
#
# basho/riak-kv:latest is Riak KV 2.2.3 — the last official image (x86-64,
# Ubuntu 14.04 base). Newer community images for Riak 3.x exist but are not
# published under a predictable tag, so the official one is pinned here.
#
# Riak's DEFAULT is w=quorum over n_val=3, which is NOT asynchronous. The
# async shape the figure wants comes from bucket props w=1, dw=0 (set by the
# entrypoint on the `bw` bucket, see entrypoint.sh). Note that even at w=1
# the coordinating vnode for a key may not be the local node, so a write can
# still cross one hop — that is a real property of Riak's ring and is
# recorded in the results README rather than engineered away.
#
# Build: docker build -t xdn-riak-cluster:test services/riak-cluster/
FROM basho/riak-kv:latest

# The stock prestart hook binds the HTTP and protobuf listeners to $HOST (the
# node's own overlay address). The entry sidecar shares the member's network
# namespace and talks to 127.0.0.1 like every other shim in services/*-http,
# so the listeners must bind 0.0.0.0. The nodename stays on the overlay
# address, which is what peers and riak-admin dial.
RUN printf '%s\n' \
  '#!/bin/bash' \
  'cat <<END >>$RIAK_CONF' \
  'nodename = riak@$HOST' \
  'distributed_cookie = $CLUSTER_NAME' \
  'listener.protobuf.internal = 0.0.0.0:$PB_PORT' \
  'listener.http.internal = 0.0.0.0:$HTTP_PORT' \
  'END' \
  'if [ -s $USER_CONF ]; then cat $USER_CONF >>$RIAK_CONF; fi' \
  > /etc/riak/prestart.d/00-update-riak-conf.sh \
 && chmod +x /etc/riak/prestart.d/00-update-riak-conf.sh

# The stock join hook drives riak_control over HTTP
# (/admin/control/clusters/...), which is not enabled by default. Cluster
# formation is done explicitly by entrypoint.sh with riak-admin instead.
RUN rm -f /etc/riak/poststart.d/99-join-cluster.sh

# /usr/sbin/riak{,-admin} are node_package wrappers that su to RUNNER_USER
# (=riak) and abort with "You need to be root or use sudo to run this command"
# otherwise. XDN runs the stateful member under a non-root --user, so clear
# RUNNER_USER: env.sh then skips every su/root guard and runs as the current
# uid, which is exactly the "devrel" path the script documents at line 181.
# (There is no $RIAK_HOME/bin/riak in this image to fall back to -- the
# release ships only erts-*/ and releases/ under /usr/lib/riak.)
RUN sed -i 's/^RUNNER_USER=.*/RUNNER_USER=/' /usr/lib/riak/lib/env.sh \
 && grep -n '^RUNNER_USER=' /usr/lib/riak/lib/env.sh

# riak-cluster.sh runs `set -ex`, so ANY non-zero step (notably
# `riak-admin wait-for-service riak_kv`, which is slow with a 64-partition
# ring) exits the script, Docker's restart policy recreates the container,
# and the member comes back with a DIFFERENT overlay IP. Since the nodename
# is riak@<overlay-ip>, the ring already on disk then belongs to a node name
# that no longer exists and riak_core dies in
#   orddict:fetch('riak@<new-ip>', [])  (riak_core_capability)
# in a permanent crash loop. Dropping -e keeps the container alive instead.
RUN sed -i 's/^set -ex$/set -x/' /usr/lib/riak/riak-cluster.sh \
 && grep -n '^set -' /usr/lib/riak/riak-cluster.sh

COPY entrypoint.sh /xdn-entrypoint.sh
# XDN starts the stateful member under a non-root --user, so riak's data,
# log, config and run dirs must be writable by an arbitrary uid.
RUN chmod +x /xdn-entrypoint.sh \
 && chmod -R a+rwX /var/lib/riak /var/log/riak /etc/riak /usr/lib/riak \
 && mkdir -p /run/riak /var/run/riak && chmod -R a+rwX /run/riak /var/run/riak
ENTRYPOINT ["/xdn-entrypoint.sh"]
