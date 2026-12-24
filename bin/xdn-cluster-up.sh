#!/bin/bash
# xdn-cluster-up.sh
#
# Brings up the 1-RC-+-3-AR XDN cluster on the CloudLab pod (10.10.1.1-4) and
# (optionally) launches a demo cluster service from the driver (10.10.1.5).
#
# Prerequisites — already done on this pod, only restate if rebuilding from
# zero:
#   - repo at ~/xdn on each of .1/.2/.3/.4 (`bin/xdnd dist-init` uploads it)
#   - Docker swarm initialized across .1-.4 (`bin/xdnd dist-init` does this)
#   - xdn-etcd-cluster:test and xdn-rqlite-cluster:test images present
#     on .1/.2/.3/.4 (`docker build` in services/<name>/ on each)
#   - bookcatalog image pulled on each AR (`docker pull fadhilkurnia/xdn-bookcatalog`)
#
# Usage (from the driver at 10.10.1.5):
#   bin/xdn-cluster-up.sh                       # just start XDN, no service
#   bin/xdn-cluster-up.sh --launch-etcd         # also launch a 3-node etcd
#   bin/xdn-cluster-up.sh --launch-bookcat      # also launch bookcatalog+rqlite

set -euo pipefail

# Repo location on each host — dist-init uploads to ~/xdn; override for other layouts.
REMOTE=${XDN_REMOTE_DIR:-$HOME/xdn}
# Config + node placement are overridable for larger fleets: XDN_CLUSTER_N=5|7
# selects the matching conf/gigapaxos.xdn.cluster-launch{,5,7}.cloudlab.properties
# and the node list below (co-located ARs get distinct base ports; the HTTP
# frontend is always base + 300).
N=${XDN_CLUSTER_N:-3}
# Full override for other sites/layouts: XDN_CLUSTER_CFG names the properties
# file and XDN_CLUSTER_NODES lists "ip:nodeid:httpport" triples (RC included).
if [ -n "${XDN_CLUSTER_CFG:-}" ] && [ -n "${XDN_CLUSTER_NODES:-}" ]; then
  CFG=$XDN_CLUSTER_CFG
  NODES=$XDN_CLUSTER_NODES
else
case "$N" in
  3) CFG=conf/gigapaxos.xdn.cluster-launch.cloudlab.properties
     NODES="10.10.1.4:0:3300 10.10.1.1:1:2300 10.10.1.2:2:2300 10.10.1.3:3:2300" ;;
  5) CFG=conf/gigapaxos.xdn.cluster-launch5.cloudlab.properties
     NODES="10.10.1.4:0:3300 10.10.1.1:1:2300 10.10.1.2:2:2300 10.10.1.3:3:2300 10.10.1.4:4:2300 10.10.1.5:5:2300" ;;
  7) CFG=conf/gigapaxos.xdn.cluster-launch7.cloudlab.properties
     NODES="10.10.1.4:0:3300 10.10.1.1:1:2300 10.10.1.2:2:2300 10.10.1.3:3:2300 10.10.1.4:4:2300 10.10.1.5:5:2300 10.10.1.1:6:2310 10.10.1.2:7:2310" ;;
  *) echo "unsupported XDN_CLUSTER_N=$N"; exit 1 ;;
esac
fi
JF='-ea -Djavax.net.ssl.keyStorePassword=qwerty -Djavax.net.ssl.trustStorePassword=qwerty -Djavax.net.ssl.keyStore=conf/keyStore.jks -Djavax.net.ssl.trustStore=conf/trustStore.jks -Djava.util.logging.config.file=conf/logging.properties -Dlog4j.configuration=conf/log4j.properties -DgigapaxosConfig='"$CFG"' -Djdk.httpclient.allowRestrictedHeaders=connection,content-length,host --add-opens java.base/sun.nio.ch=ALL-UNNAMED --add-opens java.base/java.nio.channels.spi=ALL-UNNAMED'
JF="$JF ${XDN_CLUSTER_JVM_EXTRA:-}"  # extra JVM flags, e.g. -DXDN_TIMING_HEADERS=true

echo "[1/3] starting RC (node 0) and $((N)) ARs per $CFG ..."
for triple in $NODES; do
  IFS=: read ip nid _port <<<"$triple"
  ssh -fn -o BatchMode=yes "$ip" "
    cd $REMOTE && mkdir -p logs
    for f in logs/node-$nid.log logs/node-$nid.err; do [ -s \$f ] && mv \$f \$f.\$(date +%m%d-%H%M%S); done   # keep the previous run
    [ \"${XDN_HOST_TUNE:-1}\" != 0 ] && XDN_HOST_TUNE_BUSY_POLL_US=${XDN_HOST_TUNE_BUSY_POLL_US:-0} bash bin/xdn-host-tune.sh on >/dev/null 2>&1
    nohup java $JF -cp \$(ls jars/*.jar | tr '\n' ':') \
      edu.umass.cs.reconfiguration.ReconfigurableNode $nid \
      > logs/node-$nid.log 2> logs/node-$nid.err < /dev/null &
  "
done

echo "[2/3] waiting for HTTP frontends ..."
for triple in $NODES; do
  IFS=: read ip _nid port <<<"$triple"
  until timeout 1 bash -c "</dev/tcp/$ip/$port" 2>/dev/null; do sleep 2; done
  echo "  $ip:$port up"
done

echo "[3/3] XDN cluster ready. Set XDN_CONTROL_PLANE=10.10.1.4 to talk to it."

case "${1:-}" in
  --launch-etcd)
    echo
    echo "→ launching etcd-demo (3 replicas)"
    XDN_CONTROL_PLANE=10.10.1.4 ./bin/xdn cluster launch etcd-demo \
        --image xdn-etcd-cluster:test \
        --port 2379 --peer-port 2380 \
        --state /etcd-data/ --num-replicas 3
    ;;
  --launch-bookcat)
    echo
    echo "→ launching bookcat (rqlite cluster member + bookcatalog sidecar)"
    XDN_CONTROL_PLANE=10.10.1.4 ./bin/xdn cluster launch bookcat \
        -f services/bookcatalog-rqlite-cluster.yaml
    echo
    echo "Note: bookcatalog can race rqlite startup. If 'curl … /api/books' returns"
    echo "'don't have any cluster info', restart the sidecars once rqlite is healthy."
    echo "Container names follow the node id from the spec: c1.e0.bookcat.<nid>.xdn.io"
    echo "where nid is 1,2,3 on hosts 10.10.1.1, 10.10.1.2, 10.10.1.3 respectively."
    ;;
esac
