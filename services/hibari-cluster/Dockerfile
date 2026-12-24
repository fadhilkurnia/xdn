# Hibari as an XDN cluster-mode service. The release is built in
# Dockerfile.base (see README.md); this layer adds the XDN contract mapping
# and the in-node HTTP KV frontend, so iterating on the wiring does not
# rebuild Erlang.
#
# Build: docker build -f services/hibari-cluster/Dockerfile.base -t xdn-hibari-base:build services/hibari-cluster/
#        docker build -t xdn-hibari-cluster:test services/hibari-cluster/
FROM xdn-hibari-base:build

# xdn_kv is compiled into the release's own lib/ so vm.args can -pa it.
# -include_lib("inets/include/httpd.hrl") resolves via the code path.
COPY xdn_kv.erl /tmp/xdn_kv.erl
RUN mkdir -p /src/rel/hibari/lib/xdn_kv/ebin \
 && erlc -o /src/rel/hibari/lib/xdn_kv/ebin /tmp/xdn_kv.erl \
 && ls -la /src/rel/hibari/lib/xdn_kv/ebin

COPY entrypoint.sh /xdn-entrypoint.sh
# XDN starts the stateful member under a non-root --user, so the whole release
# tree must be writable: the entrypoint rewrites vm.args/sys.config, run_erl
# needs tmp/, and the bricks and logs are written at runtime.
RUN chmod +x /xdn-entrypoint.sh && chmod -R a+rwX /src/rel/hibari
ENTRYPOINT ["/xdn-entrypoint.sh"]
