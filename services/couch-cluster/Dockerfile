# CouchDB in XDN cluster mode, configured for ASYNCHRONOUS replication.
#
# Deliberately NOT CouchDB's own clustered mode: that shards a database with
# n/w/r quorum writes, which is a quorum shape. The shape wanted here is
# asynchronous master-master: every member is an INDEPENDENT single node that
# commits writes locally, and continuous replications carry changes to the
# others afterwards. Each member therefore pulls from each of the other N-1
# peers, giving an all-pairs mesh of changes feeds.
#
# Expected shape: a write commits at the receiving member with no peer
# involvement, so the writer's OUTBOUND edges swell and nothing waits —
# similar to Antidote, over HTTP changes feeds instead of ZeroMQ.
#
# Build: docker build -t xdn-couch-cluster:test services/couch-cluster/
FROM couchdb:3.3
COPY entrypoint.sh /xdn-entrypoint.sh
# XDN starts the stateful member under a non-root --user, so the data dir and
# the config drop-in dir must be writable for an arbitrary uid. curl is used
# by the in-container setup loop that creates the replications.
RUN apt-get update && apt-get install -y --no-install-recommends curl \
      && rm -rf /var/lib/apt/lists/* \
      && chmod +x /xdn-entrypoint.sh \
      && chmod -R a+rwX /opt/couchdb/data /opt/couchdb/etc
ENTRYPOINT ["/xdn-entrypoint.sh"]
