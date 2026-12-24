# Self-clustering ScyllaDB for XDN cluster mode: Dynamo-style leaderless
# quorum (CQL-compatible), the same coordination shape as Cassandra but a
# different implementation (C++/seastar, shard-per-core).
#
# The entrypoint maps XDN_CLUSTER_* onto scylla's own flags: the overlay IP
# (resolved from the replica-N alias via Docker's embedded DNS, which is the
# address peers can actually dial) becomes listen/broadcast address, and all
# peers are listed as seeds.
#
# Why exec scylla directly instead of the stock image entrypoint: the
# upstream image boots supervisord as root and setuids to the `scylla` user,
# but XDN starts the stateful cluster member under a non-root --user (it
# bind-mounts the state dir), so supervisord's setuid fails. Exec'ing the
# scylla binary itself needs no privilege beyond the data dir.
#
# Build: docker build -t xdn-scylla-cluster:test services/scylla-cluster/
FROM scylladb/scylla:6.2
COPY entrypoint.sh /xdn-entrypoint.sh
# The entrypoint writes a private conf tree (initial_token, snitch, rackdc)
# and XDN runs this container as a non-root user, so both the conf source and
# the data dir must be readable/writable for an arbitrary uid.
USER root
RUN chmod +x /xdn-entrypoint.sh && chmod -R a+rX /etc/scylla && chmod -R a+rwX /var/lib/scylla
ENTRYPOINT ["/xdn-entrypoint.sh"]
