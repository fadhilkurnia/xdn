# PostgreSQL with native streaming replication for XDN cluster mode: a FIXED
# primary (ordinal 0) and hot standbys (ordinals 1..N-1) that stream WAL
# from the primary through physical replication slots. No Patroni, no
# operator: PostgreSQL's own replication only, so the wire signature is the
# primary's WAL stream to each standby plus the standbys' flush/apply feedback.
#
# The acknowledgment mode is a service-side setting (XDN_PG_SYNC_MODE on the
# member, see entrypoint.sh): async (synchronous_standby_names empty),
# any1 ('ANY 1 (s1, s2)') or any2 ('ANY 2 (s1, s2)'), the latter two with
# synchronous_commit=on. Standby s<N> is the member with ordinal N.
#
# Build: docker build -t xdn-postgres-cluster:test services/postgres-cluster/
FROM postgres:16
COPY entrypoint.sh /xdn-entrypoint.sh
COPY 00-xdn-replication.sh /docker-entrypoint-initdb.d/00-xdn-replication.sh
RUN chmod +x /xdn-entrypoint.sh /docker-entrypoint-initdb.d/00-xdn-replication.sh
ENTRYPOINT ["/xdn-entrypoint.sh"]
