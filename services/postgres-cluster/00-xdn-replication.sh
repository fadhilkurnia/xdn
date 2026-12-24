#!/bin/bash
# Runs once, inside the official image's first-boot hook on the PRIMARY (ordinal 0),
# against the temporary init server: replication role, one physical slot per standby,
# the KV table, the replication pg_hba rule, and the acknowledgment mode.
#
# The mode is set with ALTER SYSTEM so it only takes effect when the real server
# starts: setting it on the command line would make these very statements wait for
# standbys that do not exist yet.
set -eu
N="${XDN_CLUSTER_SIZE:-3}"
MODE="${XDN_PG_SYNC_MODE:-async}"
REPL_USER="${XDN_PG_REPL_USER:-replicator}"
REPL_PASSWORD="${XDN_PG_REPL_PASSWORD:-replpass}"

names=""
for i in $(seq 1 $((N - 1))); do names="${names}s${i}, "; done
names="${names%, }"
case "$MODE" in
  async) ssn="" ;;
  any[1-9])   # ANY k: the primary waits for the k fastest standbys (commit quorum k + 1)
    k="${MODE#any}"
    [ "$k" -le $((N - 1)) ] || { echo "xdn-postgres: $MODE needs more than $((N - 1)) standbys" >&2; exit 1; }
    ssn="ANY $k ($names)" ;;
  all)   ssn="ANY $((N - 1)) ($names)" ;;
  *) echo "xdn-postgres: unknown XDN_PG_SYNC_MODE=$MODE" >&2; exit 1 ;;
esac

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
  CREATE ROLE $REPL_USER WITH REPLICATION LOGIN PASSWORD '$REPL_PASSWORD';
  CREATE TABLE IF NOT EXISTS kv (k text PRIMARY KEY, v bytea NOT NULL);
EOSQL
for i in $(seq 1 $((N - 1))); do
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    -c "SELECT pg_create_physical_replication_slot('s${i}');"
done
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -c "ALTER SYSTEM SET synchronous_standby_names = '$ssn';"
echo "host replication $REPL_USER all scram-sha-256" >> "$PGDATA/pg_hba.conf"
echo "xdn-postgres: primary initialized for $N members, synchronous_standby_names='$ssn'"
