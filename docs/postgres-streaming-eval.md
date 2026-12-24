# PostgreSQL streaming replication as an XDN cluster-mode service

Added 2026-11-15. Native PostgreSQL 16 streaming replication, a fixed primary and
two hot standbys, run under XDN cluster mode next to the other replicated
services of the Section 5 experiments (etcd, rqlite, MongoDB, Cassandra, Redis,
CorfuDB, Antidote, MySQL). No Patroni, no operator: PostgreSQL's own replication
only. Three acknowledgment modes, one pod spec each:

| spec | `synchronous_standby_names` | `synchronous_commit` | expected critical set |
|---|---|---|---|
| `services/postgres-http-cluster-async.yaml` | empty | on | k = 0 |
| `services/postgres-http-cluster-any1.yaml`  | `ANY 1 (s1, s2)` | on | k = 1 |
| `services/postgres-http-cluster-any2.yaml`  | `ANY 2 (s1, s2)` | on | k = 2 |

The expected k values are experimental expectations. Nothing in the service,
the spec or the harness passes them to the platform's inference.

## Files

- `services/postgres-cluster/` (image `xdn-postgres-cluster:test`, from `postgres:16`)
  - `entrypoint.sh` maps the `XDN_CLUSTER_*` contract onto roles: ordinal 0 is the
    primary, ordinal N is hot standby `sN` (its `application_name`, and the name of
    its physical replication slot). First bootstrap and restart are told apart by
    `PG_VERSION` in the data dir: an empty dir is bootstrapped (initdb on the
    primary; `pg_basebackup -R -S sN` from `replica-0` on a standby), a populated
    dir is simply started again. A relocated member looks like a restart, because
    the joiner inherits the departing member's data dir and overlay alias.
  - `00-xdn-replication.sh` runs once in the primary's first-boot hook: the
    `replicator` role, slots `s1..s(N-1)`, the `kv` table, the replication
    `pg_hba` rule, and `ALTER SYSTEM SET synchronous_standby_names` for the mode
    (set this way so the init statements do not wait for standbys that do not
    exist yet).
  - WAL retention: slots keep WAL while a standby is down or relocating,
    `wal_keep_size=512MB` as a floor, `max_slot_wal_keep_size=8GB` as a cap.
- `services/postgres-http/` (image `xdn-postgres-http:test`, Go, pgx): the uniform
  HTTP KV shim, local to its member (`127.0.0.1` only, no routing, no discovery).
  - `PUT /kv/{k}` upsert; on a standby PostgreSQL's read-only error is returned as
    409, so the measurement client moves on to the next frontend (the discovery
    a native client performs).
  - `GET /kv/{k}` local read; on a standby this is a stale-tolerant read. A request
    carrying `X-Consistency: strong` (or `?consistency=strong`) is refused with
    409 on a standby. `XDN_PG_STANDBY_READS=refuse` makes standbys refuse all reads.
  - `GET /` is ready only when the member streams (standby) or sees all its
    standbys streaming (primary), so measurements never start before replication.
  - `GET /status` is the member's local replication view (`pg_stat_replication`,
    `pg_stat_wal_receiver`, slots, LSNs, sync settings). Read-only, never used
    for routing.
- `eval/sec5/e2e_lib.sh`: systems `pg-async`, `pg-any1`, `pg-any2` (`launch_args`,
  `num_members` = 3); `target_ids` honors a system's own spread/centroid.
- `eval/sec5/plan_placements.py`: the three systems at N = 3 with their own
  spread and centroid sets; write model client to fixed primary, plus the faster
  standby (ANY 1) or the slower one (ANY 2).
- `eval/sec5/pg_validate.sh`: the validation harness (below).

Ports, overlay network (`xdn-cluster-<svc>`) and state dirs are per service as
for every cluster-mode service; nothing shared with the other systems.

## Reproduction

On the driver of the pod (`~/exp/env.sh` sourced by the scripts):

```bash
# images, once
bash ~/exp/build-postgres.sh            # docker build both images, distribute to all ARs

# static fleet: replication checks, 120 s steady state, relocation under load, per mode
PG_SECS=120 PG_MODES="async any1 any2" bash ~/exp/sec5/run_pg1.sh
#   -> ~/results/e2e/pg-<mode>/static, ~/results/e2e/pg-<mode>/reloc (+ reloc.log)

# aware fleet: coordination inference (k) and demand-driven placement, 420 s per mode
E2E_MODE=inferred bash ~/exp/sec5/e2e_all.sh 180 pg-async pg-any1 pg-any2
#   -> ~/results/e2e/pg-<mode>/inferred (inference.json: "quorum" is the inferred k)

# both, serialized
nohup bash ~/exp/sec5/run_pg_all.sh > ~/results/e2e/pg-all.log 2>&1 &
```

Locally: `docker build -t xdn-postgres-cluster:test services/postgres-cluster/`,
`docker build -t xdn-postgres-http:test services/postgres-http/`,
`xdn cluster launch pgkv -f services/postgres-http-cluster-any1.yaml`.

What `pg_validate.sh` does per mode: launch 3 members and wait for the primary to
report both standbys streaming; write at the primary's frontend and read the key
back at each standby, check a standby refuses a strong read and a write; measure
120 s at the launch placement with the Section 5 metro clients; then run the
clients for 420 s while moving one standby to a spare host and afterwards the
primary (`xdn service move`), waiting after each move for streaming and for the
replay lag to settle, logging slot retention while a member is down.

## Results (r6525 pod, global10 map, 2026-11-15)

All numbers are from `eval/datasets/sec5-e2e-r6525/pg-<mode>/` (pulled with
`eval/sec5/pull_results_r6525.sh`). Write and read latencies are client-side
medians over the ten metro clients (20 writes/s and 80 reads/s in total, the
Section 5 demand mix). Three replicas serve ten metros, so reads from the seven
metros without a replica travel; the read median therefore depends on where the
three replicas sit.

**Verified: bootstrap and replication (static fleet, every mode).** The primary
reported both standbys streaming within 3 s of the pod launch (launch itself
about 50 s). A write at the primary's frontend was read back with the same value
at both standbys' frontends; a strong read and a write at a standby were refused
with 409, and the primary's `/status` showed `synchronous_standby_names` and
`synchronous_commit=on` as configured.

**Verified: acknowledgment modes, steady state at the launch placement (120 s).**

| mode | placement | write p50 | read p50 | failed |
|---|---|---|---|---|
| async | FRA, BAH, ARN (primary ARN) | 129.9 ms | 14.8 ms | 0 |
| ANY 1 | LHR, FRA, BAH (primary LHR) | 132.7 ms | 50.7 ms | 0 |
| ANY 2 | IAD, HKG, SIN (primary IAD) | 451.6 ms | 81.8 ms | 0 |

ANY 2 at IAD waited for both HKG and SIN on every commit, which is the slowest
standby's round trip on top of the client's; the other two modes only paid the
client to primary trip.

**Verified: inferred threshold (aware fleet, 420 s per mode, nothing told to the
platform).** The platform's k counts the member that answers the client, so a
primary that waits for no standby is k = 1. The expected 0 / 1 / 2 standbys map
to k = 1 / 2 / 3, and that is what the probe found, confidently and on the first
attempt in each mode:

| mode | inferred k | standbys waited for | probe evidence |
|---|---|---|---|
| async | 1 | 0 | no shift with both standbys delayed ("writes do not wait for peers") |
| ANY 1 | 2 | 1 | shift with both delayed, no shift with one delayed, verified |
| ANY 2 | 3 | 2 | shift with either standby delayed, verified |

The anchor was identified as replica-0 by traffic fan-out in every mode. The
demand-driven placement then moved the two standbys toward the model-optimal
set around the fixed primary (two steps in async and ANY 1, one in ANY 2), with
zero failed requests in these runs; steady-state writes after the moves were
129.7 ms (async), 143.2 ms (ANY 1) and 237.9 ms (ANY 2, primary at LHR with
standbys at YYZ and BAH).

**Verified: identity-preserving relocation with retained state (static fleet,
clients running, each mode).** One standby was moved to a spare host, then the
fixed primary. In all six moves the member was back on the new host 14 to 23 s
after the move request, the primary saw both standbys streaming 2 to 3 s later,
and the relocated member kept its `application_name`, its slot and its data
(`pg_basebackup` never ran again; the member logged "restart with preserved
data"). The replay lag settled to the steady state within one sample.

| mode | standby move: outage | primary move: outage | failed writes | failed reads |
|---|---|---|---|---|
| async | none | about 21 s | 362 | 0 |
| ANY 1 | none | about 21 s | 256 | 0 |
| ANY 2 | none | about 21 s | 445 | 0 |

A standby move cost nothing: the primary kept committing (in ANY 1 and ANY 2
through the remaining standby, which is why `ANY 1 (s1, s2)` rather than a
named single standby is the right setting for this experiment). Moving the
primary stopped writes for the handoff window (about 21 s, the stop, archive,
transfer and restart of the member); reads kept being served by the standbys.
During the standby's downtime its slot showed `active=false, wal_status=reserved`
on the primary and the standby drained the retained WAL on restart; at 20 writes/s
of 139-byte values the retained WAL stayed under a megabyte.

Steady replay lag under load is one WAN round trip (11 to 320 ms depending on
the standby's distance), so "caught up" in the harness means streaming with a
replay lag under one second.

## Limitations

- **Fixed primary, no failover.** Relocating the primary is a write outage of the
  handoff duration (about 21 s here); nothing promotes a standby. Node failure of
  the primary is likewise a write outage until the primary is relocated by the
  platform. This is by design of the requested configuration.
- **Reads are stale-tolerant by default.** A standby's frontend serves its local
  copy (one WAN round trip behind the primary in steady state, more right after a
  relocation). Clients that need a fresh value must send `X-Consistency: strong`,
  which a standby refuses, so the client then reads at the primary.
- **WAL retention is bounded.** Slots retain WAL while a standby is down, up to
  `max_slot_wal_keep_size=8GB`; a standby absent longer than that at a high write
  rate would need a fresh base backup, which the entrypoint does not do on its
  own (it only takes a base backup into an empty data dir). Not exercised here:
  the longest standby absence was about 20 s.
- **Not exercised:** more than three members, replacing a lost member, failover
  or `pg_rewind`, SSL on the replication connection (`scram-sha-256` password
  auth only), and the diurnal arm. `wal_sender_timeout` and
  `wal_receiver_timeout` are 10 s; a slower WAN may need larger values.
- **Measurement scope.** One run per mode and per arm; the numbers above are
  single runs, not averages. The ANY 2 static run landed on IAD/HKG/SIN by the
  launcher's choice, so its 451 ms write median reflects that placement, not the
  mode alone (the inferred run's 238 ms at LHR/YYZ/BAH is the better like-for-like
  figure).
