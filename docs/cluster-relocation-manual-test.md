# Manual test: cluster-mode relocation with minimal client downtime

One page to reproduce, by hand, what the automated runs do: deploy a self-clustering
service, move one member to another host while clients keep sending HTTP, and measure the
downtime those clients see.

## 0. What you are testing

XDN relocates a cluster-mode member by **identity-preserving handoff**. The joiner inherits
the departing member's ordinal, its `replica-N` overlay alias, its overlay IP and its data
directory. The blackbox only ever sees a member restart, never a membership change. While the
handoff is in flight, the departing AR's frontend **proxies** client traffic to a live replica,
which is why a well-behaved run shows near-zero client errors.

## 1. Prerequisites

- 7-node pod, XDN running. Start with `bash ~/pod-start.sh` on the driver (node6, 10.10.1.7).
- `export XDN_CONTROL_PLANE=10.10.1.7`, CLI at `~/xdn/bin/xdn-linux-amd64`.
- Docker swarm across all hosts (all managers). Cluster mode needs the attachable overlay.
- **Build the member image AND the shim on every AR *and on the RC host*.** The CREATE
  validator runs `docker image inspect` on the reconfigurator; a missing image there fails
  the launch with "Unknown container image".
  ```
  bash ~/build-img.sh cassandra-cluster xdn-cassandra-cluster:test   # fans out to all 7
  ```

## 1b. The four backends at a glance

Each row is one full test. Run them one at a time: a relocation measurement is only clean on
an otherwise idle cluster.

| Backend | Service | Spec | Probe `--kind` | Where writes are accepted |
|---|---|---|---|---|
| rqlite | `bookcat` | `services/bookcatalog-rqlite-cluster.yaml` | `bookcat` | any frontend |
| Cassandra | `casskv` | `services/cassandra-http-cluster-reloc.yaml` | `httpkv` | any frontend |
| MySQL Group Replication | `mysqlkv` | `services/mysql-gr-http-cluster-reloc.yaml` | `httpkv` | any frontend, multi-primary is set in the spec |
| MongoDB | `mongokv` | `services/mongo-http-cluster-reloc.yaml` | `httpkv` | the current primary only, probe secondaries with `--ops read` |

The `*-reloc.yaml` variants differ from the originals only by `stop_grace_seconds`.
PostgreSQL is absent; see the results section.

## 2. Deploy

```
cd ~/xdn
echo yes | ./bin/xdn-linux-amd64 cluster launch casskv -f services/cassandra-http-cluster-reloc.yaml
./bin/xdn-linux-amd64 service info casskv        # note the 3 hosting IPs and epoch=0
```

Wait for real formation, not just "running". Each backend has its own readiness signal:

| Backend | Service | Formation check |
|---|---|---|
| rqlite | `bookcat` (bookcatalog + rqlite) | `GET :4001/nodes` shows 3 entries, all `reachable:true` |
| Cassandra | `casskv` | `nodetool status` shows 3 `UN` lines |
| MySQL | `mysqlkv` | 3 members `ONLINE` in `performance_schema.replication_group_members` |
| MongoDB | `mongokv` | `rs.status()` has 1 PRIMARY + 2 SECONDARY |

The uniform HTTP KV shims answer `503 warming up` until their backend connects. The
`cassandra-http` shim keeps doing so for ~30 s after a member restart even when the ring is `UN`.

## 3. Seed some state

```
curl -X PUT -d 'seedval' 'http://10.10.1.1:2300/kv/seed-1?_xdnsvc=casskv'
curl 'http://10.10.1.2:2300/kv/seed-1?_xdnsvc=casskv'     # must read back from another replica
```

rqlite/bookcatalog uses `POST /api/books` and `GET /api/books` instead.

## 4. Start the client probe, then move one member

`~/exp/probe.py` on the driver (checked in as `eval/cluster_downtime_probe.py`) runs two
closed-loop clients: one pinned to a **survivor** frontend, one pinned to the **departing**
AR's frontend. Downtime is the longest gap between consecutive successful responses.

```
python3 ~/exp/probe.py --svc casskv --kind httpkv \
    --targets survivor=10.10.1.1,departing=10.10.1.5 \
    --duration 150 --out ~/reloc-results/cass-reloc.json &
sleep 20
echo yes | ./bin/xdn-linux-amd64 service move casskv --nodes 1,2,3
```

**MongoDB needs two probes**, because mongod accepts writes only at the current primary.
Drive writes at the primary and read-only at the departing secondary, and give the read loop
a key that already exists:

```
curl -X PUT -d 'ro-value' "http://$PRIMARY:2300/kv/probe-ro?_xdnsvc=mongokv"   # write it first

python3 ~/exp/probe.py --svc mongokv --kind httpkv --targets survivor_primary=$PRIMARY \
    --ops both --duration 200 --out ~/reloc-results/mongo-primary.json &
python3 ~/exp/probe.py --svc mongokv --kind httpkv --targets departing_secondary=$DEP \
    --ops read --readkey probe-ro --duration 200 --out ~/reloc-results/mongo-departing.json &
```

If you forget `--readkey`, or point it at a key nobody wrote, every read returns 404 from the
first second and the summary reports 100% failure and a downtime equal to the whole run. That
is the probe missing a key, not the service being down. Sanity-check by reading the key at the
departing frontend **before** starting the move.

Rules that matter:

- **Move exactly one member per epoch.** `--nodes` must have the **same cardinality** as the
  current placement; shrink is rejected outright. Moving 2 of 3 at once loses quorum and
  produces a real client-visible outage.
- Node IDs are **numeric** on this pod (`1`..`6`), not `AR0`.
- The prompt needs the literal word `yes`; `yes |` alone loops forever. There is no `--yes`
  flag on `move`.
- `--leader <id>` optionally names the coordinator, and must be one of `--nodes`.

## 5. Verify

```
./bin/xdn-linux-amd64 service info casskv     # epoch advanced, joiner listed
```

Check, in order:

1. **Epoch advanced** past its previous value.
2. **Departing host has no containers** for the service, joiner has them running.
3. **Identity inherited**: the joiner reports the departed member's protocol identity, not a
   new one. rqlite `GET /status` → `store.node_id`; Cassandra `nodetool status` host id;
   MongoDB `rs.status()` member name; MySQL `server_uuid`.
4. **`XDN_CLUSTER_ORDINAL` on the joiner equals the departed member's ordinal.**
5. **Seeded rows still readable** from every replica, including the joiner.
6. **The departing AR still answers clients** (it proxies). This is the property that keeps
   downtime near zero.

## 6. Read the probe output

```
python3 - <<'PY'
import json; d=json.load(open('/home/fadhil/reloc-results/cass-reloc.json'))
print(json.dumps(d['meta']['summary'], indent=2))
PY
```

`downtime_s` is the number that matters. The probe's floor is its own request gap
(`--gap`, default 0.25 s), so anything at ~0.26 s means **no observed downtime**.

## Results measured on this pod

Utah pod `xdn-r6525`, 7x c6525-25g, 3-member services, one member moved per run. The probe
ran 2 closed-loop clients at ~7.5 req/s each. "Survivor" is a frontend that stays put;
"departing" is the frontend of the host losing its member, which proxies during the handoff.

| Backend | Move | Epoch advanced | Member back on joiner | Survivor downtime | Departing-frontend downtime | Failed requests |
|---|---|---|---|---|---|---|
| rqlite (bookcatalog pod) | node 5 to node 3 | 0.41 s | 3.0 s | none (0.26 s floor) | 1.19 s | 1 of 2282 |
| Cassandra (`casskv`) | node 6 to node 2 | 1.75 s | 10.5 s to 3 UN | none (0.26 s floor) | 6.59 s | 2 of 2714 |
| MySQL Group Replication (`mysqlkv`) | node 6 to node 2 | 1.76 s | 20.6 s to 3 ONLINE | none at the move | 17.83 s | 5 of 2382 |
| MongoDB (`mongokv`) | node 3 to node 2 | 1.75 s | 15.0 s to 3 healthy | none | 6.91 s | 2 of 2327 |

Identity was preserved in every completed run: the joiner inherited the departing member's
ordinal, its `replica-N` alias and its data. Cassandra's joiner came back with the same host
id (`176ad49c...`) and the same overlay IP (`10.0.2.4`) as the member it replaced, rqlite's
joiner reported the same `store.node_id` (`replica-2`), and the MySQL joiner came up with the
departed member's `server_id` 3 and `server_uuid` `45057e56...0304`, so Group Replication saw
a member restart rather than a new member. Rows seeded before each move were readable from
every replica afterwards, including the joiner.

MongoDB's joiner came up as ordinal 1 and the replica set still reported `replica-0`,
`replica-1` and `replica-2` with one primary and two secondaries, so mongod saw a member
restart rather than a reconfiguration. MongoDB was measured twice; the first run's
departing-secondary probe was discarded because it read a key that had never been written,
which returns 404 from the first second and looks like a total outage. Its primary-side
result matched the second run exactly, at zero failures.

The survivor's only notable gap in the MySQL run, 0.76 s, happened at t=157 s, more than two
minutes after the move at t=20 s, so it is ordinary write jitter and not relocation downtime.

**The departing-frontend gap tracks `stop_grace_seconds`, not the protocol.** Ordered by that
setting, the gaps line up almost exactly with how long the member is given to shut down:

| Backend | `stop_grace_seconds` | Departing-frontend gap |
|---|---|---|
| rqlite | 15 (default, exits immediately) | 1.19 s |
| Cassandra | 5 | 6.59 s |
| MongoDB | 5 | 6.91 s |
| MySQL Group Replication | 15 (graceful group exit) | 17.83 s |

So the tuning lever for client-visible downtime at the departing host is the stop budget, and
the floor is however long that member takes to stop and the joiner takes to answer. A client
pinned to any surviving host pays nothing in every case.

**A survivor frontend saw no downtime in any run.** Clients pinned to a host that keeps its
member are unaffected. The only measurable gap is at the frontend of the host that loses its
member, and it stays within the member's stop-and-restart window.

**PostgreSQL has no cluster-mode support in this repo.** There is no service directory, spec,
HTTP shim or member image for it, so there is nothing to relocate. Adding it means writing a
member image whose entrypoint maps `XDN_CLUSTER_*` onto streaming replication (primary plus
standbys), plus a `postgres-http` shim, in the shape of `services/mysql-cluster/` and
`services/mysql-http/`.

## Two traps that will cost you an hour

**Run every long experiment detached on the driver, never as a foreground `ssh` command.**
Long-lived SSH sessions to this pod get closed by the remote host mid-run. The script itself
survives, but its stdout is gone, so results printed to the terminal are lost. Write results
to files and launch like this, then poll with short, separate SSH calls:

```
setsid nohup bash ~/exp/reloc-mysql.sh >/dev/null 2>&1 < /dev/null &
ssh <driver> 'grep -q DONE ~/reloc-results/mysql-run.log'     # short calls survive
```

Have the script redirect its own output as its first line: `exec > ~/reloc-results/run.log 2>&1`.

**Do not embed quoted SQL or JavaScript in a remote command typed through nested quoting.**
A predicate written as `MEMBER_STATE = 'ONLINE'` loses its inner quotes when passed through
`ssh '...'`, silently becoming `MEMBER_STATE = ONLINE`, which is a column reference, not a
string. The query then errors, the readiness check never turns true, and the run sits in its
wait loop until the budget expires. Write the script to a local file, `scp` it, and run it by
name. Verify with `bash -n script.sh` first.

Formation checks that quote correctly, run from the driver:

```
# MySQL Group Replication: expect 3
SQL="select count(*) from performance_schema.replication_group_members where MEMBER_STATE = 'ONLINE'"
ssh 10.10.1.1 "sudo docker exec \$(sudo docker ps --filter ancestor=xdn-mysql-cluster:test \
  --format '{{.Names}}' | head -1) mysql -uroot -pxdnpass123 -N -B -e \"$SQL\""

# Cassandra: expect 3 lines starting UN
nodetool status | grep -c '^UN'

# MongoDB: expect one PRIMARY and two SECONDARY
mongosh --quiet --eval "rs.status().members.map(m => m.stateStr).join(',')"

# rqlite: expect 3 entries, all reachable
wget -qO- http://127.0.0.1:4001/nodes
```

## Known pitfalls

- **A freshly started joiner returns 500 for a second or two** before it re-establishes
  contact. `XDN_CLUSTER_JOINER_GRACE_MS` (default 5000) is the window in which the joiner's
  own frontend proxies instead of forwarding into a member that is not listening yet.
- **`stop_grace_seconds` is the SIGTERM budget during handoff** (spec field, default 15).
  Crash-consistent stores should lower it: Cassandra and etcd to 3-5, or they always burn the
  full default before being killed, adding ~13 s of pure downtime. MySQL Group Replication
  wants the graceful default so the member leaves the group cleanly.
- **The bookcatalog sidecar races rqlite startup** and returns
  `{"error":"don't have any cluster info"}`. Restart just that sidecar once rqlite is healthy.
- **The RC marks the epoch READY on the survivors' majority** and does not re-send START_EPOCH
  to a straggling joiner. `service info` showing the joiner unreachable for ~15 s is cosmetic;
  a joiner-side retry loop covers it.
- **Writes are not accepted everywhere for every backend.** MongoDB accepts writes only at the
  current primary's frontend, Redis only at replica-0's. Cassandra, rqlite and multi-primary
  MySQL accept writes at any frontend. Point the write loop accordingly.
- **Relocating the leader costs one election**, worth a sub-second latency spike and possibly a
  single failed in-flight write. `XDN_PLACEMENT_COORDINATOR_LAST` (default on) retires the
  leader last so a rolling migration pays this once.

## Cleanup

Destroy the service before starting the next backend, then sweep any stragglers. A leftover
container from a previous run will skew the next measurement.

```
echo yes | ./bin/xdn-linux-amd64 service destroy casskv    # or bookcat / mysqlkv / mongokv
sleep 10
for n in 1 2 3 4 5 6; do
  ssh 10.10.1.$n 'L=$(sudo docker ps -aq); [ -n "$L" ] && sudo docker rm -f $L >/dev/null; \
    echo "10.10.1.'$n' now=$(sudo docker ps -q | wc -l)"'
done
```

To restart the whole fleet from scratch: `bash ~/pod-stop.sh && bash ~/pod-start.sh`.
