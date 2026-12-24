# Transparent relocation of cluster-mode services: exploration log

Goal: relocate the replica set of a self-clustering service (rqlite here) across
XDN nodes such that (a) the replicas are never told they are being moved and
(b) clients never notice the replica they talk to has moved, ending up connected
to the closest replica before and after. Focus is step (3) of the plan:
launch → coordination pattern → **relocate based on client geo distribution**.

Testbed for all entries unless noted: 7 Xen VMs on one Emulab d710 host
(1 vCPU / 1 GB each), RC + driver on vm6 (10.10.1.7), ARs 1–6 on vm0–vm5
(10.10.1.1–.6), Docker swarm overlay, `xdn-rqlite-cluster:test` image
(rqlite 8.43.4). Absolute latencies are noisy on this host; the mechanisms and
availability windows are what matter. Raw CSVs and logs live on vm6 under
`~/exp/`.

## Status summary (as of 2026-09-10, after E1–E20; validated on the Utah c6525 pod)

**What works end to end** (all on the Emulab VM pod, rqlite 3 replicas):

1. *Identity-preserving relocation* of a cluster member driven by XDN's normal
   epoch reconfiguration (`xdn service move` or the RC's own placement
   decision): the joiner inherits the departing member's ordinal (alias
   `replica-N`, Raft node id) and data dir; survivors adopt their running
   containers into the new epoch untouched; the departing container is removed
   at drop-epoch. Peers see a member restart at a new address, never a
   membership change → constraint (a).
2. *Client transparency*: the departing AR (and any AR that does not host the
   member, or hosts one that is not yet serving) proxies client requests to a
   live replica's frontend, survivors first; clients that re-resolve land on
   the closest replica. Zero client-visible failures for pinned clients (E4,
   E6) → constraint (b), modulo the Raft leader-election blip when the leader
   itself moves (≤0.6 s latency spike, at most one failed in-flight write).
3. *Demand-driven rolling migration*: `XdnGeoDemandProfiler` steps the replica
   set toward the demand centroid one member per epoch with a cooldown, so a
   full east→west move of a 3-member Raft cluster completes in 2–3 epochs
   (~32 s apart) without ever losing quorum; bulk moves lose quorum (E7).
4. *Leader-aware ordering* (E12): the RC infers the cluster's coordinator from
   the bandwidth profiler's fan-out (never asking the blackbox) and retires it
   last, so a full migration costs exactly one leader election.
5. *Full identity preservation* (E14): the relocated member keeps its alias,
   its Raft id, its data dir AND its overlay IP (`--ip` pinning), so even
   address-identified protocols should see a reboot, not a new node.
6. *Protocol-agnostic* (E15): the same path relocates rqlite, etcd and
   Cassandra members with no image changes; Cassandra's IP-based identity
   survives thanks to overlay-IP pinning.
7. *Fault tolerance of the handoff* (E13): a departing AR paused through the
   whole move no longer loses the member — drop-epoch archives an un-handed-off
   member, survivors keep answering old-epoch final-state requests, and the
   joiner retries until it recovers (41 s after the move in the test).

**Numbers to remember:** handoff (stop + archive + pull) 2.5–3.3 s for a small
member; member unreachable ~5–8 s; 146 MB member ≈ 30 s here, of which 14.5 s is
the 12 MB/s VM link (sub-second on the Utah pod), ~5 s archive+unpack on 1 vCPU,
~2.5 s stop grace, ~3–5 s container start.

**Code map (branch quorum-probe, uncommitted):** `cluster/ClusterOrdinals`,
`cluster/ClusterTopology`, `cluster/StatefulClusterReplicaCoordinator`
(ordinal map from `ServiceProperty`), `XdnGigapaxosApp` (`reviveClusterService`,
`pullClusterMemberState`, `clusterHandoff`, `isClusterMemberServing`,
`proxyHttpRequest`, join retry), `XdnReplicaCoordinator.handleClusterRelocationTraffic`,
`XdnGeoDemandProfiler` (rolling + cooldown + warm-up), `LargeCheckpointer`
(256 KB buffers), config knobs `XDN_PLACEMENT_MAX_CHANGES_PER_EPOCH`,
`XDN_PLACEMENT_COOLDOWN_MS`, `XDN_PLACEMENT_WARMUP_MS`,
`XDN_CLUSTER_JOINER_GRACE_MS`, `XDN_CLUSTER_HANDOFF_GZIP`,
`XDN_PLACEMENT_COORDINATOR_LAST`, `XDN_CLUSTER_HANDOFF_PIN_IP`. Tests:
`XdnClusterOrdinalsTest`, `XdnGeoPlacementSteppingTest` (unit, JDK-only);
`XdnClusterRelocationTest` (integration: 4-AR `XdnTestCluster` — the harness
now takes an AR count — rqlite relocation end to end, added to the CI
matrix); existing `XdnGeoDemandProfilerTest` still green.

**Open items:** RC declares an epoch READY on the survivors' majority and never
re-sends START_EPOCH to a straggler (mitigated by the joiner-side retry loop and
archive-before-drop, E13); `xdn service info` shows a joiner as "unreachable"
until it serves; shrink / membership change unsupported by design; pre-copy
for large immutable-file stores; real DNS steering (xdn-dns, currently
AAAA-only) instead of placement-API polling in the client.

---

## E1 — 2026-09-08 — Manual identity-preserving relocation of one rqlite member

**Question.** Can a Raft member be moved to another host without its peers
seeing a membership change, if it keeps its name, data dir, and overlay alias?

**Setup.** `xdn cluster launch rq --image xdn-rqlite-cluster:test --port 4001
--peer-port 4002 --state /rqlite-data/ --num-replicas 3` → replica-0/1/2 on
nodes 1/3/6, leader replica-0 on node 1. Client load (`rq-load.sh`, ~4 req/s per
probe): writes via node 1's frontend (stable), writes and `level=none` local
reads via node 6's frontend (the member being moved). Relocation by hand
(`rq-relocate.sh`): stop replica-2 on node 6 (+ its bw-probe sidecar), tar the
76 KB data dir to node 4, `docker network disconnect` + `rm` at the source to
free the alias, then `docker create` → `network connect --alias replica-2` →
`start` on node 4 with the same `XDN_CLUSTER_*` env.

**Result.**

| Step | Time |
|---|---|
| stop at source (bw-probe ignores SIGTERM → full 10 s grace) | 14.5 s |
| state copy | 1.3 s |
| alias release at source | 1.1 s |
| create + connect + start at destination | 5.0 s |
| `/readyz` at destination | 0.6 s |
| synced with leader (`/readyz?sync`) | 1.6 s |
| **member unavailable window** (source stopped → dest ready) | **~8 s** |

- Peers: `/nodes` on every survivor shows replica-2 reachable again under the
  same id and `replica-2:4002` address. No membership change, no election
  (a follower moved). Constraint (a) holds: the member only experienced a
  restart, which is ordinary crash recovery for it.
- Leader-side client: 159/159 writes OK, mean 0.16 s, max 0.37 s, no blip.
- Client pinned to node 6's frontend: 100% 503 from the stop onward and
  **never recovers**, because that AR keeps forwarding to a dead published port
  and XDN has no idea the member moved. This is the constraint (b) gap.

**Findings.** rqlite's `-node-id replica-N` + name-based `-raft-adv-addr`
make identity inheritance work out of the box; Docker's embedded DNS re-points
the alias when the new container attaches. Most of the window is docker
create/start on a 1 vCPU VM and the probe's 10 s stop grace (kill it instead).

---

## E2 — 2026-09-08 — XDN-driven relocation via `xdn service move` (new code)

**Question.** Can XDN's normal epoch reconfiguration drive E1's mechanism, with
survivors untouched and the joiner inheriting the departing member's identity?

**Code (branch quorum-probe, uncommitted).**

- `ClusterOrdinals.assign(prevMap, nodes)` — deterministic ordinal assignment
  every node evaluates identically: survivors keep ordinals; departing and
  joining nodes are sorted and paired, joiner *i* inherits departing *i*'s
  ordinal and pulls its state; extra joiners get free ordinals (JOIN phase);
  shrink is rejected. Unit-tested (`XdnClusterOrdinalsTest`, 6 tests).
- `ClusterTopology` now carries the full ordinal map plus the handoff source
  node/address. `StatefulClusterReplicaCoordinator.createReplicaGroup` derives
  it from the ordinal map persisted in `ServiceProperty` (carried inside the
  `xdn:final:<epoch>::<property>::cluster` payload; `getFinalState` now emits
  that token instead of crashing on a missing tar).
- `XdnGigapaxosApp.reviveClusterService`: **survivor** adopts its running
  container into the new epoch (bookkeeping only; the old-epoch instance entry
  is removed so drop-epoch deletes nothing); **joiner** creates the new-epoch
  instance and runs the cluster init path, where `pullClusterMemberState` stops
  the departing member over ssh (kill probe, stop sidecars, stop member,
  disconnect alias) and streams its data dir in via tar before the container is
  created under the inherited alias. Drop-epoch at the source removes the
  stopped containers and the state dir.

**Run (move1).** Placement 1/3/6 → `xdn service move rq --nodes 1,3,2`
(node 6 departs, node 2 joins as replica-2), same load as E1 with node 6 as the
"moving" frontend.

| Event (from RC FINE log, T0 = move issued) | Time |
|---|---|
| epoch 1 READY (survivors acked in <100 ms; majority rule) | T0 + 0.3 s |
| joiner stops the member at node 6 (handoff begins) | T0 + 6.5 s |
| handoff pull complete | +3.2 s |
| joiner acks START_EPOCH (member up, port answering) | T0 + 15 s |
| drop-epoch acked by node 6 (containers + dir removed) | T0 + 9.7 s |

- Survivors logged `cluster survivor adopted rq into epoch 1` and kept their
  epoch-0 containers running; no restart, no Raft disturbance.
- Joiner logged `inheriting from node 6`; `/nodes` from a survivor shows all
  three reachable, leader unchanged; node 2's local read returns all rows;
  writes at node 2 succeed. Node 6 has no containers left.
- Leader-side client: 195/195 OK. Client pinned to node 6: 503 from T0+6.5 s
  onward (154 failures), same gap as E1.
- Note: the RC declares the epoch READY on the survivors' majority before the
  joiner is even running, so `service info` shows the joiner as *unreachable*
  for ~15 s. Cosmetic but visible.

**Findings.** The epoch machinery fits with no protocol change: stop is a
no-op for cluster services, so survivors are never touched, and the joiner
drives the handoff. The ~6 s before the handoff starts is gigapaxos'
final-state fetch (`WaitEpochFinalState` sleep + one round trip) plus docker
housekeeping on the joiner. Open: the departing AR must keep serving its
clients (proxy to a live replica) — next entry.

---

## E3 — 2026-09-08 — Client transparency: departing AR proxies to a live replica

**Question.** Can a client that stays pinned to the departing node's frontend
keep working through the move (constraint b), with no client-side logic?

**Code.** The handoff is now an HTTP control request between ARs instead of
ssh: the joiner POSTs `/_xdn/cluster/handoff` with header
`X-XDN-Cluster-Handoff: <joinerId>` to the departing AR's frontend; that AR
(`XdnGigapaxosApp.clusterHandoff`) kills the probe, stops sidecars, stops the
member gracefully, disconnects it from the overlay, tars the data dir and
returns a gigapaxos `LargeCheckpointer` handle, which the joiner fetches and
unpacks (`pullClusterMemberState`). No ssh trust between ARs is needed any
more. Because the departing AR handles that request itself, it learns where its
member went and records a *forward target*.

`XdnReplicaCoordinator.handleClusterRelocationTraffic` then intercepts client
HTTP traffic (single requests and batches) for a cluster service when (i) this
node handed its member off, or (ii) this node never hosted the service (stale
DNS / client knows an old node). Requests are proxied to another AR's frontend
via the existing Netty forwarder, stamped `X-XDN-Proxied-By` to prevent loops.
Candidates come from the RC placement API (`/api/v2/services/<n>/placement`,
cached 2 s) plus the handoff target.

**Run (move2).** Same as E2 (1/3/6 → 1/3/2; pinned client on node 6).

| Pinned-client view (node 6) | Window |
|---|---|
| 200 (member still local) | until T0+5.0 s |
| 503 (proxied to joiner, which was still starting) | T0+5.0 → 14.3 s (14 req) |
| 500 (joiner up, member had no leader yet) | T0+14.3 → 16.6 s (5 req) |
| 200 (proxied to joiner) | from T0+16.6 s, stays up |

- Leader-side client: 180/180. Strong count = joiner's local count = 70.
- Case (ii) worked incidentally: a read sent to node 2's frontend *before* it
  hosted anything was proxied to a survivor and returned the right count.

**Findings.** Constraint (b) is met in the sense that the pinned client
recovers with zero client-side change, but the naive target order (joiner
first) left an ~11.6 s hole because the joiner is exactly the replica that is
not serving during a relocation. Fix in progress: survivors first, probe the
joiner every 2 s, switch to it once it answers (E4).

## E4 — 2026-09-08 — Survivor-first proxying: zero client-visible failures

**Change.** In `handleClusterRelocationTraffic` the proxy target list is now:
survivors from the RC placement first; the joiner (handoff target) is probed
first only every 2 s until it has answered one proxied request successfully,
after which it becomes the preferred target (it is the natural successor for the
departing node's clients).

**Run (move3).** Same setup as E2/E3 (1/3/6 → 1/3/2, pinned client on node 6,
~90 s of load, move at T0+15 s).

| Probe | 200 | non-200 |
|---|---|---|
| writes via stable AR (node 1) | 177 | 0 |
| writes via departing AR (node 6) | 177 | 0 |
| `level=none` reads via departing AR (node 6) | 177 | 0 |

- Handoff pull 2.8 s; all three members reachable ~9 s after the move; drop
  epoch acked by node 6 at ~T0+10 s; strong count 84 = writes issued.
- The pinned client never saw the move. Survivors were never restarted. The
  member was never told anything.
- Residual: a request sent to the **joiner's own** frontend during its startup
  window got `Service temporarily unavailable`, because the joiner registers its
  coordinator before the member is up and forwards into a not-yet-listening
  port. Fix: treat "hosted here but not yet serving" like "not hosted here" and
  proxy to survivors (next).

**Where this leaves constraint (b).** For clients that keep hitting the old
frontend: fully transparent. For clients that re-resolve (DNS with 1 s TTL, or
the placement API): they land on the joiner, which now also proxies until its
member is live. What is *not* yet done is steering clients to the *closest*
replica by geography and triggering the move from client geo demand — that is
the next exploration.

---

## E5 — 2026-09-08 — Demand-driven rolling relocation (step 3 end to end)

**Question.** Can client geo demand drive the relocation of a whole rqlite
replica set from one region to another without ever losing quorum, while
clients keep hitting their closest replica?

**Setup.** Two emulated regions in `conf/gigapaxos.xdn.reconfig7.emulab.properties`:
nodes 1/2/3 geolocated in Virginia, nodes 4/5/6 in the Bay Area;
`DEMAND_PROFILE_TYPE=XdnGeoDemandProfiler`. Two client populations
(`geo_client.py`) each re-resolve the closest frontend from the RC placement
API every 1 s (stand-in for the 1 s-TTL geo DNS) and send writes + local reads
with `X-Client-Location`. Phases: 0–45 s east+west balanced (4+4 req/s), then
west only (8 req/s). Initial placement 1/3/6.

**Policy change.** `XdnGeoDemandProfiler` now applies a *rolling* constraint:
`XDN_PLACEMENT_MAX_CHANGES_PER_EPOCH` (default 1) swaps per epoch — retire the
current member farthest from the demand centroid, admit the closest ideal
member — and `XDN_PLACEMENT_COOLDOWN_MS` (30 s) between changes so the previous
joiner is live before the next swap. Unit-tested (`XdnGeoPlacementSteppingTest`).
First attempt did nothing: the RC consults the profile twice per demand report
(metadata path + legacy path) and the first call's `justReconfigured` armed the
cooldown for the second → fixed by caching the decision for 5 s and starting
the cooldown only on decisions that change the set.

**Run (geo2).** RC decisions (profiler INFO log) and observed epochs:

| t | decision | set |
|---|---|---|
| +15 s | centroid (38.6,-77.7), only east reports had arrived yet | 1,3,6 → **1,2,3** |
| +45 s | centroid (38.0,-103.8), ideal 4,5,6 | → **1,2,5** |
| +79 s | centroid (37.8,-108.4) | → **1,5,6** |
| +111 s | centroid (37.7,-112.1) | → **4,5,6** (ideal reached) |

- One member per epoch, ~32 s apart; the cluster kept a majority throughout.
  Identities were preserved across chained handoffs (replica-2: node 6 → node 2
  → node 6; replica-0 stayed on node 1 through three epochs, then → node 4).
  Every handoff pull took 2.5–3.3 s.
- Clients followed placement: east → node 3 then node 2; west → node 6 → node 1
  → node 5 → node 6 (closest west node) at the end.
- Failures: 6 + 4 `500`s at freshly started joiners (node 2 at +22 s, node 5 at
  +59 s) — the member answers on its port a couple of seconds before it has
  re-established leader contact. And ~100 s of client timeouts on node 6 after
  epoch 4: node 6 had kept a **stale forward target** from its epoch-1
  departure, so when it re-joined it proxied everything instead of serving,
  and the proxy chains through other departing nodes exceeded the 3 s client
  timeout. Both are frontend bugs, not protocol problems.

**Fixes (for E6).** Clear the forward target when a node hosts the member
again; add `XDN_CLUSTER_JOINER_GRACE_MS` (5 s) during which a just-started
joiner's frontend still proxies to survivors; reset the per-cycle
ready/probe caches on each handoff.

**Findings.** Step (3) works as a closed loop: demand → RC placement → epoch
reconfiguration → identity-preserving handoff → clients re-resolve. The
rolling constraint is what makes it safe for a quorum system. Two things worth
a knob later: (1) the very first decision was made on one region's reports
only (a minimum-samples / warm-up threshold would avoid a spurious first hop);
(2) the AR-side proxy makes the *departing* node a transient hop, so tail
latency for pinned clients rises by one AR round trip until DNS moves them.

## E6 — 2026-09-08 — geo3: rolling relocation with the frontend fixes

Same protocol as E5 (initial 1/3/6; east+west balanced 45 s, then west only).

| t | decision | set |
|---|---|---|
| +15 s | centroid (37.5,-122.2) (west reports arrived first this time) | 1,3,6 → **1,5,6** |
| +46 s | centroid (38.0,-103.4), ideal 4,5,6 | → **4,5,6** |

| Region | requests | failures |
|---|---|---|
| east (until +45 s) | 117 writes + 117 reads | 1 write `500` at node 5, t+45 s |
| west | 1062 writes + 1062 reads | 0 |

- West clients stayed on node 6 (the closest west node) from start to end;
  p50 write latency 50 ms, p95 158 ms (east: 72 / 235 ms). No timeouts, no
  proxy chains: the stale-forward-target bug is gone and the joiner grace
  absorbed the post-start window.
- The one remaining failure coincides with epoch 2, when replica-0 (node 1,
  the Raft leader at the time) was handed off to node 4: rqlite runs a leader
  election (~1–2 s) and an in-flight write at a *surviving* node fails with
  `500`. This is the intrinsic cost of relocating the leader, not a frontend
  issue — it motivates leader-aware ordering (move followers first, or transfer
  leadership before moving) which needs the coordination-pattern inference
  from step (2) to know who the leader is without asking the blackbox.
- Observation on decision timing: the first decision again used a single
  region's reports (whichever AR reported first). A warm-up / minimum-samples
  threshold would avoid the spurious first hop in mixed-demand situations.

**Status vs the goal.** (a) replicas never told: yes — each moved member only
sees a restart with its own state; survivors untouched. (b) clients unaware:
yes for pinned clients (proxy) and for re-resolving clients (closest replica
before and after), modulo the leader-election blip.

## E7 — 2026-09-08 — Baseline: bulk relocation (no rolling constraint)

Same setup, `XDN_PLACEMENT_MAX_CHANGES_PER_EPOCH=0` (unlimited), west-only
demand from t=0, initial 1/3/6.

- RC decision at +11 s: 1,3,6 → 4,5,6 in ONE epoch (node 6 survives; nodes 1
  and 3 hand off to 4 and 5 simultaneously, pulls 3.0 s and 3.8 s).
- Client (west, pinned by geo to node 6, a survivor): reads `level=none`
  710/710 OK; writes **39 × `500` between t+15 s and t+21 s** — two of three
  Raft members were down at once, so the survivor had no quorum and could not
  commit. Rolling (E6) had 1 failure for the same migration.

| Policy | members moved per epoch | client write failures | quorum lost |
|---|---|---|---|
| bulk (E7) | 2 | 39 (6 s window) | yes |
| rolling (E6) | 1 | 1 (leader election) | no |

This is the quantitative argument for the rolling constraint in the design.

## E8 — 2026-09-08 — Relocating the Raft leader vs a follower (`xdn service move`)

Running service at {4,5,6} after E7; leader identified via each member's
`/status` (experiment-side only — XDN itself does not know). Probes: writes and
`level=none` reads through a surviving frontend and through the moving node's
frontend, ~4/s each, 75 s, move at +15 s.

| Moved member | node → node | stable-frontend failures | moving-frontend failures | max write latency (stable) |
|---|---|---|---|---|
| leader (replica-2) | 6 → 1 | 0 / 138 | 0 / 138 | 0.63 s |
| follower (replica-2) | 1 → 2 | 0 / 137 | 1 write + 1 read `000` at T0+0.4 s (client-side connection error) | 0.42 s |

- Moving the leader triggered an election, but rqlite queues forwarded writes
  until a leader exists, so clients saw a ~0.6 s latency spike rather than
  errors. The single `500` in E6 was a write already in flight at the exact
  moment leadership was lost. Leader-aware ordering would remove that corner
  case but is not required for correctness with rqlite.
- After the move the leadership settled on node 5; identities stayed stable
  (replica-2 moved 6 → 1 → 2 across the two runs).

## E9 — 2026-09-08 — Handoff time vs state size, and a failure found

`state-scale.sh`: relocate a follower with `xdn service move` while sampling
the moved member's reachability (survivor's `/nodes`, 0.5 s) — first with the
small DB, then after bulk-inserting rows.

| State dir | archive | source stop+archive | joiner pull | member unreachable |
|---|---|---|---|---|
| 2 MB | 188 KB | 2.4 s | 2.5 s | ~5 s |
| 103 MB (one repeated 4 KB pad ×12.5k rows) | 0.96 MB (gzip collapsed it) | 5.2 s | 6.8 s | 11 s |
| 244 MB (+12.5k rows of unique random 4 KB) | 78 MB | **failed** | — | member lost |

**What failed.** On the source, `tar` exited 1 ("file changed as we read it")
— the data dir was still being written when archiving started, i.e. the
member had not actually stopped within `docker stop`'s grace on the 1 vCPU VM
(a large rqlite shuts down slowly). The handoff answered HTTP 500, the joiner's
epoch-start task threw and retried three times, but the RC had already
declared epoch 7 READY on the two survivors' acks and sent DROP_EPOCH to the
source, which deleted its instance and data dir. The 78 MB archive was written
anyway and survives on node 1, but replica-2 was absent from the cluster
(`/nodes`: reachable=false) — degraded to 2 of 3 with no automatic recovery,
because the RC does not re-send START_EPOCH to a straggler once it has a
majority.

**Fixes (this commit).** In `clusterHandoff`: wait for
`docker inspect .State.Running == false` after `docker stop` (kill on
timeout) before archiving; `--warning=no-file-changed` and accept tar status 1
once quiescence is confirmed; archive to `.part` then rename; **remember the
completed handoff per service** so a retried or late joiner request is served
from the archive even after the source has dropped its epoch and instance.

**Open (design).** The RC's majority semantics make "joiner never came up" a
silent degradation for cluster services. Options: (i) treat START_EPOCH acks as
required from *all* new actives for cluster-mode records; (ii) an AR-side
watchdog that re-requests the handoff until the member is live; (iii) let the
next demand-driven epoch heal it — today a "survivor without a running member"
would start a fresh empty member under the same Raft id, which is unsafe and
must be blocked. Also worth noting: 78 MB of incompressible state means the
member is down for the whole copy; pre-copy while running + delta on stop
would bound the window for large, mostly-immutable state dirs (LSM/SSTables),
but does little for rqlite whose big files (raft.db, db.sqlite) change in place.

## E10 — 2026-09-08 — Large state with the hardened handoff; compression cost

**Run (50mb-rand2, gzip on).** Fresh cluster, +12.5k unique random 4 KB rows
(state dir 146 MB), relocate a follower (node 1 → node 2):

| Phase | Time |
|---|---|
| stop member (verified not running) | 2.5 s |
| tar + gzip at source (1 vCPU) → 77 MB | 11.9 s |
| joiner: fetch handle + unpack + start | 23.8 s total |
| **member unreachable** (survivor's view) | **28.6 s** |

No errors; the E9 failure mode is gone (stop is verified before archiving,
tar's "file changed" status is tolerated, the archive is retained for retried
requests).

**Where the time goes.** Compression dominates on a small AR; on a LAN the
transfer itself is cheap. New knob `XDN_CLUSTER_HANDOFF_GZIP` (default off,
plain tar; unpack auto-detects). Also added in this round:
`XDN_PLACEMENT_WARMUP_MS` (25 s, no placement decision before every region has
had a chance to report), a guard that refuses to start a survivor's member from
empty state under an existing Raft identity, and a joiner-side retry loop
(every 10 s, up to 10 min) so a failed handoff no longer leaves the cluster
silently degraded when the RC does not re-send START_EPOCH.

## E11 — 2026-09-08 — Where the large-state relocation time goes

Three relocations of the same 146 MB rqlite member (follower, `xdn service
move`), joiner phases instrumented:

| Variant | source stop | source archive | joiner fetch | joiner unpack | member unreachable |
|---|---|---|---|---|---|
| gzip (77 MB) | 2.5 s | 11.9 s | ~7 s | ~2 s | 28.6 s |
| plain tar (154 MB) | 2.2 s | 3.5 s | 14.5 s | 2.0 s | 30.6 s |
| plain tar, 256 KB transfer buffers | 2.6 s | 3.3 s | 14.6 s | 3.7 s | 31.0 s |

- Raw HTTP between two VMs measures **11.8 MB/s** (Xen vifs on a 2009 host,
  1 vCPU each), so the 10.6 MB/s checkpoint fetch is already at 90% of the
  testbed's link. On the Utah c6525 pod (25 GbE) the same fetch is sub-second
  and the archive + unpack (~5 s here on 1 vCPU) shrink with CPU. The
  1 KB→256 KB `LargeCheckpointer` buffer change is kept (it removes ~150k
  syscalls per 150 MB) but is not the bottleneck on this pod.
- gzip vs plain is a wash at 12 MB/s (CPU vs bytes); plain wins on a fast LAN,
  gzip on a WAN. `XDN_CLUSTER_HANDOFF_GZIP` (default off) exposes the choice.
- The remaining fixed costs per relocation are the stop grace (~2.5 s, rqlite
  shutdown) and container create/start + entry-port readiness (~3–5 s on these
  VMs). Together with the ~6 s the gigapaxos epoch machinery takes before the
  handoff request is issued, the practical floor for a small member here is
  the ~5–8 s unreachable window measured in E1/E2.

## E12 — 2026-09-08 — Leader-aware ordering from the coordination pattern (step 2 → step 3)

**Idea.** XDN never asks the blackbox who its leader is, but the bandwidth
profiler already sees it: the member whose coordination traffic fans out to
every `replica-*` peer is the leader (E11 snapshot: replica-0 sent 38 MB to
each peer while followers only talked to replica-0). New
`XDN_PLACEMENT_COORDINATOR_LAST` (default on): at decision time the RC fetches
each current active's replica-info, sums `txBytes` to `replica-*` peers, and if
one member's fan-out is ≥2× the runner-up it is *retired last* in the rolling
step order. Leaderless protocols (ratio ≈1) get no protection, correctly.

**Run (geo4).** West-only demand from t=0, initial 1/3/6, leader = replica-0 on
node 1 (east), leader tracked every second.

| t | RC | set | leader |
|---|---|---|---|
| +26 s | inferred coordinator **1** (fan-out 426 KB vs 145 KB) | | replica-0 (node 1) |
| +49 s | retire **3** (follower) first | 1,3,6 → 1,5,6 | unchanged |
| +77 s | retire **1** (leader) last | 1,5,6 → 4,5,6 | → replica-2 at +79 s |
| after | inferred coordinator 6 (= replica-2) | | |

- Exactly one leader election for the whole migration; clients: 737/738
  writes and 738/738 reads OK (the one `500` is the in-flight write at the
  election, as in E6).
- The fan-out ratio is only ~3× here because the west client's writes enter at
  node 6 and are forwarded to the leader over the peer link; still well above
  the 2× threshold. With writes entering at the leader the ratio is far larger.
- Cost: three short HTTP calls to the ARs per decision (cached 10 s), only on
  the RC.

This closes the loop the plan describes: (2) infer the coordination pattern
from traffic, (3) use it to relocate safely under geo demand.

## E13 — 2026-09-08 — Fault injection: departing AR paused during the move

**Method.** `xdn service move` of a follower, then immediately `SIGSTOP` the
departing AR's JVM for 25 s (`pkill -STOP -f ReconfigurableNode`), then
`SIGCONT`. This models a slow, partitioned, or wedged departing node.

**chaos1 (before fixes): data loss.** The RC declared the new epoch READY on
the two survivors and sent DROP_EPOCH to the (paused) source; on resume the
source executed the drop first — deleting its member and data dir before any
handoff had happened — and every joiner retry then failed with "hosts no
cluster member". replica-1 was gone for good (2-of-3 cluster, no automatic
recovery). Even in healthy runs the handoff had only a ~3 s head start on the
drop, so a slow joiner would have hit the same hole.

**Fix 1 — archive before drop.** `deleteContainerizedServiceInstance` on a
cluster member that has not been handed off now runs the same stop-and-archive
routine as the handoff (`archiveClusterMember`), remembers the archive in
`completedHandoffs`, and only then removes containers and the data dir; a late
handoff request is served from the archive. If archiving fails the data dir is
kept. The cluster coordinator also acks requests for a service it no longer
has (previously swallowed → hung clients), and the frontend proxies for a
member that is gone.

**chaos2: state preserved, joiner stuck.** On resume the source logged
`archived rq member ... for a late handoff (epoch dropped)` (102 KB), but the
joiner never got the epoch's *final state*: it had asked the (paused) source,
then the survivors — and survivors had already adopted their instance into
epoch 1 and answered nothing for epoch 0. Root cause in my adoption: it dropped
the old-epoch entry that `getFinalState` used.

**Fix 2 — survivors keep per-epoch cluster properties.** A per-service
`epoch → serialized property (with that epoch's ordinal map)` record answers
`getFinalState(old epoch)` after adoption, so a joiner can always learn the
previous ordinal map from any old member.

**chaos3 (both fixes):** joiner's first handoff attempt fails while the source
is paused → drop-epoch on resume archives the member → the joiner's retry
completes the handoff from the archive in 183 ms → member up under the
inherited id, all three reachable **41 s after the move**, pre-move row present.

Also found by the new local integration test (`XdnClusterRelocationTest`,
4-AR `XdnTestCluster`): the app lowercases node ids (`ar0`) while the config
uses `AR0`, so the departing AR could not resolve the joiner's frontend →
node ids are now resolved case-insensitively. The first version of that test
passed spuriously (the old member kept serving until drop-epoch); it now
requires the departing containers to be gone, the joiner to run an epoch-1
container, and `/status` at the joiner to report the inherited Raft node id.

Portability note from the same test on macOS (Docker Desktop): the archive step
used GNU tar's `--warning=no-file-changed`, which bsdtar rejects with exit 1 —
the same code my "file changed" tolerance accepted, so the handoff reported
success with no archive and every retry then found no member. The archive now
adds the flag only for GNU tar and accepts exit 1 only when the `.part` file
was actually written. The tightened test caught this (1 failed), as intended.

## E14 — 2026-09-08 — Preserving the member's overlay IP across relocation

**Why.** Name-based identity (`replica-N` alias) is enough for rqlite, etcd
and MongoDB, whose members address each other by hostname. Protocols that
identify members by *address* (Cassandra-style gossip rings, anything that
persists peer IPs) would see a relocated member as a new node. Docker's
attachable overlays let us pin the address: the departing AR now records the
member's overlay IP (from `docker inspect`, before stopping it) and returns it
in the handoff response; the joiner attaches with
`docker network connect --alias replica-N --ip <old ip>`, falling back to a
dynamic address if the old one is not yet released
(`XDN_CLUSTER_HANDOFF_PIN_IP`, default on).

**Run.** `xdn service move` of replica-2 (node 6 → node 2): overlay IP before
10.0.1.158, after **10.0.1.158**; all members reachable 10 s after the move;
joiner log `re-attached to xdn-cluster-rq as replica-2 with inherited IP`.
Pitfall found on the way: a stopped container reports an empty IP, so the
inspect must happen before `docker stop`.

**Consequence.** A relocated member now keeps name, IP, Raft id and data —
from the cluster's point of view it is the same machine that rebooted. This
should make the mechanism applicable to address-identified protocols
(Cassandra, Redis Cluster with announced IPs) without image-side changes; to
be validated on the Utah pod, where those images fit in memory.

`XdnClusterRelocationTest` passes locally in ~30 s with all of the above
(handoff 6.3 s on Docker Desktop, of which ~6 s is rqlite's own shutdown).

---

## E15 — 2026-09-09 — Generality: etcd and Cassandra through the same relocation path

The Emulab VMs went dark overnight (TCP accepts but no SSH banner, dom0 sshd
closed), so this round ran on Docker Desktop (8 CPUs, 11.7 GB) with the 4-AR
`XdnTestCluster`. `XdnClusterRelocationTest` is now a matrix of three
protocols; each case launches 3 members, writes, moves one member to the spare
AR via the placement API, and asserts: departing containers gone → joiner runs
an epoch-1 member → cluster healthy again → joiner reports the departed
member's protocol identity → pre-move value readable at the joiner → departing
frontend proxies → writes commit after the move.

| Protocol | identity checked | stop | archive | fetch+unpack | test wall time |
|---|---|---|---|---|---|
| rqlite (Raft, name-identified) | rqlite node id | 6 s | 0.1 s | 0.1 s (95 KB) | 30 s |
| etcd (Raft, name + member id) | 64-bit member id via `/v3/maintenance/status`; serializable read | 15.3 s (hit grace, SIGKILL, recovered from WAL) | 0.5 s (145 MB, WAL preallocation) | 0.5 s | 41 s |
| Cassandra (leaderless gossip, **IP-identified**) | overlay IP + host id from `nodetool status` on a survivor; all 3 `UN` | 15.6 s (hit grace) | 0.1 s | 0.06 s | 82 s |

- No image-side change was needed for any of them. etcd's data dir ignores
  `--initial-cluster` when a WAL exists, and Cassandra with `auto_bootstrap:
  false` and its system tables intact simply rejoins the ring as the same
  host.
- Cassandra is the case the overlay-IP pinning (E14) exists for: its peers
  know the member as 10.0.4.2, and it came back as 10.0.4.2 with the same
  host id, so gossip treated it as a node that rebooted.
- New per-image cost: both etcd (in a cluster; a standalone etcd stops in
  0.12 s) and Cassandra (its entrypoint's retry loop is PID 1 and does not
  forward SIGTERM) exceed the 15 s `docker stop` grace and are killed. Both
  recover from their logs, but a spec-level stop grace or a SIGTERM-forwarding
  entrypoint would cut ~13 s from each relocation.
- CI: the three cases run on one runner in the `XdnClusterRelocationTest`
  matrix entry; the Cassandra case uses 512 MB heaps so three members fit.

## E16 — 2026-09-09 — Multi-host etcd relocation on the pod (cross-host overlay + IP pinning)

The VMs came back (transient outage; uptime shows no reboot, state intact).
`etcd-move-exp.sh`: 3-member etcd at nodes 1/2/3, move node 3 → node 4 with
a 90 s probe (writes via node 1; writes and serializable reads via node 3, the
departing frontend).

- Joiner reports the departed member's id `2418627582908625501` 62 s after the
  move, re-attached with the inherited overlay IP 10.0.2.4 across hosts,
  serializable read of the pre-move key succeeds at the joiner, writes commit.
- Source: stop **17.7 s**, archive 1.8 s (145 MB, WAL preallocation); joiner:
  fetch 16.8 s at the pod's 12 MB/s link, unpack 4.8 s.
- Probes: stable node 133/133; departing node 130/133 writes and 129/133
  reads — the 7 failures are 3 s client timeouts inside the stop window, when
  the local etcd was shutting down but not yet gone.

**Takeaway.** Mechanism identical to the single-host test; on this pod the
relocation window is dominated by etcd's in-cluster shutdown (17.7 s, vs
0.12 s standalone) and by the 145 MB WAL preallocation over a slow link.
Both are image/testbed costs, not XDN costs; see the shutdown diagnosis below.

## E17 — 2026-09-10 — The 15 s member stop: investigation and a spec knob

**Symptom.** In every handoff of an etcd or Cassandra member, `docker stop`
ran to the 15 s grace and the member was killed; rqlite stopped in ~2.5 s.

**What it was not.** Measured one variable at a time on the pod: not client
load on the departing node (no-load run: 16.9 s); not the caller (the same
`docker stop` took 16.5 s from a shell and 2.5 s from a JVM on other
occasions); not the bandwidth-probe sidecar (killing it first or not: 2.3 s
vs 2.5 s); not recent traffic through the AR (stops right after 20 forwarded
requests: 2.5 s). One contaminated experiment (a peer I had left stopped and
detached) showed a *different* 15 s stall with `lookup replica-0: no such
host` retries, which is etcd's version-monitor blocking shutdown while a peer
is unresolvable — real, but not the handoff case. In the handoff case etcd
logs `closing etcd server` and then nothing at all until SIGKILL.

**What correlates.** Every slow stop was a member's first stop since cluster
formation (3–6 min old); every fast stop was of a member that had been
restarted before. I did not root-cause this inside etcd (its `embed.Close`
sequence waits up to `ReqTimeout` per server context on active connections and
gRPC streams, which fits a ~2 × 7 s silence) and stopped here: it is an
image-internal shutdown behavior that XDN cannot fix generically.

**Mitigation.** New optional spec field `stop_grace_seconds` (default 15,
`ServiceProperty`, serialized so it survives epochs): seconds a member gets to
exit on SIGTERM during a handoff. Crash-consistent stores can set it low.

| etcd move on the pod | default (15 s) | `stop_grace_seconds: 3` |
|---|---|---|
| `docker stop` | 16.7 s | 4.6 s |
| handoff request (stop + archive) | ~20 s | 8.1 s |
| joiner live under the inherited id | 54–62 s | 40.8 s |

The remainder here is the 145 MB WAL preallocation over the 12 MB/s VM link
(14.4 s) plus unpack and start. The relocation test sets 3 s for etcd and 5 s
for Cassandra. Trade-off: a member killed inside the grace restarts from its
own log at the new node (fine for WAL/commit-log stores; Cassandra may need
hints/repair for the last commitlog sync window), so this stays opt-in.

**Local matrix with the graces (Docker Desktop, one JVM per method as in CI):**

| case | departing member `docker stop` | test wall time |
|---|---|---|
| rqlite (default grace) | 6.0 s | 28 s |
| etcd (`stop_grace_seconds: 3`) | 3.3 s (was 15.3 s) | 26 s (was 41 s) |
| Cassandra (`stop_grace_seconds: 5`) | 5.3 s (was 15.6 s) | 124 s (formation dominates) |

Note for running the class locally: the three methods must run in separate
JVMs (`--select-method`, or `bin/run_xdn_tests.sh`) — a second
`XdnTestCluster` in one JVM cannot re-create the embedded Derby tables, the
same reason CI isolates every XdnTestCluster method.

---

## E18 — 2026-09-10 — Utah c6525-25g pod: rqlite, etcd, Cassandra relocation on real hardware

Setup: 7 bare-metal c6525-25g (32 cores, 125 GB, 25 GbE), lean install
(Java 21, Docker 29, rsync; ~4 min in parallel), same layout and config as the
VM pod (RC + driver on node6 = 10.10.1.7, ARs node0–5 = 10.10.1.1–.6,
east/west geolocations), swarm of 7, images built on every host. Same
experiment scripts as E1–E17; one member moved per run under client load
(writes via a stable AR; writes + local reads via the departing AR).

| Protocol | moved member | stop | archive | fetch (size) | member back | client failures |
|---|---|---|---|---|---|---|
| rqlite | follower, node 6 → 2 | ~1 s | — | 14 ms (1.1 MB) | all reachable **3.7 s** after the move | **0 / 966** |
| etcd (`stop_grace_seconds: 3`) | **leader**, node 3 → 4 | 3.8 s | 0.5 s | 0.57 s (145 MB) | same member id **13.3 s** after the move | 5 / 866 (election + stop window) |
| Cassandra (`stop_grace_seconds: 5`) | node 6 → 2 | 5.6 s | 0.3 s | 0.31 s (67 MB) | same IP 10.0.3.4 + host id, `UN` **18.6 s** after the move | **0 / 1245** |

- Everything that was testbed-bound on the VMs collapses here: the 145 MB
  etcd WAL crosses in 0.57 s (14.5 s on the VMs), unpack/start are sub-second,
  and the whole rqlite relocation is under 4 s end to end.
- Client transparency held for pinned clients on rqlite and Cassandra with
  zero failures; etcd's 5 timeouts came from moving the *leader* (election)
  plus requests in flight at the departing member during its 3.8 s stop.
- Cassandra's identity check is the strongest evidence for the IP-pinning
  design: the ring's `nodetool status` shows the moved node at its old
  address with its old host id, no streaming, no token movement.
- Known script nit: the Cassandra HTTP shim answers "warming up" for ~30 s
  after its member restarts, so a read at the joiner right after "back in the
  ring" can fail even though the ring is healthy.

## E19 — 2026-09-10 — Utah: demand-driven rolling migration, leader-aware, end to end

Same protocol as E12 (west-only demand from t=0, initial placement 1/3/6,
leader replica-0 on node 1, client re-resolving the closest replica every 1 s).

| t | RC decision | set | leader |
|---|---|---|---|
| +42 s | inferred coordinator 1 (fan-out 340 KB vs 113 KB); retire follower 3 | 1,3,6 → 1,5,6 | unchanged |
| +75 s | retire the leader last | 1,5,6 → 4,5,6 | → replica-1 (node 5) at +73 s |
| after | inference briefly `null` during the transition, then node 5 | | |

- Clients: **1522/1522 writes and 1522/1522 reads**, zero failures, write
  latency p50 3 ms / p95 5 ms — an order of magnitude below the VM pod, and
  no visible blip at either hop or at the election.
- The whole east→west migration of a 3-member Raft cluster took 75 s, set by
  the 30 s cooldown and the 25 s warm-up, not by the mechanism (each hop's
  handoff is ~1 s here).

**Bottom line for the paper.** On real hardware the transparent relocation
of a self-clustering replica set driven by client geo demand costs the
clients nothing observable for rqlite and Cassandra, and a single election
window for etcd when the leader itself moves; replicas are never told they
moved (same name, IP, id, data), survivors are never restarted, and quorum
is never lost.

## E20 — 2026-09-10 — `xdnd dist-init` split: runtime-only core + opt-in profiles

Side quest triggered by the Utah setup (E18): the stock `dist-init` spent most
of its time installing things an XDN host never uses at runtime (Go, Rust,
Ant, build-essential, Node/npm/`n`/wrangler — the last group only exists for
the Cloudflare Durable Objects baseline in `eval/run_lat_*.py`) and then
compiled the CLI and fuselog on every host.

**New shape** (`bin/xdnd`):

- *core* `xdnd dist-init`: apt `openjdk-21-jre-headless rsync fuse3 libfuse3-3
  libzstd1`, Docker from docker.com, docker group, `user_allow_other`, ssh trust,
  swarm bootstrap, and an incremental `rsync --delete` upload of the tree
  (excluding `papers/`, `lib/`, eval outputs, `target/`, `node_modules/`; 384 MB
  on a host). Nothing is compiled remotely; the remote steps only link
  `xdn-linux-<arch>` and the fuselog binaries into `/usr/local/bin` and verify
  they execute, and that the uploaded jar contains `ReconfigurableNode` and the
  host `java` is 21+.
- *preflight on the driver* (`preflight_artifacts`, runs before the local
  `~/.ssh/config` is rewritten): discovers each host's `uname -m`, then requires
  `jars/gigapaxos-*.jar` (zip magic), `bin/xdn-linux-<arch>` and
  `bin/{fuselog,fuselog-apply,fuserust,fuserust-apply}` to be Linux ELF files
  whose `e_machine` matches the hosts (`od` on the header, so it also works on
  a macOS driver). Any miss prints the build recipe and exits 1.
- `--with-fuse`: installs build-essential/libfuse3-dev/libzstd-dev + rustup on
  the hosts and runs `build_xdn_fuselog.sh` there (lifts the prebuilt-fuselog
  requirement; needed from a macOS driver).
- `--with-baselines`: Go 1.22, python3-pip + tcconfig, rqlite v8.36.12,
  npm + `n stable` + wrangler@4 (arch-aware download names).

**Tests on the Utah pod (driver = node6, 7 hosts incl. itself):**

| case | result |
|---|---|
| plain, fuselog binaries absent on driver | exits 1 before any host is touched, lists the 4 missing files + recipe |
| plain, `bin/fuselog` = arm64 ELF, `fuselog-apply` = zeros, `fuserust` = xdn CLI | reports `arm64`, `not-elf`, `missing` respectively |
| plain, all artifacts built on node6 | 7/7 hosts ok, swarm 7 managers, **16 s** end to end (already-initialized hosts; the apt and rsync steps are no-ops) |
| fleet restart + `xdn cluster launch` rqlite + `service move` | 3.7 s to all-3-reachable, 0 failed probes; node0 had the JDK removed first and runs the AR on the JRE alone |
| `--with-fuse --with-baselines` on the same 7 hosts (fleet running) | 7/7 ok in **120 s**: toolchain + rustup + on-host fuselog/fuserust build, Go 1.22.4, rqlite 8.36.12, tcconfig, Node 24 + wrangler@4 |

**Found along the way:** `build_xdn_fuselog.sh` ran `cargo build --release`
in `xdn-fs/rust`, whose root `Cargo.toml` is both a package and the workspace
root; cargo then builds only the root package (`get_diff`) and silently skips
`fuselog_core`/`fuselog_apply`, so `fuserust`/`fuserust-apply` were never
staged. Fixed with `--workspace`; the rust build then takes ~11 s on a
c6525-25g.

Other notes: the rqlite `PATH` entry in `/etc/environment` was built from the
driver's `$PWD` (it pointed at `~/xdn/rqlite`; rqlite is unpacked at
`~/rqlite`), now `$HOME` expanded on the host. `prepare_local_ssh_config` used to `cp` the key onto itself when
re-run from an initialized pod driver (`-ssh-key=~/.ssh/xdn_ssh_key`), which
failed the run; now skipped when both paths are the same inode. The driver-side
`~/.ssh/config` rewrite is unchanged and still clobbers a personal config, so
run dist-init from a pod driver, not a laptop.
