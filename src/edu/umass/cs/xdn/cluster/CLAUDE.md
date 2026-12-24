# Cluster-mode services (`xdn cluster launch`)

Guidance for `edu.umass.cs.xdn.cluster` and the cluster-mode deployment path.
Moved out of the repo-root CLAUDE.md so it loads only when working here.

A second deployment shape alongside the regular blackbox-replicated services:
the container handles its own coordination/consensus, and XDN only provides
placement, stable identity, peer-discovery networking, and request routing.
Analogous to a Kubernetes StatefulSet. Selected via `"mode":"cluster"` in the
`xdn:init:<JSON>` initial state (`DeploymentMode.CLUSTER`).

**Coordinator.** `StatefulClusterReplicaCoordinator` (in
`edu.umass.cs.xdn.cluster`) is a **pass-through** coordinator —
`coordinateRequest` just calls `app.execute` on the local replica's container.
No Paxos, no broadcast. Selected as the very first branch in
`XdnReplicaCoordinator.inferCoordinatorByProperties` (before any
determinism/consistency checks, since both are meaningless for cluster mode).

**Identity.** Replicas get deterministic ordinals 0..N-1 by sorting the
`Set<NodeIDType> nodes` lexicographically. The coordinator pushes a
`ClusterTopology` (ordinal, size, phase) to `XdnGigapaxosApp` via the
`ClusterTopologyAware` interface before `restore()`. Each container joins a
swarm-wide overlay (`xdn-cluster-<svc>`) under the alias
`replica-<ordinal>`, so peers find each other clusterwide by name through
Docker's embedded DNS (the container's `--hostname` is its container name —
see "Dual-homed networking" for why the alias must stay out of
`/etc/hosts`).

**Dual-homed networking.** Cluster containers are **created on the default
bridge** (entry port `--publish`ed there), the overlay is attached via
`docker network connect --alias replica-<ordinal>` **before** `docker start`
(create → connect → start, so both networks exist from the process's first
instruction). Rationale: Docker Desktop (macOS) cannot route published ports
of a container attached only to an overlay — and it programs (and, on the
heal path, re-programs) the forward against the *create-time* network, so
bridge must come first — while the overlay carries cross-host peer traffic
via embedded DNS. The container's `--hostname` is deliberately the
**container name, not the replica alias**: Docker maps the hostname in
`/etc/hosts` to the create-time network's IP, and a `replica-N` hosts entry
would shadow the overlay alias for the container's *own* lookups. Services
that bind the address their own name resolves to (MySQL Group Replication's
XCom `group_replication_local_address`) must see the overlay IP that peers
dial; with the hostname decoupled, `replica-N` resolves through embedded DNS
to the overlay IP from everywhere. On Linux both paths worked
pre-dual-homing; dual-homing makes macOS local dev work too.

After start, the AR gates on the entry port actually answering (any bytes or
an orderly close) before registering the service — a TCP accept is not
enough, because Docker Desktop's port forwarder accepts on a published port
even when nothing is bound inside, and a request forwarded into such a
half-open port hangs the serial batch pipeline. **On macOS only**, if the
port stays dead for 30s the AR restarts the container (then sidecars) once
to re-program the forward — a known Docker Desktop flake where a freshly
published port never gets wired. On Linux the AR waits the same total 60s
budget in one stretch and never restarts: a dead port there just means a
slow boot, and restarting a self-clustering member mid-formation is
destructive (a restarted MySQL GR joiner never re-joins — the cause of the
"GR never reached 3 ONLINE (last seen: 1)" CI failures on slow runners —
and a memory-mode corfu member loses its bootstrapped layout). Two further Docker Desktop
gotchas encoded in `startClusterContainer`: the bind-mount source dir is
pre-created with Java NIO before `docker create` (the daemon caches a failed
bind-source lookup, so a later mkdir cannot heal it — only a fresh path
lookup or daemon restart can), and `docker create` validates bind sources
eagerly while Linux dockerd would auto-create them as root (breaking
`--user`).

**Env contract** injected into every container of the pod (the cluster
member AND all sidecars — entry frontends need the topology too, e.g. to
route writes to the chain head or name the local Erlang node):
`XDN_CLUSTER_ORDINAL`, `XDN_CLUSTER_SIZE`, `XDN_CLUSTER_SELF`,
`XDN_CLUSTER_PEERS`, `XDN_CLUSTER_PEER_PORT`, `XDN_CLUSTER_PHASE`
(`bootstrap` at epoch 0; `join` reserved for the not-yet-wired
reconfiguration path). A sidecar's declared env loses to the contract on
key collision.

**Single-image vs. multi-component.** A cluster service can be one image
(e.g. etcd alone) or multiple components in a pod-style group (e.g.
bookcatalog frontend + a local rqlite sidecar per replica). For multi-
component, the **stateful** component is the cluster member (attached to the
overlay); the other components are **sidecars** started with `--network=
container:<cluster-member-name>` so they share its network namespace and
reach the cluster member at `127.0.0.1:<peer-port>`. The entry component's
port gets published to the host on the cluster member's `docker run` so
XDN's HTTP frontend can route to whichever sidecar is the entry.

**Docker Swarm overlay is required.** `bin/xdnd dist-init` now bootstraps a
swarm across all configured XDN hosts (all nodes join as managers).
`SwarmOverlayManager.ensureOverlay()` creates `xdn-cluster-<svc>` on-demand
(`-d overlay --attachable`); the call is idempotent and races between ARs
are treated as success.

**Statediff is bypassed** for cluster services — they handle their own
replication, so XDN-side state-tar capture is a no-op and FUSE/rsync are
skipped.

**Bandwidth profiling** (`XdnBandwidthProfiler`, on by default via
`XDN_CLUSTER_BW_TRACER_ENABLED`): each cluster member gets a tiny probe
sidecar (`services/bw-probe/`, image `fadhilkurnia/xdn-bw-probe`) in its
network namespace; the AR polls kernel TCP byte counters through it
(`docker exec <probe> ss -tinH`) and folds per-connection deltas into
directed per-peer edges, classified by peer address alone: overlay-alias IPs
(resolved via embedded DNS `getent hosts replica-N`) are coordination
traffic, loopback is intra-pod and skipped, everything else aggregates as
`client`. Snapshots ride the replica-info endpoint as a `bandwidth` JSON
section. All failures degrade gracefully (missing probe image just logs a
warning and disables profiling). Tests: `XdnBwProbeParserTest` (unit),
`XdnClusterBandwidthTest` (integration).

**Reference images** under `services/`:
- `services/etcd-cluster/` — single-image cluster (etcd), entrypoint maps
  `XDN_CLUSTER_*` → etcd's `--initial-cluster`, `--initial-cluster-state`, etc.
- `services/rqlite-cluster/` — single-image cluster (rqlite), same pattern.
- `services/mysql-cluster/` — self-clustering MySQL via Group Replication;
  the entrypoint maps `XDN_CLUSTER_*` onto GR (server_id, group seeds, bootstrap
  on ordinal 0). Unlike etcd/rqlite, MySQL has no one-flag clustering, so the
  entrypoint clears init GTIDs and wires the recovery channel itself.
- `services/bookcatalog-rqlite-cluster.yaml` — multi-component spec:
  `bookcatalog` (entry, talks to `127.0.0.1:4001`) + `rqlite` (stateful,
  cluster member on the overlay).
- `services/wordpress-mysql-cluster.yaml` — multi-component spec exercising the
  sidecar-netns path: `wordpress` (entry) + `mysql` (stateful GR member). Covered
  by `XdnWordPressClusterTest`.
- `services/redis-chain/` — Redis sub-replica chaining: ordinal N>0 is a
  `--replicaof` of ordinal N-1, giving a relay PATH topology (byte-identical
  store-and-forward, no head↔tail edge) as the chain coordination pattern.
- `services/cassandra-cluster/` — leaderless Dynamo-style quorum; the
  entrypoint resolves the overlay IP from the replica-N alias for the
  listen/broadcast address, with replica-0 as the gossip seed.
- `services/antidote-cluster/` — CRDT store (causal+): each replica is an
  independent antidote DC; writes commit locally and replicate asynchronously
  over ZeroMQ pub/sub (no ack traffic at all). DC linking is a post-start
  step driven through `xdnlink.escript` over raw distributed Erlang — the
  release's nodetool reads the unsubstituted `vm.args` (the boot script
  honors the `NODE_NAME` env but never rewrites the file) and so cannot find
  the node. Image gotchas encoded in the Dockerfile: the release tree is
  made world-writable (XDN starts cluster containers under a non-root
  `--user`, and the relx script writes vm.args/sys.config at boot), and the
  release runs `-sname` mode, forcing dotless `antidote@replica-N` names.
- `services/mongo-cluster/` — MongoDB replica set (secondaries PULL the
  oplog; acks return as `replSetUpdatePosition`); ordinal 0 initiates `rs0`
  with replica-N member addresses. The primary can migrate after formation —
  load drivers must find the current primary first.
- `services/corfu-cluster/` — CorfuDB in memory mode: chain replication, but
  CLIENT-driven (the client library writes each log unit in chain order), so
  replica↔replica traffic is management-plane only while data fans out from
  the client. Bootstrap = `corfu_bootstrap_cluster` with
  `layout.json.template`; `corfu_load.clj` is the measurement load driver
  (run through `ShellMain run-script` from a non-member overlay container).

**Uniform HTTP KV shims** (`services/*-http/` + `services/*-http-cluster.yaml`
pod specs): every non-HTTP reference service gets a thin entry frontend with
the same surface — `GET /` health, `PUT /kv/{k}` write, `GET /kv/{k}` read —
so ALL measurement traffic enters through XDN's HTTP proxy. Rationale:
coordination inference needs request boundaries; a raw binary-protocol pipe
has none, so coordinated vs uncoordinated demand cannot be attributed
per-request. The shims are deliberately DUMB — pure protocol translation to
the CO-LOCATED member at 127.0.0.1, zero topology awareness — because any
shim-side routing/discovery would put coordination behavior in XDN-side
code and contaminate the blackbox signal. Consequences per backend:
`cassandra-http` (Go) and `antidote-http` (escript gen_tcp HTTP loop — the
antidote release ships no inets — rpc to the local DC over raw dist) are
naturally local-serving; `mysql-http` (Go) requires the member in GR
MULTI-PRIMARY mode (`XDN_MYSQL_MULTI_PRIMARY=1` in the pod spec — a
service-side config, secondaries in single-primary mode reject writes and
mysqld never forwards); `redis-http` (Go) surfaces `-READONLY` on non-head
replicas (redis sub-replicas never forward writes — writes only succeed at
replica-0's frontend); `mongo-http` (Go, directConnection) surfaces
NotWritablePrimary on secondaries (mongod pushes routing to clients by
design — writes only succeed at the current primary's frontend);
`corfu-http` (Java, compiled against the corfu image's shaded jars) is the
irreducible case — corfu's replication logic lives IN the client library,
so the shim embeds the corfu client seeded with the local member and its
fan-out IS the protocol's shape. Cluster formation belongs to the members,
not the shims: antidote self-links its DCs (ordinal 0,
`xdnselflink.escript`) and corfu self-bootstraps its chain layout (ordinal
0, member entrypoint) — both retry in the background until formation.
Measurement clients probe which frontend accepts writes (the same
discovery native clients perform). Launch e.g.
`xdn cluster launch mysqlkv -f services/mysql-gr-http-cluster.yaml`.

**Relocation (reconfiguration) of cluster services** is implemented as
*identity-preserving handoff* (see `docs/cluster-relocation-exploration.md`
for the experiments behind it). On `xdn service move` or a demand-driven RC
decision, every node derives the same new ordinal map with
`ClusterOrdinals.assign(prevMap, newNodes)`: survivors keep their ordinal, and
each joiner inherits the ordinal (alias `replica-N`, and hence the member's
protocol identity) *and the data dir* of one departing node. The previous
map rides in `ServiceProperty.ordinalMap` inside the
`xdn:final:<epoch>::<property>::cluster` payload (`getFinalState` emits no
blackbox state for cluster services). In `XdnGigapaxosApp.reviveClusterService`
a **survivor adopts its running container** into the new epoch (bookkeeping
only; the old-epoch instance entry is dropped so DROP_EPOCH removes nothing),
while a **joiner** sends an HTTP control request
(`X-XDN-Cluster-Handoff: <joinerId>` to the departing AR's frontend) that
stops that member (verified via `docker inspect`), releases its overlay alias,
archives its data dir and answers with a `LargeCheckpointer` handle; the
joiner fetches and unpacks it, then starts the member under the inherited
alias. The blackbox only ever sees a member restart (same name, same overlay IP via
`--ip` pinning, same data), never a membership change; `stop_grace_seconds` in
the spec bounds how long a member may take to exit on SIGTERM during the
handoff (default 15; etcd/Cassandra are crash-consistent and use 3–5 in the
tests); shrink is rejected (membership removal would need a
protocol-level change), growth starts fresh members in `XDN_CLUSTER_PHASE=join`.

Client transparency: `XdnReplicaCoordinator.handleClusterRelocationTraffic`
proxies client HTTP traffic that reaches a frontend whose member was handed
off, is not yet serving (joiner grace `XDN_CLUSTER_JOINER_GRACE_MS`), or was
never hosted there, to a live replica's frontend (survivors first; targets from
the RC placement API; `X-XDN-Proxied-By` prevents loops). Demand-driven
placement (`XdnGeoDemandProfiler`) is *rolling*: at most
`XDN_PLACEMENT_MAX_CHANGES_PER_EPOCH` (1) members per epoch with a
`XDN_PLACEMENT_COOLDOWN_MS` (30 s) cooldown and a `XDN_PLACEMENT_WARMUP_MS`
(25 s) warm-up, so a quorum system never loses its majority during a
multi-member migration; with `XDN_PLACEMENT_COORDINATOR_LAST` (default on) the
RC infers the cluster's leader from the bandwidth profiler's traffic fan-out
and retires it last (one election per migration). **Gather-then-spread**
(`XDN_PLACEMENT_GATHER_THEN_SPREAD`, default on, coordination-aware placement
only) replaces that order for services with an inferred anchor when the target
anchor site has at least N-1 nodes (ARs with the same geolocation are one
site): followers move to the anchor site, the leader is retired last so the
election can only pick a member there, then the non-leaders spread to the
target sites and the leader never moves (up to 2N-1 moves; rqlite on the
c220g5 pod: write p50 40 ms vs 137 ms with the rolling move). With too few
nodes at the anchor site it falls back to the rolling move. Known limits: the RC marks an
epoch READY on the survivors' majority and does not re-send START_EPOCH to a
straggling joiner (mitigated by a joiner-side retry loop, 10 s × 60), and a
survivor without a running member refuses to start from empty state (unsafe
for Raft) rather than self-heal. The earlier adapter scaffolding history
(commits `37b23c4f` → `79c90ace`) is superseded by this design.

**Launch-time image check.** The CREATE validator
(`XdnServiceInitialStateValidator`) runs on the **Reconfigurator host** and
checks `docker image inspect` there first — a locally built image (e.g.
`xdn-etcd-cluster:test`) must exist on the RC host too, not just the ARs, or
the launch 409s with "Unknown container image".

**Helper script.** `bin/xdn-cluster-up.sh` brings up XDN across the
configured CloudLab hosts (1 RC + 3 ARs by default) and optionally launches
a demo cluster service:
```bash
bin/xdn-cluster-up.sh                  # just start XDN
bin/xdn-cluster-up.sh --launch-etcd
bin/xdn-cluster-up.sh --launch-bookcat
```

