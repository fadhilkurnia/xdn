# hibari-cluster — Hibari (chain replication, Erlang) as an XDN cluster service

**Status: WORKING.** Built and measured at N=5 on the c6620 pod, 2026-11-08.
Result: `eval/datasets/.../bw-n5-spread/bwN5-hibari.json` (2,639 B per write,
5 of 5 frontends accept writes).

Mark any number from this run **preliminary**: the HTTP frontend is served
from inside the Hibari node (see below), which is a measurement shortcut, not
how Hibari would ship under XDN.

## How to launch

Single-image cluster service, like etcd — the release serves the uniform HTTP
KV contract itself, so there is no sidecar frontend:

```bash
docker build -f services/hibari-cluster/Dockerfile.base -t xdn-hibari-base:build services/hibari-cluster/
docker build -t xdn-hibari-cluster:test services/hibari-cluster/

xdn cluster launch hibarikv --image xdn-hibari-cluster:test \
    --port 8080 --peer-port 9100 --state /src/rel/hibari/data/ --num-replicas 5
```

`--port 8080` is `xdn_kv` (below); `--peer-port 9100` is the pinned Erlang
distribution port; `--state /src/rel/hibari/data/` is the release's
`gdss_data_dir` (`data/brick`, from `rel/vars.config`).

## Files

| file | what |
|---|---|
| `Dockerfile.base` | builds the Hibari release (`rel/hibari`) from source |
| `Dockerfile` | adds the XDN contract mapping + `xdn_kv` on top of the base |
| `entrypoint.sh` | `XDN_CLUSTER_*` -> node names, chain order, bootstrap |
| `xdn_kv.erl` | the uniform HTTP KV contract, served inside the node |

Two images on purpose: iterating on the XDN wiring must not rebuild Erlang.

## What it took to build (history — three attempts failed first)

`hibari/hibari` alone is **not buildable**. `rebar.config` lists all 17
dependencies as LOCAL paths under `lib/`, and upstream populated `lib/` with
Google's `repo` tool from `github.com/hibari/manifests`
(`hibari-default.xml`), whose remote is `git://github.com/hibari/` — a
protocol GitHub no longer serves. So `make deps` fetches nothing (there is no
`make deps` target at all) and a plain `repo sync` fails too.

| # | what was tried | outcome |
|---|---|---|
| 1 | `erlang:18` + apt install git/make | **apt-get update exit 100** — `erlang:18` is a Debian release whose apt repos are archived. No packages were needed; the base ships git and make. |
| 2 | `erlang:18`, tree's vendored `./rebar` | `get-deps` crashed: `{'EXIT',{badarg,[{rebar_deps,source_engine_avail,1,...` |
| 3 | bootstrap rebar2 2.6.4 from source under OTP 18 | **identical** crash, so the vendored escript was never the problem |

Root cause of 2 and 3: `rebar_deps:source_engine_avail/1` expects a source
tuple (`{git, Url, Rev}`) and is handed the string `"lib/gdss_brick"`.

### What actually works (attempt 4)

1. **Clone the 16 manifest projects yourself** at the paths
   `hibari-default.xml` specifies — note the manifest maps project NAMES with
   hyphens to PATHS with underscores (`gdss-brick` -> `lib/gdss_brick`). All
   of them still exist under `github.com/hibari/`.
2. **`erlang:17`**, because master's `rebar.config` says
   `{require_otp_vsn, "R16|17"}`. (For `erlang:18` you would need hibari's
   `dev` branch.)
3. **Work around two upstream bugs in `rebar.config`:**
   - `{lager, "2.0.*", "lib/lagar"}` — a typo; the manifest says `lib/lager`.
     The image provides both spellings.
   - `qc`, `edown` and `asciiedoc` are pinned to versions
     (`v2.0.1`, `0.3.*`, `0.2.*`) that their hibari forks can never satisfy,
     because those forks carry a git sha in `.app.src`:
     `WARN: lib/qc/src/qc.app.src has version "04f8ef2"; requested regex was v2.0.1`
     followed by `Dependency not available: qc-v2.0.1` and `rebar_abort`.
     **Everything compiles before this point** — the abort is purely the
     version check, and none of the three is in `rel/reltool.config`'s release
     app list. The image relaxes only those three constraints.
4. `make compile` then `make generate` (= `./rebar generate`, reltool). There
   is no `make rel`. Note `generate: clean compile`, so `make generate`
   recompiles from scratch.

Total build time once the deps are right: **about 15 seconds**. The "hours"
this is reputed to take are entirely dependency archaeology.

## XDN contract mapping (`entrypoint.sh`)

- **Node names.** Erlang long names need a dotted host, so each node is
  `hibari@<overlay IPv4>`; `replica-N` has no dot. The overlay IP comes from
  resolving `XDN_CLUSTER_SELF` through Docker's embedded DNS, because the
  container's own hostname maps to the BRIDGE address, which peers cannot
  reach.
- **Distribution port** pinned to `XDN_CLUSTER_PEER_PORT` with
  `-kernel inet_dist_listen_min/max`, so the spec's `peer_port` means
  something (epmd stays on 4369).
- **`sys.config`.** The stock file hardwires `['hibari@127.0.0.1']` in BOTH
  `kernel`'s `{distributed,[{gdss_admin,...}]}` (the Admin Server's node list)
  and `partition_detector`'s `network_monitor_monitored_nodes`; both are
  replaced with the real five. The partition detector is **disabled**: it is
  hardwired to 127.0.0.1 for both networks and, with five real nodes, would
  mis-detect partitions and take bricks down mid-measurement.
- **`HOME`.** XDN bind-mounts the host `/etc/passwd`, so the container uid's
  home does not exist inside the container and Erlang's `run_erl`/`escript`
  cannot write `~/.erlang.cookie`
  (`Failed to create cookie file '...': enoent`). `HOME` is pointed at the
  release dir. Riak hit the identical trap.
- **Bootstrap.** Ordinal 0 runs, with retries,
  `bin/hibari-admin bootstrap -bigdata -disklogging -bricksperchain 5 <5 node names>`
  (flags read from `rel/files/nodetool-admin`, not guessed). Chain order is
  ordinal order, so `replica-0` is the head.
- **Supervision is in-container**: the node is restarted in place and the
  container never exits. A container restart would recreate the netns and
  churn the overlay IP that peers carry *inside their Erlang node names*.

### The bootstrap does not make one chain — it makes five

`-bricksperchain 5` with five bricks yields **five chains of length five**,
each a rotation of the node list:

```
tab1_ch1: ord0 -> ord1 -> ord2 -> ord3 -> ord4
tab1_ch2: ord1 -> ord2 -> ord3 -> ord4 -> ord0
...        (every node is the head of exactly one chain)
```

This is Hibari's normal chain-rotation layout, and it is why **every frontend
accepts writes**: `brick_simple` is a client library that routes each key to
the brick that owns it. The measurement drives a single key, so one write
still traverses exactly one chain of five — the drawn shape is a chain path —
but the per-write bytes include the standing cost of all five chains'
monitors.

## `xdn_kv.erl`: the HTTP KV contract, served inside the node

Hibari speaks UBF/EBF/Thrift, not HTTP, so a Go shim would mean writing a UBF
client. Instead `xdn_kv` runs a small `gen_tcp` HTTP loop inside the release
and calls `brick_simple` directly — the same choice `services/antidote-http`
made. It only ever talks to the co-located node.

- `GET /` -> `200 ok hibari`, `PUT /kv/{k}` -> `brick_simple:set(tab1,...)`,
  `GET /kv/{k}` -> `brick_simple:get(tab1,...)`, 404 on `key_not_exist`.
  Return shapes are `{ok,TS}` and `{ok,TS,Value}`.
- It is **started by RPC from the entrypoint**, not from `vm.args -eval`: at
  `-eval` time the module is not loaded, and the resulting `undef` aborts the
  boot (`init terminating in do_boot`) and leaves the node crash-looping.
  `nodetool rpcterms` consults its argument into the ARGUMENT LIST, so each
  argument must be a bare term (`"8080."`, not `"[8080]."`).
- `/kv/*` answers **503 until the table is reachable**, because XDN's AR gates
  service registration on the entry port answering within 60 s while brick
  bootstrap takes longer.
- It answers **`Connection: keep-alive`**, and that is not cosmetic: XDN's
  HTTP frontend holds a persistent connection to the entry port, and the
  bandwidth profiler samples per-connection kernel counters on a cadence.
  With `Connection: close` every request became a short-lived socket that
  opened and closed between two samples, and the client edges came out
  ~1 KB instead of ~45 KB per frontend. The first run is kept as
  `bwN5-hibari-closeconn.json` for exactly that comparison. This is the same
  undercount the campaign's earlier "forwarder keep-alive fix" addressed.

## Measured shape (preliminary)

Chain path **plus an admin-server star**: adjacent ordinals exchange ~190 KB
over the write phase while non-adjacent pairs sit at 48 B, and `replica-0`
additionally carries 337-527 KB to every peer because it runs the Admin
Server's chain monitors. Client bytes are even across all five frontends.
Hibari has the heaviest standing idle mesh of all 13 systems (~41.8 KB/s),
which is Erlang distribution plus five chains' monitors.
