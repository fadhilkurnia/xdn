---
title: Performance
hide:
  - navigation
  - toc
---

# Performance

Every night that XDN's code changed, we measure the newest commit against the
last measured one on the same machine. The change between the two is the number
to trust. Absolute values also move with the machine GitHub assigns that night.

<link rel="stylesheet" href="../stylesheets/perf.css">
<div id="xdn-perf"><p>Loading measurements…</p></div>
<noscript>This page needs JavaScript. The raw data is in
<a href="https://github.com/fadhilkurnia/xdn/tree/perf-results">the perf-results branch</a>.</noscript>
<script src="../javascripts/perf.js" defer></script>

??? note "How this is measured"

    The [nightly-perf workflow](https://github.com/fadhilkurnia/xdn/actions/workflows/nightly-perf.yml)
    runs a loopback cluster of three replicas on a GitHub-hosted runner, and
    alternates between the baseline and HEAD in the same job.

    - **Low-load latency** is a sequential closed loop with one outstanding
      request. p50 and p99 are medians over three rounds.
    - **Max throughput** is the highest rate an open-loop ladder sustained, taken
      as the best of up to two rounds. With only one successful round it can be
      far too low, so those points are hollow.
    - **Paxos** runs `bookcatalog`, and **primary-backup** runs `bookcatalog-nd`
      with the fuselog state-diff recorder on `/dev/shm`. SQLite is in WAL mode,
      and the primary-backup throughput settings are pinned.
    - **Latency by stage** comes from a separate instrumented run, which adds
      some overhead of its own. For Paxos, coordination is the time until the
      response is ready minus the time spent executing.
    - **CPU score** counts Python loop iterations in half a second. It moves with
      the CPU and also with the Python version.
    - A regression is p50 above +15%, p99 above +25%, or throughput below −15%.
