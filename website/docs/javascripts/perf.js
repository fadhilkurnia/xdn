// Interactive performance page, mounted on #xdn-perf in docs/performance.md.
//
// Reads perf.json from the perf-results branch at view time, so nightly results
// appear without a site rebuild. Records written before runner details existed
// lack `runner`, `calibration_rounds`, `round_details` and `run_url`; every use
// of those is optional. The selection lives in the query string, so any view can
// be shared as a link.
(() => {
  "use strict";

  const REPO = "https://github.com/fadhilkurnia/xdn";
  const DATA_URL = "https://raw.githubusercontent.com/fadhilkurnia/xdn/perf-results/perf.json";
  const DAY = 24 * 3600 * 1000;

  const PROTOCOLS = { paxos: { label: "Paxos", service: "perfcatalog" },
                      pb: { label: "Primary-backup", service: "perfcatalognd" } };

  // `limit` mirrors the regression thresholds in eval/nightly_perf_check.py.
  const METRICS = {
    p50: { label: "p50", title: "Low-load p50 latency", unit: "ms", key: "p50_ms", delta: "p50_pct",
           rounds: "p50", limit: 15, lowerIsBetter: true },
    p99: { label: "p99", title: "Low-load p99 latency", unit: "ms", key: "p99_ms", delta: "p99_pct",
           rounds: "p50", limit: 25, lowerIsBetter: true },
    tput: { label: "Throughput", title: "Max throughput", unit: "rps", key: "max_tput_rps", delta: "tput_pct",
            rounds: "tput", limit: -15, lowerIsBetter: false },
  };
  const VIEWS = { delta: "vs baseline", absolute: "Absolute" };
  const RANGES = { all: "All", "90": "90 days", "30": "30 days" };
  const COLORS = { score: "CPU score", cpu: "CPU model", os: "Ubuntu version" };
  const CATEGORICAL = ["#257de0", "#f47230", "#00b894"]; // more groups fold into "Other"
  const UNKNOWN = "#8a8f98";

  // [label, accessor(record)] -- shown for the selected night and its comparison
  const RUNNER_ROWS = [
    ["CPU model", r => r.runner?.cpu_model],
    ["vCPUs", r => r.runner?.vcpus],
    ["Memory", r => withUnit(r.runner?.memory_gb, "GB")],
    ["L3 cache", r => r.runner?.cache?.L3],
    ["Disk", r => withUnit(r.runner?.disk_gb, "GB")],
    ["Virtualization", r => r.runner?.virtualization],
    ["OS", r => r.runner?.os],
    ["Kernel", r => r.runner?.kernel],
    ["Runner image", r => r.runner?.image_version],
    ["Docker", r => r.runner?.docker],
  ];
  const CALIBRATION_ROWS = [
    ["CPU score", "cpu_loops_per_500ms", v => `${(v / 1e6).toFixed(2)}M loops`],
    ["fsync", "fsync_avg_ms", v => `${v} ms`],
    ["sysbench CPU, 1 thread", "sysbench_cpu_1t_eps", v => `${count(v)} events/s`],
    ["sysbench CPU, all threads", "sysbench_cpu_all_eps", v => `${count(v)} events/s`],
    ["sysbench memory", "sysbench_mem_mib_s", v => `${count(v)} MiB/s`],
    ["fio write", "fio_write_iops", v => `${count(v)} IOPS`],
    ["fio fsync", "fio_fsync_ms", v => `${v} ms`],
    ["CPU steal", "cpu_steal_pct", v => `${v}%`],
  ];

  // ── small helpers ─────────────────────────────────────────────────────────

  const count = v => Math.round(v).toLocaleString("en-US");
  const withUnit = (v, unit) => (v == null ? null : `${v} ${unit}`);
  const short = sha => (sha || "").slice(0, 8);
  const clamp = (v, lo, hi) => Math.max(lo, Math.min(hi, v));

  // Builds DOM without innerHTML: record contents only ever become text.
  function build(node, attrs, children) {
    for (const [key, value] of Object.entries(attrs || {})) {
      if (value == null || value === false) continue;
      if (key.startsWith("on")) node.addEventListener(key.slice(2), value);
      else node.setAttribute(key, value === true ? "" : value);
    }
    node.append(...children.flat(Infinity).filter(c => c != null && c !== false));
    return node;
  }
  const h = (tag, attrs, ...children) => build(document.createElement(tag), attrs, children);
  const s = (tag, attrs, ...children) =>
    build(document.createElementNS("http://www.w3.org/2000/svg", tag), attrs, children);

  const formatDate = (time, options) =>
    new Date(time).toLocaleDateString("en-US", { timeZone: "UTC", ...options });
  const formatValue = (metric, v) =>
    v == null ? "not measured" : metric.unit === "rps" ? `${count(v)} rps` : `${v.toFixed(2)} ms`;
  const formatDelta = v => (v == null ? "–" : `${v > 0 ? "+" : v < 0 ? "−" : ""}${Math.abs(v)}%`);

  // ── data ──────────────────────────────────────────────────────────────────

  function prepare(records) {
    const nights = records.map(record => ({
      record, time: Date.parse(record.timestamp), id: record.timestamp.slice(0, 16),
    })).sort((a, b) => a.time - b.time);
    const perDay = {};
    for (const night of nights) (perDay[night.record.date] ||= []).push(night);
    for (const night of nights) {
      const sameDay = perDay[night.record.date];
      night.label = formatDate(night.time, { month: "short", day: "numeric", year: "numeric" })
        + (sameDay.length > 1 ? ` (run ${sameDay.indexOf(night) + 1})` : "");
    }
    return nights;
  }

  const side = (night, which, protocol) => night.record[which]?.[PROTOCOLS[protocol].service] || {};
  const deltaOf = (night, protocol, metric) =>
    night.record.delta_pct?.[PROTOCOLS[protocol].service]?.[metric.delta] ?? null;
  const headOf = (night, protocol, metric) => side(night, "head", protocol)[metric.key] ?? null;

  function regressed(metric, delta) {
    return delta != null && (metric.lowerIsBetter ? delta > metric.limit : delta < metric.limit);
  }
  const regressedMetrics = (night, protocol) =>
    Object.values(METRICS).filter(m => regressed(m, deltaOf(night, protocol, m)));
  // One throughput round cannot tell a slow build from an unlucky ladder. The
  // baseline is just as exposed, so for a change either side counts.
  function singleRound(night, protocol, metric, sides = ["head", "base"]) {
    return sides.some(which => side(night, which, protocol).rounds?.[metric.rounds] === 1);
  }
  const failed = (night, protocol) => headOf(night, protocol, METRICS.p50) == null;
  const cpuScore = night => night.record.calibration?.cpu_loops_per_500ms ?? null;

  function deltaText(metric, delta) {
    const better = delta != null && delta !== 0 && (delta < 0) === metric.lowerIsBetter;
    return regressed(metric, delta)
      ? h("span", { class: "bad" }, `${delta > 0 ? "▲" : "▼"} ${formatDelta(delta)} regression`)
      : h("span", { class: better ? "good" : null }, formatDelta(delta));
  }

  // ── state ─────────────────────────────────────────────────────────────────

  const DEFAULTS = { protocol: "paxos", metric: "p50", view: "delta", range: "all", color: "score", night: "", compare: "" };
  const CHOICES = { protocol: PROTOCOLS, metric: METRICS, view: VIEWS, range: RANGES, color: COLORS };
  let nights = [];
  let state = { ...DEFAULTS };
  let sort = { key: "date", down: true };
  let root;

  function readState() {
    const params = new URLSearchParams(location.search);
    state = { ...DEFAULTS };
    for (const key of Object.keys(DEFAULTS)) {
      const value = params.get(key);
      const known = CHOICES[key] ? Object.hasOwn(CHOICES[key], value) : nights.some(n => n.id === value);
      if (value != null && known) state[key] = value;
    }
  }
  function update(change) {
    state = { ...state, ...change };
    if (state.compare === selected().id) state.compare = "";
    const params = new URLSearchParams();
    for (const [key, value] of Object.entries(state)) if (value !== DEFAULTS[key]) params.set(key, value);
    const query = params.toString().replaceAll("%3A", ":");
    history.replaceState(null, "", location.pathname + (query ? `?${query}` : "") + location.hash);
    render();
  }
  const selected = () => nights.find(n => n.id === state.night) || nights.at(-1);
  const compared = () => nights.find(n => n.id === state.compare) || null;
  const visible = () =>
    state.range === "all" ? nights : nights.filter(n => n.time >= Date.now() - state.range * DAY);

  // ── latest result ─────────────────────────────────────────────────────────

  function renderCards() {
    const latest = nights.at(-1);
    return h("div", { class: "cards" }, Object.entries(PROTOCOLS).map(([protocol, { label }]) => {
      const bad = regressedMetrics(latest, protocol);
      const lastGood = nights.findLast(n => !failed(n, protocol));
      const status = failed(latest, protocol)
        ? h("span", { class: "bad" }, "✕ Not measured")
        : bad.length
          ? h("span", { class: "bad" }, `Regression in ${bad.map(m => m.label).join(" and ")}`)
          : h("span", { class: "good" }, latest.record.base ? "✓ No regression" : "First measurement");
      return h("div", { class: "card" },
        h("div", { class: "card-title" }, `${label}: `, status),
        h("div", { class: "muted" }, latest.label,
          failed(latest, protocol) && (lastGood ? `. Last measured ${lastGood.label}.` : ". Never measured."),
          failed(latest, protocol) && " The service failed to run, so there is no result to compare."),
        !failed(latest, protocol) && h("div", { class: "stats" }, Object.values(METRICS).map(metric =>
          h("div", { class: "stat" }, h("span", { class: "muted" }, metric.label),
            h("b", null, formatValue(metric, headOf(latest, protocol, metric))),
            deltaText(metric, deltaOf(latest, protocol, metric)),
            singleRound(latest, protocol, metric) && h("span", { class: "muted" }, " (single round)")))));
    }));
  }

  // ── controls ──────────────────────────────────────────────────────────────

  function segmented(label, key, options) {
    return h("div", { role: "group", "aria-label": label },
      h("span", { class: "control-label" }, label),
      h("div", { class: "segments" }, Object.entries(options).map(([value, option]) =>
        h("button", { type: "button", "data-focus": `${key}-${value}`, "aria-pressed": String(state[key] === value),
                      onclick: () => update({ [key]: value }) }, option.label || option))));
  }

  const renderControls = () => h("div", { class: "controls" },
    segmented("Date range", "range", RANGES),
    segmented("Protocol", "protocol", PROTOCOLS),
    segmented("Metric", "metric", METRICS),
    segmented("Show", "view", VIEWS),
    state.view === "absolute" && segmented("Color by", "color", COLORS));

  // ── trend chart ───────────────────────────────────────────────────────────

  function niceTicks(lo, hi, target = 5) {
    const raw = (hi - lo) / target;
    const power = 10 ** Math.floor(Math.log10(raw));
    const step = [1, 2, 5, 10].map(m => m * power).find(v => v >= raw);
    const ticks = [];
    for (let v = Math.ceil(lo / step) * step; v <= hi + step * 1e-6; v += step) ticks.push(+v.toPrecision(12));
    return ticks;
  }
  function logTicks(lo, hi) {
    const ticks = [];
    for (let p = Math.floor(Math.log10(lo)); p <= Math.ceil(Math.log10(hi)); p++)
      for (const m of [1, 2, 5]) if (m * 10 ** p >= lo && m * 10 ** p <= hi) ticks.push(+(m * 10 ** p).toPrecision(3));
    return ticks.length > 8 ? ticks.filter(t => /^0*\.?0*1/.test(String(t))) : ticks;
  }
  function timeTicks(lo, hi, room) {
    const ticks = [];
    const spanDays = (hi - lo) / DAY;
    if (spanDays > 60) {
      const cursor = new Date(lo);
      cursor.setUTCDate(1); cursor.setUTCHours(0, 0, 0, 0);
      for (; cursor.getTime() <= hi; cursor.setUTCMonth(cursor.getUTCMonth() + 1))
        if (cursor.getTime() >= lo) ticks.push(cursor.getTime());
    } else {
      const step = Math.max(1, Math.ceil(spanDays / 6)) * DAY;
      for (let t = Math.ceil(lo / DAY) * DAY; t <= hi; t += step) ticks.push(t);
    }
    const keep = Math.ceil(ticks.length / Math.max(1, Math.floor(room / 64)));
    return ticks.filter((_, i) => i % keep === 0);
  }

  // Maps each night to a mark color, plus the legend entries explaining it.
  function coloring(shown) {
    if (state.view === "delta") return { color: () => "var(--head)", legend: [] };
    if (state.color === "score") {
      const scores = shown.map(cpuScore).filter(v => v != null);
      const lo = Math.min(...scores), hi = Math.max(...scores);
      const ramp = [[157, 200, 247], [37, 125, 224], [14, 61, 126]];
      const color = night => {
        const v = cpuScore(night);
        if (v == null) return UNKNOWN;
        const at = (hi > lo ? (v - lo) / (hi - lo) : 1) * 2, i = Math.min(1, Math.floor(at));
        return `rgb(${ramp[i].map((c, k) => Math.round(c + (ramp[i + 1][k] - c) * (at - i))).join(",")})`;
      };
      const text = v => `${(v / 1e6).toFixed(1)}M`;
      return { color, legend: scores.length
        ? [h("span", null, "CPU score: slower ", text(lo), h("i", { class: "ramp" }), text(hi), " faster")] : [] };
    }
    const groupOf = night => (state.color === "cpu" ? night.record.runner?.cpu_model : night.record.runner?.os) || null;
    // Ranked over all nights, so a date filter never repaints a group.
    const tally = new Map();
    for (const night of nights) if (groupOf(night)) tally.set(groupOf(night), (tally.get(groupOf(night)) || 0) + 1);
    const named = [...tally.keys()].sort((a, b) => tally.get(b) - tally.get(a)).slice(0, CATEGORICAL.length);
    const color = night => CATEGORICAL[named.indexOf(groupOf(night))] || UNKNOWN;
    const used = shown.map(groupOf);
    const key = (fill, text) => h("span", null, s("svg", { viewBox: "0 0 14 14" }, s("circle", { cx: 7, cy: 7, r: 5, fill })), text);
    return { color, legend: [
      ...named.filter(g => used.includes(g)).map(g => key(CATEGORICAL[named.indexOf(g)], g)),
      used.some(g => g && !named.includes(g)) && key(UNKNOWN, "Other"),
      used.includes(null) && key(UNKNOWN, "Not recorded"),
    ] };
  }

  function renderChart(width) {
    const metric = METRICS[state.metric], isDelta = state.view === "delta";
    const valueOf = night => (isDelta ? deltaOf : headOf)(night, state.protocol, metric);
    // The first record has no baseline, so it cannot appear in the delta view.
    const shown = visible().filter(n => !isDelta || n.record.base);
    const title = `${metric.title}, ${PROTOCOLS[state.protocol].label}${isDelta ? ": change from baseline on the same machine" : `, HEAD (${metric.unit})`}`;
    const heading = h("h2", null, title);
    if (!shown.length) return [heading, h("p", { class: "muted" }, "No measurements in this date range. Choose a longer one.")];

    const points = shown.map(night => ({ night, value: valueOf(night) }));
    const values = points.map(p => p.value).filter(v => v != null);
    const isLog = !isDelta && values.length > 0 && Math.max(...values) / Math.min(...values) > 20;
    const height = 330, pad = { l: 58, r: 16, t: 18, b: 58 };
    const plotBottom = height - pad.b;

    let lo, hi;
    if (isDelta) {
      lo = Math.min(0, metric.limit, ...values); hi = Math.max(0, metric.limit, ...values);
      const slack = (hi - lo) * 0.12; lo -= slack; hi += slack;
    } else if (isLog) { lo = Math.min(...values) / 1.4; hi = Math.max(...values) * 1.4; }
    else { lo = 0; hi = values.length ? Math.max(...values) * 1.12 : 1; }
    const scale = v => (isLog ? Math.log(v / lo) / Math.log(hi / lo) : (v - lo) / (hi - lo));
    const y = v => plotBottom - scale(v) * (plotBottom - pad.t);

    let t0 = shown[0].time, t1 = shown.at(-1).time;
    if (t1 - t0 < 2 * DAY) { t0 -= DAY; t1 += DAY; }
    const inset = 14;
    const x = t => pad.l + inset + (t - t0) / (t1 - t0) * (width - pad.l - pad.r - 2 * inset);

    const { color, legend } = coloring(shown);
    const svg = s("svg", { viewBox: `0 0 ${width} ${height}`, height, "aria-hidden": "true" });
    for (const tick of isLog ? logTicks(lo, hi) : niceTicks(lo, hi)) {
      svg.append(s("line", { class: isDelta && tick === 0 ? "axis" : "grid", x1: pad.l, x2: width - pad.r, y1: y(tick), y2: y(tick) }),
        s("text", { x: pad.l - 8, y: y(tick) + 4, "text-anchor": "end" }, isDelta ? formatDelta(tick) : tick.toLocaleString("en-US")));
    }
    for (const tick of timeTicks(t0, t1, width - pad.l - pad.r))
      svg.append(s("text", { x: x(tick), y: height - 8, "text-anchor": "middle" },
        formatDate(tick, t1 - t0 > 60 * DAY ? { month: "short", year: "2-digit" } : { month: "short", day: "numeric" })
          .replace(/ (\d\d)$/, t1 - t0 > 60 * DAY ? " ’$1" : " $1")));
    if (isDelta) svg.append(
      s("line", { class: "limit", x1: pad.l, x2: width - pad.r, y1: y(metric.limit), y2: y(metric.limit) }),
      s("text", { x: width - pad.r, y: y(metric.limit) + (metric.limit > 0 ? -6 : 16), "text-anchor": "end" },
        `Regression limit ${formatDelta(metric.limit)}`));
    else {
      const measured = points.filter(p => p.value != null);
      svg.append(s("polyline", { points: measured.map(p => `${x(p.night.time)},${y(p.value)}`).join(" "),
        fill: "none", stroke: "var(--line)", "stroke-width": 2 }));
    }

    const missY = plotBottom + 18;
    if (points.some(p => p.value == null))
      svg.append(s("text", { x: pad.l - 8, y: missY + 4, "text-anchor": "end" }, "No data"));
    const chosen = selected(), other = compared();
    for (const point of points) {
      const { night, value } = point;
      point.x = x(night.time); point.y = value == null ? missY : y(value);
      const isBad = regressed(metric, deltaOf(night, state.protocol, metric));
      const hollow = singleRound(night, state.protocol, metric, isDelta ? ["head", "base"] : ["head"]);
      if (night === chosen || night === other)
        svg.append(s("circle", { cx: point.x, cy: point.y, r: 11, fill: "none", "stroke-width": 2,
          stroke: night === chosen ? "var(--ink)" : "var(--other)" }));
      const paint = isBad && isDelta ? "var(--bad)" : color(night);
      if (value == null)
        svg.append(s("path", { d: `M${point.x - 5},${point.y - 5}l10,10m0,-10l-10,10`, stroke: "var(--bad)", "stroke-width": 2.5 }));
      else svg.append(s(isBad ? "path" : "circle", {
        ...(isBad ? { d: `M${point.x},${point.y - 7}l7,7l-7,7l-7,-7z` } : { cx: point.x, cy: point.y, r: 5.5 }),
        fill: hollow ? "var(--surface)" : paint, stroke: hollow ? paint : "var(--surface)", "stroke-width": hollow ? 2.5 : 1.5 }));
    }

    const box = h("div", { class: "chart", tabindex: "0", "data-focus": "chart", role: "group",
      "aria-label": `${title}. Use the left and right arrow keys to move between nights. The table below lists every value.` });
    // Nights can be hours apart on a months-long axis, so the closest mark wins.
    const nearest = event => {
      const rect = svg.getBoundingClientRect();
      const px = event.clientX - rect.left, py = event.clientY - rect.top;
      const distance = p => Math.hypot(p.x - px, p.y - py);
      const best = points.reduce((a, b) => (distance(b) < distance(a) ? b : a));
      return distance(best) < 48 ? best : null;
    };
    let tip;
    const hover = point => {
      tip?.remove(); tip = null;
      svg.classList.toggle("hit", !!point);
      if (!point) return;
      tip = tooltip(point.night, metric);
      box.append(tip);
      tip.style.left = `${clamp(point.x - tip.offsetWidth / 2, 0, Math.max(0, width - tip.offsetWidth))}px`;
      const above = point.y - tip.offsetHeight - 16;
      tip.style.top = `${above > -80 ? above : point.y + 16}px`;
    };
    svg.addEventListener("pointermove", event => hover(nearest(event)));
    svg.addEventListener("pointerleave", () => hover(null));
    svg.addEventListener("click", event => { const p = nearest(event); if (p) update({ night: p.night.id }); });
    box.addEventListener("keydown", event => {
      const step = { ArrowLeft: -1, ArrowRight: 1 }[event.key];
      if (!step) return;
      event.preventDefault();
      const at = shown.indexOf(chosen);
      update({ night: shown[at < 0 ? shown.length - 1 : clamp(at + step, 0, shown.length - 1)].id });
    });
    box.append(svg);

    const mark = (shape, text) => h("span", null, s("svg", { viewBox: "0 0 14 14" }, shape), text);
    const has = test => points.some(test);
    return [heading, box, h("div", { class: "legend" }, legend,
      has(p => p.value != null && singleRound(p.night, state.protocol, metric, isDelta ? ["head", "base"] : ["head"]))
        && mark(s("circle", { cx: 7, cy: 7, r: 5, fill: "none", stroke: "var(--ink-2)", "stroke-width": 2 }), "Hollow: single round, low confidence"),
      has(p => regressed(metric, deltaOf(p.night, state.protocol, metric)))
        && mark(s("path", { d: "M7,1l6,6l-6,6l-6,-6z", fill: isDelta ? "var(--bad)" : "var(--ink-2)" }), "Regression"),
      has(p => p.value == null) && mark(s("path", { d: "M2,2l10,10m0,-10l-10,10", stroke: "var(--bad)", "stroke-width": 2 }), "Not measured"),
      isLog && h("span", null, "Logarithmic scale"))];
  }

  function tooltip(night, metric) {
    const { record } = night, delta = deltaOf(night, state.protocol, metric);
    const cal = record.calibration || {};
    const rows = [
      ["Baseline", record.base && formatValue(metric, side(night, "base", state.protocol)[metric.key])],
      ["HEAD", formatValue(metric, headOf(night, state.protocol, metric))],
      ["Change", delta != null && formatDelta(delta)],
      ["CPU model", record.runner?.cpu_model || "not recorded"],
      ["vCPUs", record.runner?.vcpus],
      ["Memory", withUnit(record.runner?.memory_gb, "GB")],
      ["CPU score", cal.cpu_loops_per_500ms && `${(cal.cpu_loops_per_500ms / 1e6).toFixed(2)}M loops`],
      ["fsync", withUnit(cal.fsync_avg_ms, "ms")],
    ].filter(([, value]) => value);
    return h("div", { class: "tip" }, h("b", null, night.label),
      regressed(metric, delta) && h("div", { class: "bad" }, "Regression"),
      h("dl", null, rows.map(([name, value]) => [h("dt", null, name), h("dd", null, String(value))])));
  }

  // ── selected night ────────────────────────────────────────────────────────

  function renderPanel() {
    const night = selected(), other = compared(), { record } = night;
    const at = nights.indexOf(night);
    const jump = (step, label) => h("button", { type: "button", class: "action", "data-focus": label, disabled: !nights[at + step],
      onclick: () => update({ night: nights[at + step].id }) }, label);
    const commit = sha => h("a", { href: `${REPO}/commit/${sha}` }, h("code", null, short(sha)));
    const picker = h("select", { "aria-label": "Compare with another night", "data-focus": "compare",
                                 onchange: event => update({ compare: event.target.value }) },
      h("option", { value: "" }, "Compare with…"),
      nights.filter(n => n !== night).reverse().map(n => h("option", { value: n.id, selected: n === other }, `${n.label}, ${short(n.record.head_sha)}`)));
    return h("section", { class: "panel" },
      h("div", { class: "panel-head" }, h("h2", null, night.label), picker, jump(-1, "Previous"), jump(1, "Next")),
      h("p", null, "HEAD ", commit(record.head_sha),
        record.base_sha && [", baseline ", commit(record.base_sha), ". ",
          h("a", { href: `${REPO}/compare/${record.base_sha}...${record.head_sha}` }, "Changes between them")],
        record.run_url?.startsWith(`${REPO}/`) && [record.base_sha ? ", " : ". ", h("a", { href: record.run_url }, "GitHub Actions run")]),
      other && renderMachineNotice(night, other),
      h("div", { class: "columns" },
        h("div", null, renderResults(night, other), renderErrors(night), renderLadder(night)),
        h("div", null, renderRunner(night, other))),
      renderStages(night, other));
  }

  function renderMachineNotice(night, other) {
    const [a, b] = [night, other].map(n => n.record.runner?.cpu_model);
    const [sa, sb] = [night, other].map(cpuScore);
    let text;
    if (a && b && a !== b) text = "These nights ran on different CPU models, so their absolute values are not directly comparable.";
    else if (sa && sb && Math.abs(sa / sb - 1) > 0.1)
      text = `The CPU score differs by ${Math.round(Math.abs(sa / sb - 1) * 100)}% between these nights, so their absolute values are not directly comparable.`;
    else if (!a || !b) text = "The CPU model was not recorded for both nights, so the machines may differ.";
    return text && h("p", { class: "notice" }, text);
  }

  const table = (head, rows, attrs) => h("div", { class: "scroll" }, h("table", { class: "data", ...attrs },
    h("thead", null, h("tr", null, head.map(cell => h("th", { scope: "col" }, cell)))),
    h("tbody", null, rows.map(([first, ...rest]) => h("tr", null, h("th", { scope: "row" }, first), rest.map(cell => h("td", null, cell)))))));

  function renderResults(night, other) {
    return [h("h3", null, `${PROTOCOLS[state.protocol].label} results`),
      table(["", "Baseline", "HEAD", "Change", ...(other ? [`HEAD, ${other.label}`] : [])],
        Object.values(METRICS).map(metric => [metric.label,
          formatValue(metric, side(night, "base", state.protocol)[metric.key]),
          formatValue(metric, headOf(night, state.protocol, metric)),
          deltaText(metric, deltaOf(night, state.protocol, metric)),
          ...(other ? [formatValue(metric, headOf(other, state.protocol, metric))] : [])])),
      singleRound(night, state.protocol, METRICS.tput) &&
        h("p", { class: "muted" }, "Throughput found its limit in only one round on at least one side, so its change is low confidence."),
      renderRounds(night)];
  }

  function renderRounds(night) {
    const service = PROTOCOLS[state.protocol].service;
    const rounds = ["base", "head"].flatMap(which => (night.record.round_details?.[which]?.[service] || [])
      .map((round, i) => [`${which === "base" ? "Baseline" : "HEAD"} ${i + 1}`,
        ...Object.values(METRICS).map(m => round[m.key] != null ? formatValue(m, round[m.key])
          : m === METRICS.tput && !round.ladder && !round.error ? "skipped" : "–")]));
    return rounds.length > 0 && [h("h3", null, "Every round"), table(["Round", ...Object.values(METRICS).map(m => m.label)], rounds)];
  }

  function renderErrors(night) {
    const groups = [["HEAD", "head"], ["Baseline", "base"]].map(([label, which]) =>
      [label, [...new Set(side(night, which, state.protocol).errors || [])]]).filter(([, errors]) => errors.length);
    return groups.length > 0 && [h("h3", null, "Errors"),
      groups.map(([label, errors]) => errors.map(error => [h("p", { class: "muted" }, label), h("pre", null, error)]))];
  }

  function renderRunner(night, other) {
    const columns = [night, ...(other ? [other] : [])];
    const head = ["", ...(other ? columns.map(n => n.label) : ["Value"])];
    const filled = rows => rows.filter(([, ...cells]) => cells.some(c => c != null))
      .map(([label, ...cells]) => [label, ...cells.map(c => (c == null ? "not recorded" : String(c)))]);
    const hardware = filled(RUNNER_ROWS.map(([label, get]) => [label, ...columns.map(n => get(n.record))]));
    const calibration = filled(CALIBRATION_ROWS.map(([label, key, format]) => [label, ...columns.map(n => {
      const v = n.record.calibration?.[key];
      return v == null ? null : format(v);
    })]));
    return [h("h3", null, "Machine"),
      hardware.length ? table(head, hardware)
        : h("p", { class: "muted" }, "The CPU model and other machine details were not recorded for this night."),
      calibration.length > 0 && [h("h3", null, "Machine speed"), table(head, calibration)],
      renderDrift(night)];
  }

  // Speed is sampled before each round: a machine that slows down halfway
  // through a job skews even the same-machine comparison.
  function renderDrift(night) {
    const scores = (night.record.calibration_rounds || []).map(r => r.sysbench_cpu_1t_eps ?? r.cpu_loops_per_500ms).filter(v => v != null);
    if (scores.length < 2) return null;
    const spread = Math.round((Math.max(...scores) / Math.min(...scores) - 1) * 100);
    return h("p", { class: spread > 10 ? "notice" : "muted" },
      `CPU speed varied by ${spread}% across the ${scores.length} rounds of this job.`);
  }

  function renderLadder(night) {
    const service = PROTOCOLS[state.protocol].service;
    const series = [["base", "Baseline", "var(--base)"], ["head", "HEAD", "var(--head)"]].map(([which, label, color]) => ({
      label, color, steps: (night.record.round_details?.[which]?.[service] || []).flatMap(r => r.ladder || [])
        .filter(p => p.achieved_rps > 0 && p.avg_ms > 0),
    })).filter(entry => entry.steps.length);
    if (!series.length) return null;
    const all = series.flatMap(entry => entry.steps);
    const width = 440, height = 230, pad = { l: 48, r: 12, t: 12, b: 40 };
    const bounds = get => [Math.min(...all.map(get)) / 1.2, Math.max(...all.map(get)) * 1.2];
    const [x0, x1] = bounds(p => p.achieved_rps), [y0, y1] = bounds(p => p.avg_ms);
    const x = v => pad.l + Math.log(v / x0) / Math.log(x1 / x0) * (width - pad.l - pad.r);
    const y = v => height - pad.b - Math.log(v / y0) / Math.log(y1 / y0) * (height - pad.t - pad.b);
    const svg = s("svg", { viewBox: `0 0 ${width} ${height}`, role: "img", "aria-label": "Average latency at each load step" },
      logTicks(y0, y1).map(t => [s("line", { class: "grid", x1: pad.l, x2: width - pad.r, y1: y(t), y2: y(t) }),
        s("text", { x: pad.l - 6, y: y(t) + 4, "text-anchor": "end" }, t.toLocaleString("en-US"))]),
      logTicks(x0, x1).map(t => s("text", { x: x(t), y: height - 22, "text-anchor": "middle" }, t.toLocaleString("en-US"))),
      s("text", { x: (pad.l + width) / 2, y: height - 4, "text-anchor": "middle" }, "Achieved requests per second"),
      series.map(({ label, color, steps }) => steps.map(p =>
        s("circle", { cx: x(p.achieved_rps), cy: y(p.avg_ms), r: 4.5, "stroke-width": 2, stroke: color, fill: p.ok ? color : "var(--surface)" },
          s("title", null, `${label}: offered ${count(p.offered)} rps, achieved ${count(p.achieved_rps)} rps, average ${p.avg_ms.toFixed(1)} ms${p.ok ? "" : ", over the limit"}`)))));
    return [h("h3", null, "Load ladder: average latency (ms) at each step"), svg,
      h("div", { class: "legend" }, series.map(({ label, color }) =>
        h("span", null, s("svg", { viewBox: "0 0 14 14" }, s("circle", { cx: 7, cy: 7, r: 5, fill: color })), label)),
        h("span", null, "Hollow: step failed"))];
  }

  // Lays one instrumented run out as a timeline, in ms from the first stage.
  //
  // The record holds each stage's median duration, not its start time, so the
  // position comes from the order the request flow runs in: every stage starts
  // where the one before it ends. Whatever the stages leave unexplained of the
  // client's total goes last, because it cannot be split into before and after.
  function timeline(protocol, flow) {
    const stage = flow.stages_p50_ms || {}, pipeline = flow.pbm_p50_ms || {};
    const forward = stage.proxy ?? stage.container;
    const rows = [];
    let clock = 0;
    const add = (label, duration, options = {}) => {
      if (duration == null) return;
      const start = options.start ?? clock, ms = Math.max(0, duration);
      rows.push({ label, start, ms, ...options });
      if (!options.nested) clock = start + ms;
    };
    const execute = duration => {
      if (duration == null) return;
      const begin = clock;
      add("Execute", duration, { group: true });
      let inner = begin;
      const nested = (label, ms) => {
        if (ms == null) return;
        add(label, ms, { start: inner, nested: true });
        inner += ms;
      };
      nested("Copy request", stage.copyreq);
      if (stage.respwait == null) nested("Container round trip", stage.container);
      nested("Get connection", stage.acquire);
      nested("Write request", stage.write);
      nested("Service processing", stage.respwait);
    };
    add("Client total", flow.client_p50_ms, { start: 0, nested: true, group: true, total: true });
    if (protocol === "paxos") {
      if (stage.callback != null && forward != null) add("Paxos coordination", stage.callback - forward);
      execute(forward);
    } else {
      add("Queue wait", pipeline.queue_wait);
      execute(pipeline.exec ?? forward);
      add("Capture wait", pipeline.capture_wait);
      add("Capture state diff", pipeline.capture);
      add("Prepare proposal", pipeline.propose_prep);
      add("Paxos commit", pipeline.paxos);
    }
    if (flow.client_p50_ms != null) add("Other time", flow.client_p50_ms - clock, { rest: true });
    return rows;
  }

  function renderStages(night, other) {
    const series = [
      ["Baseline", "var(--base)", side(night, "base", state.protocol).flow],
      ["HEAD", "var(--head)", side(night, "head", state.protocol).flow],
      ...(other ? [[`HEAD, ${other.label}`, "var(--other)", side(other, "head", state.protocol).flow]] : []),
    ].filter(([, , flow]) => flow)
      .map(([name, color, flow]) => ({ name, color, rows: timeline(state.protocol, flow) })).filter(entry => entry.rows.length);
    if (!series.length) return null;
    // Older nights lack the finer stages; the most detailed night sets the rows.
    const longest = series.reduce((a, b) => (b.rows.length > a.rows.length ? b : a)).rows;
    const labels = [...longest];
    for (const { rows } of series) for (const row of rows)
      if (!labels.some(l => l.label === row.label)) labels.splice(labels.findIndex(l => l.rest), 0, row);
    const end = Math.max(...series.flatMap(({ rows }) => rows.map(r => r.start + r.ms)));
    const at = ms => `${(ms / end * 100).toFixed(3)}%`;
    const us = ms => count(ms * 1000);
    const ticks = niceTicks(0, end * 1000, 4).map(t => t / 1000);
    const bar = ({ name, color, rows }, label) => {
      const row = rows.find(r => r.label === label);
      if (!row) return h("div", { class: "bar muted" }, "not recorded");
      return h("div", { class: "bar", title: `${name}, ${label}: ${us(row.ms)} µs, from ${us(row.start)} to ${us(row.start + row.ms)} µs` },
        h("i", { class: row.rest ? "rest" : row.group ? "group" : null,
          style: `margin-left:${at(row.start)};width:${at(row.ms)};--bar:${color}` }), us(row.ms));
    };
    return [h("h3", null, "Latency by stage, in the order a request runs through them (p50, µs)"),
      h("div", { class: "legend" }, series.map(({ name, color }) =>
        h("span", null, s("svg", { viewBox: "0 0 14 14" }, s("rect", { x: 1, y: 3, width: 12, height: 8, rx: 2, fill: color })), name)),
        h("span", null, "Pale: contains other stages"), h("span", null, "Outlined: not attributed to a stage")),
      h("div", { class: "waterfall" },
        h("div", { class: "stage-axis", "aria-hidden": "true" }, h("div", null, ticks.map(t =>
          h("span", { style: `left:${at(t)}` }, us(t))))),
        labels.map(({ label, nested, total }) => h("div", { class: "stage" },
          h("div", { style: nested && !total ? "padding-left:16px" : null }, label),
          h("div", null, series.map(entry => bar(entry, label)))))),
      h("p", { class: "muted" }, "Each bar starts where the previous stage ends, because the benchmark records how long each stage takes and not when it starts. ",
        "Other time is the rest of the client total: the network, the HTTP frontend and hand-offs between stages. Part of it happens before the first stage.")];
  }

  // ── all nights ────────────────────────────────────────────────────────────

  const COLUMNS = [
    ["date", "Night", n => n.time],
    ["commit", "HEAD", n => n.record.head_sha],
    ...Object.entries(METRICS).flatMap(([key, m]) => [
      [key, m.label, n => headOf(n, state.protocol, m)],
      [`${key}Delta`, "Change", n => deltaOf(n, state.protocol, m)]]),
    ["score", "CPU score", cpuScore],
    ["cpu", "CPU model", n => n.record.runner?.cpu_model ?? null],
  ];

  function renderTable() {
    const get = COLUMNS.find(([key]) => key === sort.key)[2];
    const rows = visible().slice().sort((a, b) => {
      const [va, vb] = [get(a), get(b)];
      if (va == null || vb == null) return (va == null) - (vb == null); // blanks last either way
      return (va < vb ? -1 : va > vb ? 1 : a.time - b.time) * (sort.down ? -1 : 1);
    });
    const chosen = selected();
    return [
      h("div", { class: "panel-head" }, h("h2", null, `All nights, ${PROTOCOLS[state.protocol].label}`),
        h("button", { type: "button", class: "action", onclick: downloadCsv }, "Download CSV"),
        h("a", { href: DATA_URL }, "Raw JSON")),
      h("div", { class: "scroll" }, h("table", { class: "data nights" },
        h("thead", null, h("tr", null, COLUMNS.map(([key, label]) => h("th", {
          scope: "col", "aria-sort": sort.key === key ? (sort.down ? "descending" : "ascending") : null },
          h("button", { type: "button", "data-focus": `sort-${key}`, onclick: () => {
            sort = { key, down: sort.key === key ? !sort.down : true };
            render();
          } }, label, sort.key === key ? (sort.down ? " ↓" : " ↑") : ""))))),
        h("tbody", null, rows.map(night => h("tr", { "aria-selected": String(night === chosen), onclick: () => update({ night: night.id }) },
          h("td", null, h("button", { type: "button", "data-focus": `row-${night.id}` }, night.label)),
          h("td", null, h("code", null, short(night.record.head_sha))),
          Object.values(METRICS).map(m => [
            h("td", null, headOf(night, state.protocol, m) == null ? h("span", { class: "bad" }, "✕ none") : formatValue(m, headOf(night, state.protocol, m))),
            h("td", null, deltaText(m, deltaOf(night, state.protocol, m)))]),
          h("td", null, cpuScore(night) == null ? "–" : `${(cpuScore(night) / 1e6).toFixed(2)}M`),
          h("td", null, night.record.runner?.cpu_model || "not recorded"))))))];
  }

  function downloadCsv() {
    const header = ["timestamp", "protocol", "head_sha", "base_sha"].concat(
      Object.values(METRICS).flatMap(m => [`base_${m.key}`, `head_${m.key}`, m.delta]),
      ["cpu_model", "os", "cpu_loops_per_500ms", "fsync_avg_ms"]);
    const rows = visible().flatMap(night => Object.keys(PROTOCOLS).map(protocol => [
      night.record.timestamp, protocol, night.record.head_sha, night.record.base_sha,
      ...Object.values(METRICS).flatMap(m => [side(night, "base", protocol)[m.key], headOf(night, protocol, m), deltaOf(night, protocol, m)]),
      night.record.runner?.cpu_model, night.record.runner?.os,
      night.record.calibration?.cpu_loops_per_500ms, night.record.calibration?.fsync_avg_ms]));
    const quote = v => (/[",\n]/.test(v ?? "") ? `"${String(v).replaceAll('"', '""')}"` : v ?? "");
    const url = URL.createObjectURL(new Blob([[header, ...rows].map(r => r.map(quote).join(",")).join("\n") + "\n"], { type: "text/csv" }));
    h("a", { href: url, download: "xdn-performance.csv" }).click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  }

  // ── page ──────────────────────────────────────────────────────────────────

  function render() {
    // Everything is rebuilt on a change; put keyboard focus back where it was.
    const focus = document.activeElement?.dataset?.focus;
    const width = Math.max(300, root.clientWidth);
    root.replaceChildren(...[renderCards(), renderControls(), renderChart(width), renderPanel(), renderTable()]
      .flat(Infinity).filter(Boolean));
    if (focus) root.querySelector(`[data-focus="${CSS.escape(focus)}"]`)?.focus({ preventScroll: true });
  }

  async function main() {
    root = document.getElementById("xdn-perf");
    if (!root) return;
    try {
      const response = await fetch(DATA_URL, { cache: "no-cache" });
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      nights = prepare(await response.json());
      if (!nights.length) throw new Error("no measurements yet");
    } catch (error) {
      root.replaceChildren(h("p", null, `Could not load the measurements (${error.message}). `, h("a", { href: DATA_URL }, "Open the raw data")));
      return;
    }
    readState();
    render();
    let width = root.clientWidth;
    new ResizeObserver(() => {
      if (root.clientWidth !== width) { width = root.clientWidth; render(); }
    }).observe(root);
    addEventListener("popstate", () => { readState(); render(); });
  }
  main();
})();
