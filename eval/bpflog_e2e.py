"""One-off: where do requests spend their time with bpflog and fuselog in XDN?"""
import json, os, random, statistics, subprocess, sys, time
from pathlib import Path
import nightly_perf as np

NAME, IMAGE = "e2ecatalog", "fadhilkurnia/xdn-bookcatalog-nd"
REAL = Path.cwd() / "bin/bpflog"
DISK, SHM = "/tmp/xdn-perf/", "/dev/shm/xdn-perf/"
# name: recorder, base dir, extra bpflog args, drop --mmap-snapshot, idle bpflogs, bpf stats
V = {
    "fuselog": ("FUSELOG", DISK, "", 0, 0, 0),
    "bpflog": ("BPFLOG", DISK, "", 0, 0, 0),
    "bpflog-nosnap": ("BPFLOG", DISK, "", 1, 0, 0),
    "bpflog-nosnap-noopt": ("BPFLOG", DISK, "--no-prune --diff-cache 0", 1, 0, 0),
    "fuselog+3idle-bpflog": ("FUSELOG", DISK, "", 1, 3, 0),
    "fuselog-shm": ("FUSELOG", SHM, "", 0, 0, 0),
    "bpflog-shm": ("BPFLOG", SHM, "", 0, 0, 0),
    "bpflog-nosnap-stats": ("BPFLOG", DISK, "", 1, 0, 1),
}

def wrapper(extra, nosnap):
    drop = 'a=(); for x in "$@"; do [ "$x" = --mmap-snapshot ] || a+=("$x"); done; set -- "${a[@]}"\n' if nosnap else ""
    p = Path("/usr/local/bin/bpflog"); p.unlink(missing_ok=True)
    p.write_text(f'#!/bin/bash\n{drop}exec {REAL} {extra} "$@"\n'); p.chmod(0o755)

def bpf():
    try:
        d = json.loads(subprocess.run(["bpftool", "prog", "show", "-j"], capture_output=True, text=True).stdout)
        return {p["name"]: 0 for p in []}, {(p["id"], p.get("name")): (p.get("run_time_ns", 0), p.get("run_cnt", 0)) for p in d}
    except Exception as e:
        return {}, {}

def one(v):
    rec, base, extra, nosnap, idle, stats = V[v]
    wrapper(extra, nosnap)
    text = np.CONFIG_TEXT.replace("RECORDER_TYPE=FUSELOG", f"RECORDER_TYPE={rec}")
    text = text.replace(f"XDN_FUSELOG_BASE_DIR={np.FUSELOG_BASE_DIR}", f"XDN_{rec}_BASE_DIR={base}")
    saved, np.CONFIG_TEXT = np.CONFIG_TEXT, text
    c = np.Cluster(Path.cwd()); np.CONFIG_TEXT = saved
    subprocess.run("rm -rf /tmp/xdn-perf /dev/shm/xdn-perf", shell=True); c.clean()
    r, procs = {"v": v}, []
    try:
        c.start(np.PB_CAPACITY_JVM_ARGS + np.INSTRUMENTATION_JVM_ARGS)
        c.launch(NAME, IMAGE, False)
        for i in range(idle):
            d = f"/tmp/idle{i}"; os.makedirs(d, exist_ok=True)
            procs.append(subprocess.Popen([REAL, "--socket", f"/tmp/idle{i}.sock", d], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        time.sleep(20)
        np.run_sequential(NAME, 3)
        Path(np.PBM_SAMPLES_LOG).unlink(missing_ok=True)
        if stats: subprocess.run(["sysctl", "-qw", "kernel.bpf_stats_enabled=1"])
        b0 = bpf()[1]
        lat, heads, err = np.run_sequential(NAME, 8, collect_headers=True)
        if stats:
            b1 = bpf()[1]; subprocess.run(["sysctl", "-qw", "kernel.bpf_stats_enabled=0"])
            agg = {}
            for k, (t, n) in b1.items():
                t0, n0 = b0.get(k, (0, 0)); a = agg.setdefault(k[1], [0, 0]); a[0] += t - t0; a[1] += n - n0
            tot = sum(a[0] for a in agg.values()) / 1000 / max(1, len(lat))
            r["bpf_us_per_req_all3"] = round(tot, 1)
            r["bpf_top"] = {k: [round(t / 1000 / len(lat), 1), round(n / len(lat), 1)] for k, (t, n) in sorted(agg.items(), key=lambda x: -x[1][0])[:12]}
        r["p50"] = np.sequential_stats(lat, err)["p50_ms"]; r["err"] = err
        r["head"] = np.stage_medians(heads); r["pbm"] = np.parse_pbm_samples(np.PBM_SAMPLES_LOG)
        for rate in (300, 1000):
            s = np.LoadGen(Path.cwd()).run(NAME, rate, 8)
            r[f"r{rate}"] = [round(s.get(k) or 0, 1) for k in ("actual_throughput_rps", "median_latency_ms")]
    except Exception as e:
        r["error"] = repr(e)[:300]
    for p in procs: p.terminate(); p.wait()
    c.clean(); return r

print("cpus", os.cpu_count(), os.uname().release, flush=True)
for i in range(2):
    names = list(V); random.shuffle(names)
    for v in names: print("RESULT", json.dumps(one(v)), flush=True)
