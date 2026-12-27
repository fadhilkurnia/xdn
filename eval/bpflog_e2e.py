"""One-off: where do requests spend their time with bpflog and fuselog in XDN?"""
import json, os, random, statistics, subprocess, sys, time
from pathlib import Path
import nightly_perf as np

NAME, IMAGE = "e2ecatalog", "fadhilkurnia/xdn-bookcatalog-nd"
REAL = Path.cwd() / "bin/bpflog"
DISK, SHM = "/tmp/xdn-perf/", "/dev/shm/xdn-perf/"
# name: recorder, base dir, extra bpflog args, drop --mmap-snapshot, idle bpflogs, bpf stats
V = {
    # recorder, base dir, extra args, drop --mmap-snapshot, idle bpflogs, bpf stats, kill backups' bpflog, paxos log dir
    "fuselog": ("FUSELOG", DISK, "", 0, 0, 0, 0, "/tmp/gigapaxos"),
    "fuselog-uncompressed": ("FUSELOG", DISK, "raw", 0, 0, 0, 0, "/tmp/gigapaxos"),
    "bpflog": ("BPFLOG", DISK, "", 0, 0, 0, 0, "/tmp/gigapaxos"),
    "bpflog-compress": ("BPFLOG", DISK, "--compress", 0, 0, 0, 0, "/tmp/gigapaxos"),
    "bpflog-nosnap-compress": ("BPFLOG", DISK, "--compress", 1, 0, 0, 0, "/tmp/gigapaxos"),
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

def disk():
    w = f = b = 0
    for l in open("/proc/diskstats"):
        p = l.split()
        if p[2] in DEVS: w += int(p[7]); b += int(p[9]) * 512; f += int(p[18]) if len(p) > 18 else 0
    c = [int(x) for x in open("/proc/stat").readline().split()[1:9]]
    return [w, b, f, sum(c) - c[3] - c[4], sum(c)]

DEVS = {d.name for d in Path("/sys/block").iterdir() if not d.name.startswith(("loop", "ram"))}

def procs_info():
    out = {}
    for pid in subprocess.run(["pgrep", "-x", "bpflog"], capture_output=True, text=True).stdout.split():
        try:
            cmd = open(f"/proc/{pid}/cmdline").read().replace("\0", " ")
            node = next((n for n in ("ar0", "ar1", "ar2", "AR0", "AR1", "AR2") if f"/{n}/" in cmd), "?")
            rss = [l.split()[1] for l in open(f"/proc/{pid}/status") if l.startswith("VmRSS")][0]
            out[node.lower()] = (int(pid), int(rss) // 1024)
        except (OSError, IndexError): pass
    return out

def one(v):
    rec, base, extra, nosnap, idle, stats, killb, gpdir = V[v]
    wrapper(extra if rec == "BPFLOG" else "", nosnap)
    p = Path("/usr/local/bin/fuselog"); p.unlink(missing_ok=True)
    p.write_text(f'#!/bin/bash\n{"export FUSELOG_COMPRESSION=false" if extra == "raw" else ""}\nexec {Path.cwd()}/bin/fuselog "$@"\n'); p.chmod(0o755)
    text = np.CONFIG_TEXT.replace("RECORDER_TYPE=FUSELOG", f"RECORDER_TYPE={rec}")
    text = text.replace(f"XDN_FUSELOG_BASE_DIR={np.FUSELOG_BASE_DIR}", f"XDN_{rec}_BASE_DIR={base}")
    text = text.replace("GIGAPAXOS_DATA_DIR=/tmp/gigapaxos", f"GIGAPAXOS_DATA_DIR={gpdir}")
    saved, np.CONFIG_TEXT = np.CONFIG_TEXT, text
    c = np.Cluster(Path.cwd()); np.CONFIG_TEXT = saved
    subprocess.run("rm -rf /tmp/xdn-perf /dev/shm/xdn-perf /dev/shm/gigapaxos", shell=True); c.clean()
    r, procs = {"v": v}, []
    try:
        c.start(np.PB_CAPACITY_JVM_ARGS + np.INSTRUMENTATION_JVM_ARGS)
        c.launch(NAME, IMAGE, False)
        for i in range(idle):
            d = f"/tmp/idle{i}"; os.makedirs(d, exist_ok=True)
            procs.append(subprocess.Popen([REAL, "--socket", f"/tmp/idle{i}.sock", d], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        time.sleep(20)
        np.run_sequential(NAME, 3)
        if killb:
            for n, (pid, _) in procs_info().items():
                if n in ("ar1", "ar2"): os.kill(pid, 9)
        r["rss0"] = {n: x[1] for n, x in procs_info().items()}
        Path(np.PBM_SAMPLES_LOG).unlink(missing_ok=True)
        if stats: subprocess.run(["sysctl", "-qw", "kernel.bpf_stats_enabled=1"])
        b0 = bpf()[1]
        d0 = disk()
        lat, heads, err = np.run_sequential(NAME, 8, collect_headers=True)
        d1 = disk(); n = max(1, len(lat)); x = [b - a for a, b in zip(d0, d1)]
        r["io"] = {"writes": round(x[0] / n, 1), "kb": round(x[1] / 1024 / n, 1), "flushes": round(x[2] / n, 2), "cpu": round(x[3] / x[4], 3)}
        r["diff"] = [p.stat().st_size for p in Path(base).glob("*/diff/*.diff")]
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
            d0 = disk(); s = np.LoadGen(Path.cwd()).run(NAME, rate, 8); x = [b - a for a, b in zip(d0, disk())]
            r[f"io{rate}"] = {"w/s": x[0] // 9, "MB/s": round(x[1] / 9e6, 1), "fl/s": x[2] // 9, "cpu": round(x[3] / x[4], 3)}
            r[f"r{rate}"] = [round(s.get(k) or 0, 1) for k in ("actual_throughput_rps", "median_latency_ms")]
        r["rss1"] = {n: x[1] for n, x in procs_info().items()}
    except Exception as e:
        r["error"] = repr(e)[:300]
    for p in procs: p.terminate(); p.wait()
    c.clean(); return r

print("cpus", os.cpu_count(), os.uname().release, flush=True)
for i in range(4):
    names = list(V); random.shuffle(names)
    for v in names: print("RESULT", json.dumps(one(v)), flush=True)
