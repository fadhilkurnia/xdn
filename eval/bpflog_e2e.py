"""One-off: where do requests spend their time with bpflog and fuselog in XDN?"""
import hashlib, json, os, shutil, sqlite3, tempfile, random, statistics, subprocess, sys, time
from pathlib import Path
import nightly_perf as np

NAME, IMAGE = "e2ecatalog", "fadhilkurnia/xdn-bookcatalog-nd"
REAL = Path.cwd() / "bin/bpflog"
DISK, SHM = "/tmp/xdn-perf/", "/dev/shm/xdn-perf/"
# name: recorder, base dir, extra bpflog args, drop --mmap-snapshot, idle bpflogs, bpf stats
V = {
    # recorder, extra JVM flag
    "unreplicated": None,
    "rsync": ("RSYNC", ""),
    "fuselog": ("FUSELOG", ""),
    "fusenode": ("FUSENODE", ""),
    "fusenode-nowb": ("FUSENODE", "-DFUSELOG_WRITEBACK_CACHE=false"),
    "fuserust": ("FUSERUST", ""),
    "bpflog": ("BPFLOG", ""),
}
RATES = (300, 1000, 1500)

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

def digests():
    out = {}
    for db in sorted(list(Path(DISK).glob(f"*/mnt/{NAME}/e*/**/*.db")) + list(Path("/tmp/xdn/state").glob(f"*/*/mnt/{NAME}/e*/**/*.db"))):
        node = str(db).split("/mnt/")[0].split("/")[-1]
        try:
            with tempfile.TemporaryDirectory() as t:
                for s in ("", "-wal"):
                    if Path(f"{db}{s}").exists():
                        shutil.copy(f"{db}{s}", f"{t}/c.db{s}")
                c = sqlite3.connect(f"{t}/c.db")
                ok = c.execute("pragma integrity_check").fetchone()[0]
                n, h = 0, hashlib.sha256()
                for (tab,) in c.execute("select name from sqlite_master where type='table' and name not like 'sqlite_%' order by 1").fetchall():
                    for row in c.execute(f'select * from "{tab}" order by rowid'):
                        n += 1; h.update(repr(row).encode())
                c.close(); out[node] = [n, h.hexdigest()[:12], ok]
        except Exception as e:
            out[node] = str(e)
    return out

def unreplicated():
    """The same image on the same disk, reached directly without XDN."""
    r = {"v": "unreplicated"}
    sh = lambda c: subprocess.run(c, shell=True, check=False, stdout=subprocess.DEVNULL)
    sh("rm -rf /tmp/unrep; mkdir -p /tmp/unrep; docker rm -f unrep 2>/dev/null")
    saved = np.ENTRY_PORT, np.ENTRY_URL
    np.ENTRY_PORT = 18080; np.ENTRY_URL = f"http://127.0.0.1:18080{np.ENTRY_PATH}"
    try:
        subprocess.run(f"docker run -d --name unrep -p 18080:80 -v /tmp/unrep:/app/data/ -e ENABLE_WAL=true {IMAGE}", shell=True, check=True, stdout=subprocess.DEVNULL)
        time.sleep(10); np.run_sequential(NAME, 3); load(r)
    except Exception as e:
        r["error"] = repr(e)[:300]
    np.ENTRY_PORT, np.ENTRY_URL = saved
    sh("docker rm -f unrep"); return r

def load(r):
    d0 = disk(); lat, heads, err = np.run_sequential(NAME, 8, collect_headers=True); d1 = disk()
    n = max(1, len(lat)); x = [b - a for a, b in zip(d0, d1)]
    r["io"] = {"writes": round(x[0] / n, 1), "kb": round(x[1] / 1024 / n, 1), "cpu": round(x[3] / x[4], 3)}
    q = np.sequential_stats(lat, err); r["p50"], r["p99"], r["err"] = q["p50_ms"], q["p99_ms"], err
    for rate in RATES:
        s = np.LoadGen(Path.cwd()).run(NAME, rate, 8)
        r[f"r{rate}"] = [round(s.get(k) or 0, 1) for k in ("actual_throughput_rps", "median_latency_ms", "p99_latency_ms")]

def one(v):
    if v == "unreplicated": return unreplicated()
    rec, jvm = V[v]; idle = killb = stats = 0
    for b in "fuselog fuselog-apply fusenode fuserust fuserust-apply bpflog bpflog-apply".split():
        p = Path("/usr/local/bin") / b; p.unlink(missing_ok=True); p.symlink_to(Path.cwd() / "bin" / b)
    text = np.CONFIG_TEXT.replace("RECORDER_TYPE=FUSELOG", f"RECORDER_TYPE={rec}")
    text = text.replace(f"XDN_FUSELOG_BASE_DIR={np.FUSELOG_BASE_DIR}", f"XDN_{'BPFLOG' if rec == 'BPFLOG' else 'FUSELOG'}_BASE_DIR={DISK}")
    saved, np.CONFIG_TEXT = np.CONFIG_TEXT, text
    c = np.Cluster(Path.cwd()); np.CONFIG_TEXT = saved
    subprocess.run("rm -rf /tmp/xdn-perf /dev/shm/xdn-perf /dev/shm/gigapaxos", shell=True); c.clean()
    r, procs = {"v": v}, []
    try:
        c.start(np.PB_CAPACITY_JVM_ARGS + ([jvm] if jvm else []))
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
        load(r)
        t0, r["lag"] = time.time(), []
        while time.time() - t0 < 240:
            d = digests()
            r["same"] = len(d) == 3 and len({json.dumps(x) for x in d.values()}) == 1
            r["lag"].append([round(time.time() - t0)] + [x[0] if isinstance(x, list) else -1 for _, x in sorted(d.items())])
            if r["same"]: break
            time.sleep(10)
        r["final"] = d
    except Exception as e:
        r["error"] = repr(e)[:300]; print(c.log_tail()[-3000:])
    for p in procs: p.terminate(); p.wait()
    subprocess.run("for b in fuselog fusenode fuserust bpflog; do pkill -9 -x $b; done; grep -E 'fuselog|fusenode|fuserust' /proc/mounts | cut -d' ' -f2 | xargs -r -n1 umount -l", shell=True); c.clean(); return r

print("cpus", os.cpu_count(), os.uname().release, flush=True)
for i in range(1):
    names = list(V); random.shuffle(names)
    for v in names: print("RESULT", json.dumps(one(v)), flush=True)
