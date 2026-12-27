"""One-off check: a primary-backup service through XDN with a given recorder."""
import hashlib, json, shutil, sqlite3, subprocess, sys, tempfile, time
from pathlib import Path
import nightly_perf as np

BASE = "/tmp/xdn-perf/"
NAME, IMAGE = "e2ecatalog", "fadhilkurnia/xdn-bookcatalog-nd"

def digests():
    out = {}
    for db in sorted(Path(BASE).glob(f"*/mnt/{NAME}/e*/**/*.db")):
        node = db.relative_to(BASE).parts[0]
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

def one(recorder, kill):
    np.CONFIG_TEXT_RUN = None
    text = np.CONFIG_TEXT.replace("RECORDER_TYPE=FUSELOG", f"RECORDER_TYPE={recorder}")
    text = text.replace(f"XDN_FUSELOG_BASE_DIR={np.FUSELOG_BASE_DIR}", f"XDN_{recorder}_BASE_DIR={BASE}")
    saved, np.CONFIG_TEXT = np.CONFIG_TEXT, text
    c = np.Cluster(Path.cwd()); np.CONFIG_TEXT = saved
    r = {"recorder": recorder}
    subprocess.run("rm -rf /tmp/xdn-perf", shell=True)
    c.clean()
    try:
        c.start(np.PB_CAPACITY_JVM_ARGS)
        c.launch(NAME, IMAGE, False)
        time.sleep(25)
        lat, _, err = np.run_sequential(NAME, 15)
        r["low"] = np.sequential_stats(lat, err)
        for rate in (300, 1000):
            s = np.LoadGen(Path.cwd()).run(NAME, rate, 15)
            r[f"rate{rate}"] = {k: s.get(k) for k in ("actual_throughput_rps", "average_latency_ms", "median_latency_ms", "p99_latency_ms")}
        for _ in range(12):
            time.sleep(5); r["replicas"] = digests()
            if len(r["replicas"]) == 3 and len({json.dumps(v) for v in r["replicas"].values()}) == 1: break
        r["same"] = len(r["replicas"]) == 3 and len({json.dumps(v) for v in r["replicas"].values()}) == 1
        if kill:
            r["killed"] = subprocess.run(["pgrep", "-xc", "bpflog"], capture_output=True, text=True).stdout.strip()
            subprocess.run(["pkill", "-9", "-x", "bpflog"]); time.sleep(1)
            lat, _, err = np.run_sequential(NAME, 5)
            r["after_kill"] = {"answered": len(lat), "errors": err}; time.sleep(3)
            r["after_kill_replicas"] = digests()
    except Exception as e:
        r["error"] = repr(e)
    r["log"] = c.log_tail()[-6000:] if r.get("error") or not r.get("same") else ""
    c.clean(); return r

for i, (rec, kill) in enumerate([("FUSELOG", False), ("BPFLOG", False), ("BPFLOG", True), ("FUSELOG", False)]):
    r = one(rec, kill); log = r.pop("log"); print("RESULT", json.dumps(r), flush=True); print(log, flush=True)
