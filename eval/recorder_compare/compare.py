#!/usr/bin/env python3
"""Compare XDN state diff recorders on separate machines. Runs unattended on the driver node (10.10.1.5).
compare.py [--rounds N] [--rates 300,600,...] [--secs N] [--only a,b]   Results: /local/results/results.jsonl
Every (recorder, rate) starts from a new cluster and a new database, in random order inside each round."""
import argparse, http.client, json, os, random, re, statistics, subprocess, threading, time, traceback
p = argparse.ArgumentParser()
p.add_argument("--rounds", type=int, default=3); p.add_argument("--rates", default="300,600,1000,1500,2000,3000")
p.add_argument("--secs", type=int, default=30); p.add_argument("--only", default="")
p.add_argument("--stop-at", type=float, default=0, help="unix time after which no new case starts")
a = p.parse_args()
AR, RC = ["10.10.1.1", "10.10.1.2", "10.10.1.3"], "10.10.1.4"
XDN, OUT, SVC, IMG = "/local/xdn", "/local/results", "svc", "fadhilkurnia/xdn-bookcatalog-nd"
WORKERS = int(subprocess.run(["ssh", "-o", "StrictHostKeyChecking=no", AR[0], "nproc"], capture_output=True, text=True).stdout or 8)
JVM = f"-DPB_INLINE_EXECUTE=false -DPB_N_PARALLEL_WORKERS={min(WORKERS, 32)}"
V = {  # name: recorder type, extra JVM flags
    "unreplicated": None, "rsync": ("RSYNC", ""), "fuselog": ("FUSELOG", ""), "fusenode": ("FUSENODE", ""),
    "fusenode-nowb": ("FUSENODE", "-DFUSELOG_WRITEBACK_CACHE=false"), "fuserust": ("FUSERUST", ""), "bpflog": ("BPFLOG", "")}
if a.only: V = {k: V[k] for k in a.only.split(",")}
RATES = [int(x) for x in a.rates.split(",")]
os.makedirs(OUT, exist_ok=True); T0 = time.time()
def log(*x):
    s = f"[{time.strftime('%H:%M:%S')}] " + " ".join(map(str, x)); print(s, flush=True)
def sh(c, t=300):
    r = subprocess.run(c, shell=True, capture_output=True, text=True, timeout=t, stdin=subprocess.DEVNULL); return (r.stdout + r.stderr).strip()
def on(h, c, t=300):
    r = subprocess.run(["ssh", "-o", "StrictHostKeyChecking=no", "-o", "BatchMode=yes", h, c], capture_output=True, text=True, timeout=t, stdin=subprocess.DEVNULL)
    return r.stdout.strip() if r.returncode == 0 else (r.stdout + r.stderr).strip()
def everywhere(c, hosts=AR + [RC]):
    out = {}
    ts = [threading.Thread(target=lambda h=h: out.__setitem__(h, on(h, c))) for h in hosts]
    [t.start() for t in ts]; [t.join() for t in ts]; return out
BINS = "fuselog fuselog-apply fusenode fuserust fuserust-apply bpflog bpflog-apply"
def install():
    for h in AR + [RC]:
        log(h, sh(f"rsync -a {XDN}/bin/ {h}:/tmp/xdnbin/ && ssh {h} 'cd /tmp/xdnbin && for b in {BINS}; do sudo rm -f /usr/local/bin/$b; sudo install -m755 $b /usr/local/bin/$b; done; ls /usr/local/bin | xargs; uname -r; df /tmp | tail -1'"))
def clean():
    everywhere('ids=$(sudo docker ps -aq); [ -n "$ids" ] && sudo docker rm -f $ids >/dev/null; sudo pkill -9 -f "[R]econfigurableNode"; sleep 1;'
               ' for b in fuselog fusenode fuserust bpflog; do sudo pkill -9 -x $b; done; sleep 1;'
               ' grep -E "fuse.(fuselog|fusenode|fuserust)|fuserust|fuselog" /proc/mounts | awk \'{print $2}\' | xargs -r -n1 sudo umount -l;'
               ' sudo docker network prune -f >/dev/null; sudo rm -rf /tmp/gigapaxos /tmp/xdn /tmp/unrep; sync; true')
def req(h, port, m, path, body=None, t=10):
    c = http.client.HTTPConnection(h, port, timeout=t)
    try:
        c.request(m, path, body, {"Content-Type": "application/json", "XDN": SVC}); r = c.getresponse(); return r.status, r.read()
    finally: c.close()
def up(h, port):
    try: http.client.HTTPConnection(h, port, timeout=2).connect(); return True
    except OSError: return False
def wait(f, t, what):
    e = time.time() + t
    while time.time() < e:
        try:
            r = f()
            if r: return r
        except Exception: pass
        time.sleep(1)
    raise TimeoutError(what)
BODY = '{"author": "abc", "title": "xyz"}'
def sequential(h, port, secs):
    c, lat, err, end = None, [], 0, time.time() + secs
    while time.time() < end:
        try:
            if c is None: c = http.client.HTTPConnection(h, port, timeout=15)
            t = time.perf_counter(); c.request("POST", "/api/books", BODY, {"Content-Type": "application/json", "XDN": SVC}); r = c.getresponse(); r.read()
            if r.status >= 400: err += 1
            else: lat.append((time.perf_counter() - t) * 1000)
        except Exception: err += 1; c = None; time.sleep(.2)
    lat.sort(); return {"n": len(lat), "err": err, "p50": round(lat[len(lat)//2], 3) if lat else None, "p99": round(lat[int(len(lat)*.99)], 3) if lat else None}
def openloop(h, port, rate, secs):
    o = sh(f"/local/loadgen -H 'XDN: {SVC}' http://{h}:{port}/api/books '{BODY}' {secs} {rate}", secs + 180)
    d = dict(re.findall(r"^(\w+): ([\d.]+)$", o, re.M)); st = dict(re.findall(r"^\s+(status_\d+|connection_error): (\d+)", o, re.M))
    if "median_latency_ms" not in d: raise RuntimeError("load generator: " + o[-500:])
    return {"rps": float(d["actual_throughput_rps"]), "p50": float(d["median_latency_ms"]), "p99": float(d["p99_latency_ms"]), "avg": float(d["average_latency_ms"]), "codes": st}
STAT = "head -1 /proc/stat; awk '$3 ~ /^(nvme[0-9]+n[0-9]+|sd[a-z]+)$/ {w+=$8; s+=$10} END{print w, s}' /proc/diskstats; awk 'NR>2{r+=$2; t+=$10} END{print r, t}' /proc/net/dev"
def stat():
    out = {}
    for h, s in everywhere(STAT, AR).items():
        l = s.splitlines(); c = [int(x) for x in l[0].split()[1:9]]; d = [int(float(x)) for x in l[1].split()]; n = [int(float(x)) for x in l[2].split()]
        out[h] = [sum(c) - c[3] - c[4], sum(c), d[0], d[1] * 512, n[1]]
    return out
def delta(s0, s1, n):
    r = {}
    for i, h in enumerate(AR):
        x = [q - p for p, q in zip(s0[h], s1[h])]
        r[f"ar{i}"] = {"cpu": round(x[0] / max(1, x[1]), 3), "disk_writes_per_req": round(x[2] / n, 2), "disk_kb_per_req": round(x[3] / 1024 / n, 2), "net_tx_kb_per_req": round(x[4] / 1024 / n, 2)}
    return r
DIG = r'''sudo python3 - <<'P'
import glob,hashlib,json,shutil,sqlite3,tempfile,os
best=None
for db in glob.glob("/tmp/xdn/state/**/*.db",recursive=True):
    if "/mnt/" not in db: continue
    try:
        with tempfile.TemporaryDirectory() as t:
            for s in ("","-wal"):
                if os.path.exists(db+s): shutil.copy(db+s,t+"/c.db"+s)
            c=sqlite3.connect(t+"/c.db"); ok=c.execute("pragma integrity_check").fetchone()[0]; n=0; h=hashlib.sha256()
            for (tab,) in c.execute("select name from sqlite_master where type='table' and name not like 'sqlite_%' order by 1").fetchall():
                for r in c.execute('select * from "%s" order by rowid'%tab): n+=1; h.update(repr(r).encode())
            x=[n,h.hexdigest()[:12],ok]
    except Exception as e: x=[-1,str(e)[:80],"error"]
    if best is None or x[0]>best[0]: best=x
print(json.dumps(best or [-1,"no database","error"]))
P'''
def digests():
    o = everywhere(DIG, AR)
    def j(s):
        try: return json.loads(s.splitlines()[-1])
        except Exception: return [-1, s[-80:], "error"]
    return [j(o[h]) for h in AR]
def one(v, rate, rnd):
    r = {"v": v, "rate": rate, "round": rnd, "t": round(time.time())}; clean()
    try:
        if v == "unreplicated":
            h, port = AR[0], 18080
            on(h, f"mkdir -p /tmp/unrep; sudo docker run -d --name unrep -p 18080:80 -v /tmp/unrep:/app/data/ -e ENABLE_WAL=true {IMG}")
            wait(lambda: req(h, port, "GET", "/api/books")[0] == 200, 120, "unreplicated service")
        else:
            rec, extra = V[v]
            cfg = open(f"{XDN}/conf/gigapaxos.xdn.3way.cloudlab.properties").read()
            cfg = re.sub(r"(?m)^XDN_PB_STATEDIFF_RECORDER_TYPE=.*", f"XDN_PB_STATEDIFF_RECORDER_TYPE={rec}", cfg)
            cfg = re.sub(r"(?m)^XDN_FUSELOG_BASE_DIR=.*", "XDN_FUSELOG_BASE_DIR=/tmp/xdn/state/fuselog/", cfg)
            cfg = re.sub(r"(?m)^BATCHING_ENABLED=.*", "BATCHING_ENABLED=true", cfg)
            open(f"{XDN}/conf/cmp.properties", "w").write(cfg)
            clog = f"{OUT}/cluster-{v}-{rate}-{rnd}.log"
            subprocess.Popen(f"cd {XDN} && exec ./bin/gpServer.sh -DgigapaxosConfig=conf/cmp.properties {JVM} {extra} start all > {clog} 2>&1", shell=True, stdin=subprocess.DEVNULL, start_new_session=True)
            wait(lambda: all(up(x, 2300) for x in AR) and up(RC, 3300), 180, "cluster ports"); time.sleep(5)
            y = f'name: "{SVC}"\nimage: "{IMG}"\nport: 80\nstate: /app/data/\nconsistency: linearizability\ndeterministic: false\nenvironments:\n  - ENABLE_WAL: "true"\n'
            open(f"{OUT}/svc.yaml", "w").write(y)
            r["launch"] = sh(f"XDN_CONTROL_PLANE={RC} /local/xdncli launch {SVC} --file={OUT}/svc.yaml")[-160:]
            def primary():
                for x in AR:
                    if "primary" in str(json.loads(req(x, 2300, "GET", f"/api/v2/services/{SVC}/replica/info")[1]).get("role", "")).lower(): return x
            h, port = wait(primary, 180, "primary"), 2300
            r["primary"] = AR.index(h)
            wait(lambda: req(h, port, "GET", "/api/books", t=20)[0] == 200, 180, "service")
            wait(lambda: min(d[0] for d in digests()) >= 0, 180, "databases on all replicas"); time.sleep(10)
        sequential(h, port, 3)                                    # warm up
        r["seq"] = sequential(h, port, 8)
        s0 = stat(); r["load"] = openloop(h, port, rate, a.secs); s1 = stat()
        r["use"] = delta(s0, s1, max(1, r["load"]["rps"] * a.secs))
        if v != "unreplicated":
            t = time.time()
            while True:
                d = digests(); r["same"] = len({json.dumps(x) for x in d}) == 1 and d[0][0] >= 0
                if r["same"] or time.time() - t > 240: break
                time.sleep(5)
            r["catchup_s"], r["final"] = round(time.time() - t), d
    except Exception as e:
        r["error"] = repr(e)[:300]; r["trace"] = traceback.format_exc()[-600:]
    clean()
    if v != "unreplicated": sh(f"gzip -f {OUT}/cluster-{v}-{rate}-{rnd}.log")
    with open(f"{OUT}/results.jsonl", "a") as f: f.write(json.dumps(r) + "\n")
    log(json.dumps({k: x for k, x in r.items() if k not in ("trace", "use", "launch")})); return r
def summary():
    rows = [json.loads(l) for l in open(f"{OUT}/results.jsonl")]; med = lambda x: round(statistics.median(x), 2) if x else None
    with open(f"{OUT}/summary.txt", "w") as f:
        for v in V:
            rs = [r for r in rows if r["v"] == v]
            print(v, "| 1-client p50", med([r["seq"]["p50"] for r in rs if r.get("seq", {}).get("p50")]), "| errors", sum("error" in r for r in rs), "| not identical", sum(r.get("same") is False for r in rs), "of", sum("same" in r for r in rs), file=f)
            for q in sorted({r["rate"] for r in rs}):
                l = [r["load"] for r in rs if r["rate"] == q and "load" in r]
                print(f"   {q}/s: got {med([x['rps'] for x in l])} p50 {med([x['p50'] for x in l])} p99 {med([x['p99'] for x in l])} n={len(l)} catchup {med([r['catchup_s'] for r in rs if r['rate'] == q and 'catchup_s' in r])}", file=f)
install()
for rnd in range(1, a.rounds + 1):
    todo = [(v, q) for v in V for q in RATES]; random.shuffle(todo)
    for v, q in todo:
        if a.stop_at and time.time() > a.stop_at: log("time limit"); summary(); raise SystemExit
        one(v, q, rnd); summary()
log("ALL_DONE")
