#!/usr/bin/env python3
"""Compare the bookcatalog-nd service with no recorder, eBPF, and fuselog.

Runs the container alone, without XDN, with its state on tmpfs. Needs root.
  sequential: one request, then one capture, as XDN does at low load
  parallel:   closed loop with captures drained every 2 ms
"""
import http.client, os, shutil, signal, socket, sqlite3, statistics, struct, subprocess, sys, tempfile, threading, time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
EBPF = REPO / "experiments/eBPF"
IMAGE = "fadhilkurnia/xdn-bookcatalog-nd"
PORT = 8099
BODY = '{"author": "abc", "title": "xyz"}'
MODES = ["none", "ebpf", "ebpf-no-lock-order", "fuselog", "fuselog-writeback"]


def receive(sock, count):
    data = b""
    while len(data) < count:
        part = sock.recv(count - len(data))
        if not part:
            raise RuntimeError("recorder closed its socket")
        data += part
    return data


class Service:
    def __init__(self, mode):
        self.mode = mode
        self.root = Path(tempfile.mkdtemp(prefix="recbench", dir="/dev/shm"))
        self.data, self.backup, self.path = self.root / "data", self.root / "backup", self.root / "sock"
        self.data.mkdir(); self.backup.mkdir()
        self.proc = self.sock = None
        if mode.startswith("ebpf"):
            flags = ["--no-lock-order"] if mode.endswith("no-lock-order") else []
            self.proc = subprocess.Popen([EBPF / "statediff_vfs", *flags, "--socket", self.path, self.data],
                                         stdout=open("/tmp/ebpf.log", "w"), stderr=subprocess.STDOUT)
        elif mode.startswith("fuselog"):
            env = {**os.environ, "FUSELOG_SOCKET_FILE": str(self.path), "FUSELOG_COMPRESSION": "true",
                   "WRITE_COALESCING": "false", "FUSELOG_WRITEBACK_CACHE": "1" if mode.endswith("writeback") else "0"}
            subprocess.run([REPO / "bin/fuselog", "-o", "allow_other", self.data], env=env, check=True)
        if mode != "none":
            for attempt in range(300):
                try:
                    self.sock = socket.socket(socket.AF_UNIX); self.sock.connect(str(self.path)); break
                except OSError:
                    time.sleep(0.1)
            else:
                raise RuntimeError(f"{mode} did not start:\n" + Path("/tmp/ebpf.log").read_text()[-2000:])
        subprocess.run(["docker", "rm", "-f", "recbench"], capture_output=True)
        subprocess.run(["docker", "run", "-d", "--name", "recbench", "-p", f"{PORT}:80", "-e", "ENABLE_WAL=true",
                        "-v", f"{self.data}:/app/data", IMAGE], check=True, capture_output=True)
        for attempt in range(100):
            try:
                self.post(http.client.HTTPConnection("127.0.0.1", PORT, timeout=5)); break
            except OSError:
                time.sleep(0.1)

    def post(self, conn):
        conn.request("POST", "/api/books", BODY, {"Content-Type": "application/json"})
        response = conn.getresponse(); response.read()
        if response.status != 200:
            raise RuntimeError(f"HTTP {response.status}")

    def capture(self):
        self.sock.sendall(b"g")
        size = struct.unpack("<Q", receive(self.sock, 8))[0]
        if size == 2 ** 64 - 1:
            raise RuntimeError("capture failed")
        return receive(self.sock, size)

    def apply(self, payload):
        if not payload:
            return
        diff = self.root / "diff"; diff.write_bytes(payload)
        if self.mode.startswith("ebpf"):
            cmd, env = [EBPF / "statediff_apply_vfs", diff, self.backup], None
        else:
            cmd, env = [REPO / "bin/fuselog-apply", f"{self.backup}/"], {**os.environ, "FUSELOG_STATEDIFF_FILE": str(diff)}
        result = subprocess.run(cmd, env=env, capture_output=True, text=True)
        if result.returncode:
            raise RuntimeError(f"apply failed: {result.stderr[-500:]}")

    def close(self):
        subprocess.run(["docker", "rm", "-f", "recbench"], capture_output=True)
        if self.sock: self.sock.close()
        if self.proc: self.proc.send_signal(signal.SIGINT); self.proc.wait(20)
        if self.mode.startswith("fuselog"): subprocess.run(["umount", "-l", self.data])
        shutil.rmtree(self.root, ignore_errors=True)


def rows(directory):
    with tempfile.TemporaryDirectory() as copy:
        for name in ("data.db", "data.db-wal"):
            if (directory / name).exists(): shutil.copy(directory / name, copy)
        return sqlite3.connect(f"{copy}/data.db").execute("select count(*) from books").fetchone()[0]


def sequential(service, seconds):
    conn = http.client.HTTPConnection("127.0.0.1", PORT, timeout=20)
    diffs, latency, capture = [service.capture()] if service.sock else [], [], []
    warm, end = time.time() + 1, time.time() + 1 + seconds
    while (now := time.time()) < end:
        start = time.perf_counter(); service.post(conn); done = time.perf_counter()
        if service.sock: diffs.append(service.capture())
        if now > warm:
            latency.append((done - start) * 1000); capture.append((time.perf_counter() - done) * 1000)
    complete = ""
    if service.sock:
        for diff in diffs: service.apply(diff)
        complete = f"{rows(service.backup)}/{rows(service.data)}"
    return statistics.median(latency), statistics.quantiles(latency, n=100)[98], statistics.median(capture) if service.sock else 0, complete


def parallel(service, clients, seconds):
    stop = threading.Event()
    def drain():
        while not stop.is_set(): service.capture(); time.sleep(0.002)
    thread = threading.Thread(target=drain) if service.sock else None
    if thread: thread.start()
    out = subprocess.run(["/tmp/closed_loop", f"http://127.0.0.1:{PORT}/api/books", str(clients), str(seconds)],
                         capture_output=True, text=True).stdout.strip()
    stop.set()
    if thread: thread.join()
    return out


rounds = int(sys.argv[1])
modes = sys.argv[2].split(",") if len(sys.argv) > 2 else MODES
print(os.uname().release, flush=True)
for number in range(rounds):
    for mode in modes[number % len(modes):] + modes[:number % len(modes)]:
        service = None
        try:
            service = Service(mode)
            p50, p99, capture, complete = sequential(service, 4)
            print(f"RESULT round={number + 1} {mode:19s} seq p50={p50:.3f} p99={p99:.3f} capture_p50={capture:.3f} rows_on_backup={complete or '-'}", flush=True)
            for clients in (4, 32):
                print(f"RESULT round={number + 1} {mode:19s} {parallel(service, clients, 5)}", flush=True)
        except Exception as error:
            print(f"RESULT round={number + 1} {mode} ERROR {error}", flush=True)
        finally:
            if service: service.close()
