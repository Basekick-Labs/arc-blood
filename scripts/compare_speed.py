#!/usr/bin/env python3
"""Compares the speed and memory of two Arc servers: Go Arc, and this port.

    python3 -B scripts/compare_speed.py GO_BINARY PORT_BINARY --short          one to three minutes; checks only that the script works
    python3 -B scripts/compare_speed.py GO_BINARY PORT_BINARY --out DIR        the measurement; needs a machine that does nothing else

Parts (--only start,write,import,query,s3): time of the start; line protocol and MessagePack with the write-ahead log off and
on; imports of CSV and Parquet; queries on local files and on S3 (SeaweedFS, scripts/fetch-seaweedfs.sh and fetch-httpfs.sh).

What makes it fair:
- Both servers get the same settings, all of them written down in SETTINGS, and nothing is left to a default that depends on
  the machine. Compaction and everything scheduled is off. The start of the output has the version of DuckDB in both.
- Every round runs each server twice (`go`, `port`, `go again`, `port again`), and every other round backwards. The servers
  never run at the same time. The difference between a server and itself is the noise; a smaller difference between the two
  servers is none.
- A time counts only when the server then has the right rows. Queries must give the same answer on both.
- Queries run on files that each server wrote itself, and once more with both on the files of Go Arc.
- The clients prepare all requests before the clock starts. Their own processor time is in the table: when it is near the time
  that the clients had, the clients were the limit and not the server.

Build Go Arc as for a release: CGO_ENABLED=1 go build -tags=duckdb_arrow -ldflags="-s -w" ./cmd/arc
Build the port with: blood build arc.main -o target/arc
"""
import argparse, contextlib, hashlib, http.client, json, multiprocessing, os, platform, random, re, resource, shutil, signal, socket, statistics, struct, subprocess, sys, tempfile, time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "conformance"))
import s3  # noqa: E402

TOKEN = "compare-speed-token-0123456789abcdef"
CPUS = os.cpu_count()
FORK = multiprocessing.get_context("fork")
HOUR_US = 3_600_000_000
BEGIN_US = 1_700_000_000_000_000 // HOUR_US * HOUR_US       # a whole hour
SETTINGS = {
    "telemetry.enabled": "false", "log.level": "warn", "log.format": "json", "auth.enabled": "true",
    "database.memory_limit": "8GB", "database.thread_count": str(CPUS), "database.max_connections": "16", "database.external_file_cache": "auto",
    "ingest.flush_workers": "16", "ingest.flush_queue_size": "64", "ingest.shard_count": "32", "ingest.max_buffer_size": "50000", "ingest.max_buffer_age_ms": "5000",
    "ingest.compression": "snappy", "ingest.use_dictionary": "false", "ingest.write_statistics": "true", "ingest.max_row_group_rows": "524288",
    "ingest.import_write_concurrency": "4", "ingest.max_import_size": "4GB", "server.max_payload_size": "4GB",
    "wal.sync_mode": "fdatasync", "wal.ack_mode": "durable",
    # The port does not have it, so Go Arc does without. No query here asks for the last minutes.
    "query.file_time_pruning": "false", "query.enable_s3_cache": "false",
    "compaction.enabled": "false", "backup.enabled": "false", "retention.enabled": "false", "continuous_query.enabled": "false", "audit_log.enabled": "false",
}


def log(*a): print(*a, flush=True)


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    """One process in a directory of its own. `with` stops it, by the process that it started and no other."""

    def __init__(self, binary, home, **more):
        self.home, self.port = Path(home), free_port()
        self.home.mkdir(parents=True, exist_ok=True)
        s3.give_extensions(self.home)
        named = {"ARC_" + k.upper().replace(".", "_"): v for k, v in SETTINGS.items()}
        self.env = {"PATH": "/usr/bin:/bin", "HOME": str(home), "TZ": "UTC", "LANG": "en_US.UTF-8", **named, "ARC_AUTH_BOOTSTRAP_TOKEN": TOKEN, "ARC_SERVER_HOST": "127.0.0.1", **more, "ARC_SERVER_PORT": str(self.port)}
        self.binary, self.status, self.usage = binary, None, None

    def __enter__(self):
        with open(self.home / "server.log", "ab") as out:
            began = time.perf_counter()
            self.process = subprocess.Popen([self.binary], cwd=self.home, env=self.env, stdin=subprocess.DEVNULL, stdout=out, stderr=out)
        try:
            while True:
                with contextlib.suppress(OSError, http.client.HTTPException):
                    if self.call("GET", "/ready", timeout=5)[0] == 200: break
                if self.ended(): raise SystemExit(f"{self.binary} ended at the start:\n{self.tail()}")
                if time.perf_counter() - began > 60: raise SystemExit(f"{self.binary} is not ready after 60 s:\n{self.tail()}")
                time.sleep(0.002)
        except BaseException:
            self.__exit__()
            raise
        self.started = time.perf_counter() - began
        return self

    def ended(self, options=os.WNOHANG):
        """Only wait4 gives the peak of the memory and the processor time of one child."""
        if self.status is None:
            pid, status, usage = os.wait4(self.process.pid, options)
            if pid: self.status, self.usage = status, usage
            if pid: self.process.returncode = os.waitstatus_to_exitcode(status)
        return self.status is not None

    def __exit__(self, *_):
        if self.ended(): return
        self.process.send_signal(signal.SIGTERM)
        end = time.monotonic() + 60
        while not self.ended() and time.monotonic() < end: time.sleep(0.01)
        if not self.ended():
            self.process.kill()
            self.ended(0)

    def tail(self, most=1500): return (self.home / "server.log").read_text(errors="replace")[-most if most else 0:]

    def peak_mb(self): return self.usage.ru_maxrss / (1 << 20 if platform.system() == "Darwin" else 1 << 10)

    def rss_mb(self): return int(subprocess.run(["ps", "-o", "rss=", "-p", str(self.process.pid)], capture_output=True, text=True).stdout or 0) / 1024

    def call(self, method, path, body=b"", headers={}, timeout=600):
        c = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        with contextlib.closing(c):
            c.request(method, path, body, {"authorization": "Bearer " + TOKEN, **headers})
            r = c.getresponse()
            return r.status, r.read()

    def must(self, *a, **k):
        status, body = self.call(*a, **k)
        if not 200 <= status < 300: raise SystemExit(f"{self.binary}: {a[0]} {a[1]}: {status} {body[:400]!r}\n{self.tail()}")
        return body

    def sql(self, sql, kind=""):
        return self.must("POST", "/api/v1/query" + kind, json.dumps({"sql": sql}).encode(), {"content-type": "application/json"})

    def rows(self, sql):
        answer = json.loads(self.sql(sql))
        if answer.get("success") is False: raise SystemExit(f"{self.binary}: {sql}: {answer}")
        return answer["data"]

    def flush(self): self.must("POST", "/api/v1/write/line-protocol/flush")


# --- writes

def columns(body, rows, step_us):
    """Values that repeat as real ones do. `usage` is a whole number of halves, so that its sums are exact in any order."""
    r = random.Random(body)
    first = BEGIN_US + body * rows * step_us
    return [(first + i * step_us, f"host-{r.randrange(200):03}", f"eu-west-{i % 4}", r.randrange(200) / 2, r.randrange(1000), f"value number {r.randrange(10000)}") for i in range(rows)]


def line_protocol(rows):
    return "\n".join(f'cpu,host={h},region={g} usage={u},idle={d}i,note="{n}" {t * 1000}' for t, h, g, u, d, n in rows).encode()


def message_pack(rows):
    text = lambda s: (b"\xd9" + bytes([len(s)]) if len(s) > 31 else bytes([0xa0 | len(s)])) + s.encode()
    of = [lambda t: b"\xd3" + struct.pack(">q", t), text, text, lambda u: b"\xcb" + struct.pack(">d", u), lambda d: b"\xd3" + struct.pack(">q", d), text]
    parts = [text(name) + b"\xdd" + struct.pack(">I", len(rows)) + b"".join(map(f, column)) for name, f, column in zip(("time", "host", "region", "usage", "idle", "note"), of, zip(*rows))]
    return b"\x82" + text("m") + text("cpu") + text("columns") + bytes([0x80 | len(parts)]) + b"".join(parts)


FORMATS = {"line protocol": ("/api/v1/write/line-protocol", "text/plain", line_protocol), "MessagePack": ("/api/v1/write/msgpack", "application/msgpack", message_pack)}


def answer_of(sock, rest):
    """The status, and what came after the answer."""
    while b"\r\n\r\n" not in rest:
        got = sock.recv(65536)
        if not got: raise OSError("the server closed the connection")
        rest += got
    head, rest = rest.split(b"\r\n\r\n", 1)
    length = int((re.search(rb"(?i)\r\ncontent-length: *(\d+)", head) or [0, 0])[1])
    while len(rest) < length:
        got = sock.recv(65536)
        if not got: raise OSError("the server closed the connection")
        rest += got
    return int(head.split(b" ", 2)[1]), rest[length:]


def writer(port, requests, mine, start, results):
    """One client: sends the requests with the numbers `mine` over one connection. A 503 is sent again, as a real client would."""
    try:
        sock, rest, times, again = socket.create_connection(("127.0.0.1", port), timeout=120), b"", [], 0
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        start.wait()
        used = time.process_time()
        for n in mine:
            began = time.perf_counter()
            while True:
                sock.sendall(requests[n % len(requests)])
                status, rest = answer_of(sock, rest)
                if status != 503: break
                again += 1
                time.sleep(0.02)
            if not 200 <= status < 300: raise OSError(f"status {status}")
            times.append(time.perf_counter() - began)
        results.put((times, again, time.process_time() - used, None))
    except Exception as e:
        start.abort()
        results.put(([], 0, 0, f"{type(e).__name__}: {e}"))


class Load:
    def __init__(self, kind, bodies, rows, hours):
        path, content, make = FORMATS[kind]
        made = [columns(b, rows, hours * HOUR_US // (bodies * rows)) for b in range(bodies)]
        self.kind, self.rows, self.sums = kind, rows, [sum(r[4] for r in m) for m in made]
        self.requests = []
        for m in made:
            b = make(m)
            self.requests.append(f"POST {path} HTTP/1.1\r\nhost: x\r\nauthorization: Bearer {TOKEN}\r\nx-arc-database: bench\r\ncontent-type: {content}\r\ncontent-length: {len(b)}\r\n\r\n".encode() + b)

    def send(self, server, count, clients):
        start, results = FORK.Barrier(clients + 1), FORK.Queue()
        crew = [FORK.Process(target=writer, args=(server.port, self.requests, range(k, count, clients), start, results)) for k in range(clients)]
        [p.start() for p in crew]
        with contextlib.suppress(Exception): start.wait(60)
        began = time.perf_counter()
        done = [results.get(timeout=900) for _ in crew]
        acknowledged = time.perf_counter() - began
        [p.join() for p in crew]
        bad = [d[3] for d in done if d[3]]
        if bad: raise SystemExit(f"{server.binary}: {self.kind}: {bad[0]}\n{server.tail()}")
        server.flush()
        want = [count * self.rows, sum(self.sums[n % len(self.sums)] for n in range(count))]
        # A flush can answer before rows that were already on their way to a file can be read. So ask until all are there.
        while True:
            got = [int(x) for x in server.rows("SELECT count(*), coalesce(sum(idle), 0)::BIGINT FROM bench.cpu")[0]]
            stored = time.perf_counter() - began
            if got == want: break
            if got[0] > want[0] or stored > acknowledged + 60: raise SystemExit(f"{server.binary}: {self.kind}: has count and sum {got}, not {want}")
            time.sleep(0.01)
        times = sorted(t for d in done for t in d[0])
        return {"rows/s until acknowledged": want[0] / acknowledged, "rows/s until a query sees them": want[0] / stored, "request p50 ms": times[len(times) // 2] * 1000, "request p99 ms": times[len(times) * 99 // 100] * 1000,
                "sent again after 503": sum(d[1] for d in done), "clients' processor share %": 100 * sum(d[2] for d in done) / (acknowledged * clients)}


def part_write(o, run):
    for kind in FORMATS:
        load = Load(kind, o.bodies, o.rows, 1)
        log(f"  {kind}: {o.requests} requests of {o.rows} rows, {sum(map(len, load.requests)) / len(load.requests) / 1e3:.0f} KB each, {o.clients} clients")
        for wal in ("off", "on"):
            def one(name, binary, home):
                with Server(binary, home, ARC_WAL_ENABLED=str(wal == "on").lower()) as server:
                    empty = server.rss_mb()
                    out = load.send(server, o.requests, o.clients)
                    time.sleep(o.settle)
                    out |= {"memory at the start MB": empty, "memory afterwards MB": server.rss_mb()}
                return out | {"memory peak MB": server.peak_mb(), "processor time s": server.usage.ru_utime + server.usage.ru_stime}
            run(f"{kind}, log {wal}", one)


# --- imports

def part_import(o, run):
    cli = ROOT / "target/duckdb-cli"
    if not cli.exists(): raise SystemExit("imports need DuckDB's command line: run scripts/fetch-duckdb-cli.sh")
    half = f"SELECT make_timestamp({BEGIN_US} + i * 1000) AS time, 'host-' || (i * 7919 % 200) AS host, 'r' || (i % 7) AS region, i AS seq, (hash(i) % 20000) / 2 AS a, (hash(i + 1) % 20000) / 2 AS b, (hash(i + 2) % 1000)::BIGINT AS c, 'value number ' || (hash(i) % 10000) AS note, i % 3 = 0 AS ok FROM range({o.import_rows}) t(i)"
    for kind in ("csv", "parquet"):
        path = Path(o.dir) / f"import.{kind}"
        how = "FORMAT csv, HEADER" if kind == "csv" else "FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880"
        select = half.replace("make_timestamp(", "(", 1) if kind == "csv" else half
        subprocess.run([cli, "-c", f"SET preserve_insertion_order = true; COPY ({select}) TO '{path}' ({how})"], check=True, capture_output=True)
        edge = "----compare" + hashlib.md5(kind.encode()).hexdigest()
        body = f'--{edge}\r\nContent-Disposition: form-data; name="file"; filename="import.{kind}"\r\nContent-Type: application/octet-stream\r\n\r\n'.encode() + path.read_bytes() + f"\r\n--{edge}--\r\n".encode()
        log(f"  {kind}: {o.import_rows} rows, {len(body) / 1e6:.0f} MB")
        want = [o.import_rows, o.import_rows * (o.import_rows - 1) // 2]

        def one(name, binary, home):
            with Server(binary, home) as server:
                began = time.perf_counter()
                server.must("POST", f"/api/v1/import/{kind}?measurement=cpu" + ("&time_format=epoch_us" if kind == "csv" else ""), body, {"content-type": "multipart/form-data; boundary=" + edge, "x-arc-database": "bench"})
                took = time.perf_counter() - began
                got = server.rows("SELECT count(*), sum(seq)::BIGINT FROM bench.cpu")[0]
                if [int(x) for x in got] != want: raise SystemExit(f"{binary}: import of {kind}: has count and sum {got}, not {want}")
            return {"rows/s": o.import_rows / took, "seconds": took, "memory peak MB": server.peak_mb(), "processor time s": server.usage.ru_utime + server.usage.ru_stime}
        run(f"import {kind}", one)
        path.unlink()


# --- queries

def at(hour, minute=0): return time.strftime("'%Y-%m-%d %H:%M:%S'", time.gmtime(BEGIN_US // 1_000_000 + hour * 3600 + minute * 60))


# Every range has both ends. Without the later one, Go Arc looks at each hour until today, and these rows are years old: a time that
# says something about the age of the rows only.
QUERIES = {
    "count and sum of all": ("", "SELECT count(*), sum(idle)::BIGINT FROM bench.cpu"),
    "groups by host": ("", "SELECT host, count(*), avg(usage), max(idle) FROM bench.cpu GROUP BY host ORDER BY host"),
    "one hour by minute": ("", f"SELECT date_trunc('minute', time) AS m, avg(usage), max(idle) FROM bench.cpu WHERE time >= {at(3)} AND time < {at(4)} GROUP BY m ORDER BY m"),
    "one host for ten minutes": ("", f"SELECT time, usage, idle FROM bench.cpu WHERE host = 'host-017' AND time >= {at(5, 10)} AND time < {at(5, 20)} ORDER BY time, usage, idle"),
    "highest 100": ("", "SELECT time, host, usage, idle, note FROM bench.cpu ORDER BY usage DESC, idle DESC, time, host, note LIMIT 100"),
    "100,000 rows as JSON": ("", f"SELECT time, host, region, usage, idle, note FROM bench.cpu WHERE time >= {at(6)} AND time < {at(12)} ORDER BY time, host, region, usage, idle, note LIMIT 100000"),
    "100,000 rows as Arrow": ("/arrow", f"SELECT time, host, region, usage, idle, note FROM bench.cpu WHERE time >= {at(6)} AND time < {at(12)} ORDER BY time, host, region, usage, idle, note LIMIT 100000"),
}


def asker(port, count, start, results):
    try:
        server = Server.__new__(Server)
        server.port, server.binary, server.home = port, "", Path(".")
        start.wait()
        names = [q for q in QUERIES if "100,000" not in q]
        for n in range(count): server.sql(QUERIES[names[n % len(names)]][1])
        results.put(None)
    except BaseException as e:
        start.abort()
        results.put(f"{type(e).__name__}: {e}")


def ask_all(o, server, answers, whose):
    out = {"first query ms": None}
    for name, (kind, sql) in QUERIES.items():
        times = []
        for n in range(o.repeats + 1):
            began = time.perf_counter()
            body = server.sql(sql, kind)
            times.append((time.perf_counter() - began) * 1000)
            if out["first query ms"] is None: out["first query ms"] = times[0]
        if not kind:                                # the bytes of Arrow depend on the sizes of its batches
            data = json.dumps(json.loads(body)["data"]).encode()
            digest = (len(json.loads(body)["data"]), hashlib.sha256(data).hexdigest()[:16])
            if answers.setdefault(name, digest) != digest: raise SystemExit(f"{whose}: another answer to: {name}: {digest}, before {answers[name]}: {data[:300]}")
        out[name + " ms"] = statistics.median(times[1:])
    start, results = FORK.Barrier(o.clients + 1), FORK.Queue()
    crew = [FORK.Process(target=asker, args=(server.port, o.repeats * 5, start, results)) for _ in range(o.clients)]
    [p.start() for p in crew]
    with contextlib.suppress(Exception): start.wait(60)
    began = time.perf_counter()
    bad = [b for b in [results.get(timeout=900) for _ in crew] if b]
    took = time.perf_counter() - began
    [p.join() for p in crew]
    if bad: raise SystemExit(f"{whose}: {bad[0]}")
    return out | {f"queries/s of {o.clients} clients": o.clients * o.repeats * 5 / took}


def clone(source, target):
    """A copy that shares its blocks where the file system can do that, so that no copy is being written while we measure."""
    target.parent.mkdir(parents=True, exist_ok=True)
    how = ["cp", "-c", "-R"] if platform.system() == "Darwin" else ["cp", "-a", "--reflink=auto"]
    subprocess.run([*how, source, target], check=True)


def files_of(o):
    """Twelve hours of rows, written by each server with MessagePack. The same for the parts query, s3 and start."""
    if not hasattr(o, "stored"):
        load, o.stored = Load("MessagePack", o.bodies, o.rows, 12), {}
        for name, binary in o.binaries.items():
            home = Path(o.dir) / f"stored-{name}"
            with Server(binary, home) as server: load.send(server, o.requests, o.clients)
            files = [f for f in (home / "data/arc/bench/cpu").rglob("*.parquet")]
            log(f"  files of {name}: {len(files)} with {o.requests * o.rows} rows, {sum(f.stat().st_size for f in files) / 1e6:.0f} MB")
            o.stored[name] = home / "data/arc"
    return o.stored


def part_query(o, run):
    stored, answers = files_of(o), {}
    for title, of in (("queries, each on its own files", lambda name: name), ("queries, both on the files of Go", lambda name: "go")):
        def one(name, binary, home):
            clone(stored[of(name.split()[0])], home / "data/arc")
            with Server(binary, home) as server: out = ask_all(o, server, answers, binary)
            return out | {"memory peak MB": server.peak_mb(), "processor time s": server.usage.ru_utime + server.usage.ru_stime}
        run(title, one)


def part_s3(o, run):
    stored, answers, buckets = files_of(o), {}, {}
    for name, files in stored.items():
        buckets[name] = s3.Bucket(free_port, "arc")
        for f in files.rglob("*.parquet"): buckets[name].call("PUT", f"arc/{f.relative_to(files)}", f.read_bytes())
    for title, of in (("queries on S3, each on its own files", lambda name: name), ("queries on S3, both on the files of Go", lambda name: "go")):
        def one(name, binary, home):
            with Server(binary, home, **buckets[of(name.split()[0])].env) as server: out = ask_all(o, server, answers, binary)
            s3.keep_extensions(home)
            return out | {"memory peak MB": server.peak_mb(), "processor time s": server.usage.ru_utime + server.usage.ru_stime}
        run(title, one)


def part_start(o, run):
    stored = files_of(o)
    for title, full in (("start with an empty directory", False), ("start with files", True)):
        def one(name, binary, home):
            if full: clone(stored[name.split()[0]], home / "data/arc")
            with Server(binary, home) as first: ready = first.started
            # The second start finds its database and its settings.
            with Server(binary, home) as server:
                time.sleep(o.settle)
                out = {"first start ms": ready * 1000, "second start ms": server.started * 1000, "memory MB": server.rss_mb()}
                began = time.perf_counter()
            return out | {"stop ms": (time.perf_counter() - began) * 1000}
        run(title, one)


# --- rounds and the report

HIGHER = re.compile(r"/s\b")


def report(results, rounds, out, short):
    lines = ["| | Go | port | port to Go | noise | |", "|---|---|---|---|---|---|"]
    show = lambda v: f"{v:,.0f}" if abs(v) >= 100 else f"{v:.3g}"
    for title, runs in results.items():
        lines.append(f"| **{title}** | | | | | |")
        for metric in runs["go"][0]:
            one = {n: [r[metric] for r in rs] for n, rs in runs.items()}
            mid = {n: statistics.median(v) for n, v in one.items()}
            both = {n: one[n] + one[n + " again"] for n in ("go", "port")}
            go, port = (statistics.median(both[n]) for n in ("go", "port"))
            cell = lambda n, m: f"{show(m)} ({show(min(both[n]))} to {show(max(both[n]))})"
            if not go or not port:
                lines.append(f"| {metric} | {cell('go', go)} | {cell('port', port)} | | | |")
                continue
            noise = max(max(mid[n], mid[n + " again"]) / (min(mid[n], mid[n + " again"]) or 1) for n in ("go", "port")) - 1
            apart = max(go, port) / min(go, port) - 1
            # Clear only when it is larger than the noise and no run of one server is as good as the worst of the other.
            clear = apart > noise and (min(both["go"]) > max(both["port"]) or min(both["port"]) > max(both["go"]))
            better = "port" if (port > go) == bool(HIGHER.search(metric)) else "Go"
            verdict = "" if short or "share" in metric else f"{better} better" if clear else "no clear difference"
            lines.append(f"| {metric} | {cell('go', go)} | {cell('port', port)} | {port / go:.2f} | {noise * 100:.0f} % | {verdict} |")
    text = "\n".join(lines)
    log("\n" + text)
    if out:
        Path(out).mkdir(parents=True, exist_ok=True)
        (Path(out) / "speed.md").write_text(text + "\n")
        (Path(out) / "speed.json").write_text(json.dumps({"short": short, "rounds": rounds, "settings": SETTINGS, "results": results}, indent=1))


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("go")
    a.add_argument("port")
    a.add_argument("--short", action="store_true", help="little data and one round: checks only the script")
    a.add_argument("--only", default="start,write,import,query,s3")
    a.add_argument("--rounds", type=int, default=5)
    a.add_argument("--clients", type=int, default=8)
    a.add_argument("--out", help="a directory for speed.md and speed.json")
    a.add_argument("--busy", action="store_true", help="measure although the machine has other work")
    o = a.parse_args()
    o.binaries = {"go": os.path.abspath(o.go), "port": os.path.abspath(o.port)}
    o.bodies, o.rows, o.requests, o.import_rows, o.repeats, o.settle = (20, 2000, 60, 200_000, 2, 0.2) if o.short else (200, 5000, 4000, 10_000_000, 9, 5)
    if o.short: o.rounds, o.clients = 1, 4
    parts = o.only.split(",")
    if set(parts) - {"start", "write", "import", "query", "s3"}: a.error("--only takes start, write, import, query and s3")
    load = os.getloadavg()[0]
    if o.short: log("SHORT MODE: this checks only the script. Its numbers say nothing about the servers.")
    elif load > CPUS / 8 and not o.busy: raise SystemExit(f"The load of this machine is {load:.1f}. Measure when it does nothing else, or say --busy.")
    log(f"{platform.platform()}, {CPUS} CPUs, load {load:.1f}, {o.rounds} rounds")
    results = {}
    with tempfile.TemporaryDirectory(prefix="arc-speed-", dir=os.environ.get("TMPDIR")) as o.dir:
        for name, binary in o.binaries.items():
            with Server(binary, Path(o.dir) / f"version-{name}") as server:
                log(f"{name}: {hashlib.sha256(Path(binary).read_bytes()).hexdigest()[:16]}, {os.path.getsize(binary) / 1e6:.0f} MB, DuckDB {server.rows('SELECT version()')[0][0]}")
                for line in server.tail(None).splitlines():     # a setting that one of them does not take is no longer the same for both
                    if any(k in line for k in SETTINGS): log(f"  {name} says about a setting: {line[:400]}")

        def run(title, one):
            order, runs = ["go", "port", "go again", "port again"], {}
            for n in range(o.rounds):
                for name in order if n % 2 == 0 else order[::-1]:
                    home = Path(o.dir) / "run"
                    got = one(name, o.binaries[name.split()[0]], home)
                    shutil.rmtree(home)
                    runs.setdefault(name, []).append(got | {})
                log(f"  {title}: round {n + 1} of {o.rounds}, load {os.getloadavg()[0]:.1f}")
            results[title] = {n: runs[n] for n in order}

        for part in parts:
            log(part)
            {"start": part_start, "write": part_write, "import": part_import, "query": part_query, "s3": part_s3}[part](o, run)
    report(results, o.rounds, o.out, o.short)
    if o.short: log("\nSHORT MODE: this checked only the script. Its numbers say nothing about the servers.")


if __name__ == "__main__": main()
