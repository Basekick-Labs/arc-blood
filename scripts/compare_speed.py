#!/usr/bin/env python3
"""Compares the speed and memory of two Arc servers: Go Arc, and this port.

    python3 -B scripts/compare_speed.py GO_BINARY PORT_BINARY --short          a few minutes; checks only that the script works
    python3 -B scripts/compare_speed.py GO_BINARY PORT_BINARY --out DIR        the measurement; needs a machine that does nothing else

Parts (see --only): time of the start; line protocol and MessagePack with the write-ahead log off and
on; imports of CSV and Parquet; queries on local files and on S3 (SeaweedFS, scripts/fetch-seaweedfs.sh and fetch-httpfs.sh).

What makes it fair:
- Both servers get the same settings, all of them in SETTINGS. Compaction and everything scheduled is off.
- Every round runs each server twice (`go`, `port`, `go again`, `port again`), and every other round backwards, never two at the
  same time. The difference between a server and itself is the noise; a smaller one between the two servers is none.
- A time counts only when the server then has the right rows, in every column. Queries must give the right answer each time.
- Both servers query the files of Go Arc. The parts `query-own` and `s3-own` give each the files that it wrote itself.
- The first request with the token, which both servers check slowly on purpose, is made before the clock starts.
- The clients prepare all requests before the clock starts. A warning says when their own processor time could be the limit.

What is not the same, and has to be said with the results:
- With the log off, "accepted" means only that the rows are in memory. "Until a query sees them" is the number that counts.
- `ingest.max_buffered_bytes` is the same number, but a row counts for more in the port, so Go Arc keeps up to twice the rows in
  memory before it answers 503. When there were 503s, memory and "accepted" cannot be compared directly.
- The port keeps a quarter of `ingest.flush_workers` for buffers that are old, and 512 MB of DuckDB's memory for imports. It
  ignores `ingest.shard_count`, and it reads a Parquet import with one thread of DuckDB.
- On S3, Go Arc lets DuckDB fetch ahead in all files, and the port lets it trust its cache for files that never change.
- A query on old rows without an end in time takes long in Go Arc, which makes a path for each hour until tomorrow and looks for
  each on the disk. Dashboards ask like that, so there is one, but by itself: it says something about the age of the rows.
- The store for S3 runs on the same machine: no delay as on a real one, and it shares the processors.
- Memory is what the system charges the process for (macOS: physical footprint), so a large program file does not count.

Build Go Arc as for a release: CGO_ENABLED=1 go build -tags=duckdb_arrow -ldflags="-s -w" -o arc-go ./cmd/arc

Build the port with: blood build arc.main -o target/arc
"""
import argparse, contextlib, ctypes, hashlib, http.client, json, multiprocessing, os, platform, random, re, shutil, signal, socket, statistics, struct, subprocess, sys, tempfile, time
from pathlib import Path

if sys.version_info < (3, 12): sys.exit("This needs Python 3.12 or later.")
ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "conformance"))
import formats, s3  # noqa: E402

TOKEN = "compare-speed-token-0123456789abcdef"
CPUS = os.cpu_count()
FORK = multiprocessing.get_context("fork")
HOUR_US = 3_600_000_000
BEGIN_US = 1_700_000_000_000_000 // HOUR_US * HOUR_US       # a whole hour
SETTINGS = {
    "telemetry.enabled": "false", "log.level": "warn", "log.format": "json", "auth.enabled": "true",
    "database.memory_limit": "8GB", "database.thread_count": str(CPUS), "database.max_connections": "16", "database.external_file_cache": "auto",
    "ingest.flush_workers": "16", "ingest.flush_queue_size": "64", "ingest.shard_count": "32", "ingest.max_buffer_size": "50000", "ingest.max_buffer_age_ms": "5000",
    # Without a limit, a server that accepts rows faster than it stores them only fills its memory.
    "ingest.max_buffered_bytes": "2GB", "ingest.write_admission_wait_ms": "1000",
    "ingest.compression": "snappy", "ingest.use_dictionary": "false", "ingest.write_statistics": "true", "ingest.data_page_version": "1.0", "ingest.max_row_group_rows": "524288",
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
        if "ARC_STORAGE_BACKEND" in more: s3.give_extensions(self.home)
        named = {"ARC_" + k.upper().replace(".", "_"): v for k, v in SETTINGS.items()}
        self.env = {"PATH": "/usr/bin:/bin", "HOME": str(home), "TZ": "UTC", "LANG": "en_US.UTF-8", **named, "ARC_AUTH_BOOTSTRAP_TOKEN": TOKEN, "ARC_SERVER_HOST": "127.0.0.1", **more, "ARC_SERVER_PORT": str(self.port)}
        self.binary = binary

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
            self.started = time.perf_counter() - began
            self.sql("SELECT 1")                    # the token is checked, and known from here on
        except BaseException:
            self.__exit__()
            raise
        return self

    def ended(self): return self.process.poll() is not None

    def __exit__(self, kind=None, *_):
        try:
            if not self.ended(): self.process.send_signal(signal.SIGTERM)
            end = time.monotonic() + 60
            while not self.ended() and time.monotonic() < end: time.sleep(0.001)
        finally:
            killed = not self.ended()
            if killed:
                self.process.kill()
                self.process.wait()
        if kind is None and (killed or self.process.returncode): raise SystemExit(f"{self.binary} did not stop well: {'killed after 60 s' if killed else self.process.returncode}\n{self.tail()}")

    def tail(self, most=1500): return (self.home / "server.log").read_text(errors="replace")[-most if most else 0:]

    def uses(self):
        """Memory now and at most, in MB, and the processor time so far in seconds. Memory is what the system charges the process for."""
        pid = self.process.pid
        if platform.system() == "Darwin":
            lib, room, base = ctypes.CDLL(None), (ctypes.c_uint64 * 64)(), (ctypes.c_uint32 * 2)()
            # rusage_info_v4: 16 bytes of id, then numbers of 8 bytes. The times are in ticks.
            if lib.proc_pid_rusage(pid, 4, ctypes.byref(room)) or lib.mach_timebase_info(ctypes.byref(base)): raise SystemExit("proc_pid_rusage failed")
            return room[2 + 7] / (1 << 20), room[2 + 28] / (1 << 20), (room[2] + room[3]) * base[0] / base[1] / 1e9
        status, stat = Path(f"/proc/{pid}/status").read_text(), Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        anon, peak = (int(re.search(rf"{k}:\s+(\d+)", status)[1]) / 1024 for k in ("RssAnon", "VmHWM"))
        return anon, peak, (int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK")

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

    def check(self, sql, want, what):
        got = [int(x) if isinstance(x, (int, float)) or re.fullmatch(r"-?\d+", x) else x for x in self.rows(sql)[0]]
        if got != want: raise SystemExit(f"{self.binary}: {what}: has {got}, not {want}")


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


def writer(port, requests, me, clients, count, seconds, start, results):
    """One client: sends every `clients`-th request over one connection, `count` in all or for `seconds`. A 503 is sent again."""
    try:
        sock, rest, times, again, n = socket.create_connection(("127.0.0.1", port), timeout=120), b"", [], 0, me
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        start.wait()
        used, end = time.process_time(), time.perf_counter() + seconds
        while n < count if count else time.perf_counter() < end:
            began = time.perf_counter()
            while True:
                sock.sendall(requests[n % len(requests)])
                status, rest = answer_of(sock, rest)
                if status != 503: break
                again += 1
                time.sleep(0.02)
            if not 200 <= status < 300: raise OSError(f"status {status}")
            times.append(time.perf_counter() - began)
            n += clients
        results.put((times, again, time.process_time() - used, None, me))
    except Exception as e:
        start.abort()
        results.put(([], 0, 0, f"{type(e).__name__}: {e}"))


def together(target, count, args, server):
    """Starts the clients, and the clock when all are ready. Their results, and how long they took."""
    start, results = FORK.Barrier(count + 1), FORK.Queue()
    crew = [FORK.Process(target=target, args=(server.port, *args(k), start, results), daemon=True) for k in range(count)]
    [p.start() for p in crew]
    with contextlib.suppress(Exception): start.wait(60)
    began = time.perf_counter()
    done = [results.get(timeout=900) for _ in crew]
    took = time.perf_counter() - began
    [p.join() for p in crew]
    bad = sorted((d[3] for d in done if d[3]), key=lambda e: "BrokenBarrier" in e)
    if bad: raise SystemExit(f"{server.binary}: {bad[0]}\n{server.tail()}")
    share = sum(d[2] for d in done) / took
    if share > count / 2: log(f"    WARNING: the clients worked {100 * share / count:.0f} % of the time, so they may be the limit")
    return done, began, took


# Every column takes part, each in a sum with one that differs from row to row, so that values in the wrong row are found too.
SUMS = f"""count(*), sum(idle)::BIGINT, sum(usage * 2 * idle)::BIGINT, sum(substr(host, 6)::INT * idle)::BIGINT, sum(substr(region, 9)::INT * idle)::BIGINT,
    sum(substr(note, 14)::INT * idle)::BIGINT, sum(((epoch_us(time) - {BEGIN_US}) // 1000000) * idle)::BIGINT, sum((epoch_us(time) % 1000000) * idle)::BIGINT"""


def sums_of(rows):
    return [len(rows), sum(r[4] for r in rows), sum(int(r[3] * 2) * r[4] for r in rows), sum(int(r[1][5:]) * r[4] for r in rows), sum(int(r[2][8:]) * r[4] for r in rows),
            sum(int(r[5][13:]) * r[4] for r in rows), sum((r[0] - BEGIN_US) // 1_000_000 * r[4] for r in rows), sum(r[0] % 1_000_000 * r[4] for r in rows)]


class Load:
    def __init__(self, kind, bodies, rows, hours):
        path, content, make = FORMATS[kind]
        self.kind, self.rows, self.sums, self.requests = kind, rows, [], []
        for n in range(bodies):
            made = columns(n, rows, hours * HOUR_US // (bodies * rows))
            b = make(made)
            self.sums.append(sums_of(made))
            self.requests.append(f"POST {path} HTTP/1.1\r\nhost: x\r\nauthorization: Bearer {TOKEN}\r\nx-arc-database: bench\r\ncontent-type: {content}\r\ncontent-length: {len(b)}\r\n\r\n".encode() + b)

    def send(self, server, clients, count=0, seconds=0):
        done, began, accepted = together(writer, clients, lambda k: (self.requests, k, clients, count, seconds), server)
        sent = [d[4] + clients * i for d in done for i in range(len(d[0]))]
        rows = len(sent) * self.rows
        server.must("POST", "/api/v1/write/line-protocol/flush", timeout=300)
        # The flush of Go Arc can answer before rows that were already on their way to a file can be read. So ask until all are there.
        while True:
            there = int(server.rows("SELECT count(*) FROM bench.cpu")[0][0])
            stored = time.perf_counter() - began
            if there == rows: break
            if there > rows or stored > accepted + 300: raise SystemExit(f"{server.binary}: {self.kind}: has {there} rows, not {rows}")
            time.sleep(0.1)
        _, peak, busy = server.uses()                                           # before the check, which costs much itself
        server.check(f"SELECT {SUMS} FROM bench.cpu", [sum(self.sums[n % len(self.sums)][k] for n in sent) for k in range(8)], self.kind)
        times = sorted(t for d in done for t in d[0])
        return {"rows/s until a query sees them": rows / stored, "rows/s accepted": rows / accepted, "request p50 ms": times[len(times) // 2] * 1000, "request p99 ms": times[len(times) * 99 // 100] * 1000, "sent again after 503": sum(d[1] for d in done), "memory peak MB": peak, "processor time for a million rows s": busy / (rows / 1e6)}


def part_write(o, run):
    for kind in FORMATS:
        load = Load(kind, o.bodies, o.rows, 1)
        log(f"  {kind}: {o.clients} clients for {o.seconds} s, {o.rows} rows and {sum(map(len, load.requests)) / len(load.requests) / 1e3:.0f} KB in a request")
        for wal in ("off", "on"):
            def one(name, binary, home):
                with Server(binary, home, ARC_WAL_ENABLED=str(wal == "on").lower()) as server:
                    out = load.send(server, o.clients, seconds=o.seconds)
                    time.sleep(o.settle)
                    return out | {f"memory {o.settle} s after the check MB": server.uses()[0]}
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
        sums = "count(*), sum(seq)::BIGINT, sum(a * 2 * (seq % 1000))::BIGINT, sum(b * 2 * (seq % 1000))::BIGINT, sum(c * (seq % 1000))::BIGINT, sum(substr(host, 6)::INT * (seq % 1000))::BIGINT, sum(substr(region, 2)::INT * (seq % 1000))::BIGINT, sum(substr(note, 14)::INT * (seq % 1000))::BIGINT, sum(CASE WHEN ok THEN seq % 1000 ELSE 0 END)::BIGINT"
        when = f", sum(((epoch_us(time) - {BEGIN_US}) // 1000) * (seq % 1000))::BIGINT"
        answer = subprocess.run([cli, "-json", "-c", f"SELECT {sums}{when} FROM ({half})"], check=True, capture_output=True, text=True).stdout
        want = [int(x) for x in json.loads(answer)[0].values()]

        def one(name, binary, home):
            with Server(binary, home) as server:
                began = time.perf_counter()
                server.must("POST", f"/api/v1/import/{kind}?measurement=cpu" + ("&time_format=epoch_us" if kind == "csv" else ""), body, {"content-type": "multipart/form-data; boundary=" + edge, "x-arc-database": "bench"})
                took = time.perf_counter() - began
                _, peak, busy = server.uses()
                server.check(f"SELECT {sums}{when} FROM bench.cpu", want, f"import of {kind}")
            return {"rows/s": o.import_rows / took, "memory peak MB": peak, "processor time for a million rows s": busy / (o.import_rows / 1e6)}
        run(f"import {kind}", one)
        path.unlink()


# --- queries

def at(hour, seconds=0): return time.strftime("'%Y-%m-%d %H:%M:%S'", time.gmtime(BEGIN_US // 1_000_000 + hour * 3600 + seconds))


ALL = "time, host, region, usage, idle, note"
OPEN = "one host since a time three years ago, without an end"


def queries(o):
    """Each with the path of its kind of answer. The rows are spread over twelve hours."""
    share = f"time >= {at(6)} AND time < {at(6, 12 * 3600 // o.bodies)}"       # those of one body, as often as it was sent
    many = f"{o.requests // o.bodies * o.rows:,} rows"
    return {
        "count and sum of all": ("", "SELECT count(*), sum(idle)::BIGINT FROM bench.cpu"),
        "groups by host": ("", "SELECT host, count(*), avg(usage), max(idle) FROM bench.cpu GROUP BY host ORDER BY host"),
        "one hour by minute": ("", f"SELECT date_trunc('minute', time) AS m, avg(usage), max(idle) FROM bench.cpu WHERE time >= {at(3)} AND time < {at(4)} GROUP BY m ORDER BY m"),
        "one host for ten minutes": ("", f"SELECT time, usage, idle FROM bench.cpu WHERE host = 'host-017' AND time >= {at(5, 600)} AND time < {at(5, 1200)} ORDER BY time, usage, idle"),
        "highest 100": ("", f"SELECT {ALL} FROM bench.cpu ORDER BY usage DESC, idle DESC, time, host, region, note LIMIT 100"),
        "sort of six hours, 1,000 rows": ("", f"SELECT {ALL} FROM bench.cpu WHERE time >= {at(6)} AND time < {at(12)} ORDER BY note, {ALL} LIMIT 1000"),
        many + " as JSON": ("", f"SELECT {ALL} FROM bench.cpu WHERE {share} ORDER BY {ALL}"),
        many + " as Arrow": ("/arrow", f"SELECT {ALL} FROM bench.cpu WHERE {share} ORDER BY {ALL}"),
        OPEN: ("", f"SELECT time, usage, idle FROM bench.cpu WHERE host = 'host-017' AND time >= {at(11, 3000)} ORDER BY time, usage, idle"),
    }


def data_of(body):
    """The bytes of the rows in a JSON answer. What follows them has times, which are never the same."""
    return body[body.index(b'"data":'):body.rindex(b'"row_count"')]


def asker(port, asked, count, start, results):
    try:
        c, used = http.client.HTTPConnection("127.0.0.1", port, timeout=600), 0
        start.wait()
        used = time.process_time()
        for n in range(count):
            body, want = asked[n % len(asked)]
            c.request("POST", "/api/v1/query", body, {"authorization": "Bearer " + TOKEN, "content-type": "application/json"})
            r = c.getresponse()
            got = r.read()
            if r.status != 200 or data_of(got) != want: raise OSError(f"status {r.status}, or another answer to {body}: {got[:300]}")
        results.put((count, 0, time.process_time() - used, None))
    except Exception as e:
        start.abort()
        results.put((0, 0, 0, f"{type(e).__name__}: {e}"))


def ask_all(o, server, answers):
    """`answers` has the right ones: the first answer to each query, which every other one of both servers must be equal to."""
    asked = []

    def ask(name, kind, sql, repeats):
        """The median in ms; the first time does not count."""
        times, first, same = [], None, None
        for _ in range(1 + repeats):
            began = time.perf_counter()
            body = server.sql(sql, kind)
            times.append((time.perf_counter() - began) * 1000)
            if kind:
                # The sizes of the batches can differ, so the rows are compared, and only once. A stream that was cut has no end.
                if not body.endswith(b"\xff\xff\xff\xff\0\0\0\0"): raise SystemExit(f"{server.binary}: {name}: the Arrow stream has no end")
                if first is None:
                    answer = formats.arrow_stream(body)
                    parts = [b["columns"] for b in answer["batches"] if "columns" in b]
                    parts = [p["values"] if isinstance(p, dict) else p for p in parts]      # a compressed batch also names its codec
                    first = [[v for p in parts for v in p[k]] for k in range(len(answer["fields"]))]
            elif first is None: first, same = json.loads(body)["data"], data_of(body)
            elif data_of(body) != same: raise SystemExit(f"{server.binary}: {name}: two answers that differ")
        digest = hashlib.sha256(json.dumps(first, default=str).encode()).hexdigest()
        if not first or not first[0] or answers.setdefault(name, digest) != digest: raise SystemExit(f"{server.binary}: another answer to: {name}: {str(first)[:400]}")
        if name.startswith("one h") and name != OPEN: asked.append((json.dumps({"sql": sql}).encode(), same))
        return statistics.median(times[1:])

    mine = queries(o)
    last = mine.pop(OPEN)
    out = {f"{name} ms": ask(name, *q, o.repeats) for name, q in mine.items()}
    done, _, took = together(asker, o.clients, lambda k: (asked, o.repeats * 40), server)       # only small ones: the large ones measure DuckDB
    _, peak, busy = server.uses()
    out |= {f"small queries/s of {o.clients} clients": sum(d[0] for d in done) / took, "memory peak MB": peak, "processor time s": busy}
    return out | {f"not in the lines above: {OPEN} ms": ask(OPEN, *last, min(3, o.repeats))}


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
            with Server(binary, home) as server: load.send(server, o.clients, count=o.requests)
            files = [f for f in (home / "data/arc/bench/cpu").rglob("*.parquet")]
            o.about.append(f"files for the queries, by {name}: {len(files)} with {o.requests * o.rows:,} rows, {sum(f.stat().st_size for f in files) / 1e6:.0f} MB")
            log("  " + o.about[-1])
            o.stored[name] = home / "data/arc"
    return o.stored


def part_query(o, run, own=False):
    stored = files_of(o)

    def one(name, binary, home):
        clone(stored[name.split()[0] if own else "go"], home / "data/arc")
        with Server(binary, home) as server: return ask_all(o, server, o.answers)
    run("queries, " + ("each on its own files" if own else "both on the files of Go"), one)


def drained():
    """Waits until the closed connections of the run before are gone: they use up the ports of the machine, for at most a minute."""
    for _ in range(90):
        if subprocess.run(["netstat", "-an"], capture_output=True, text=True).stdout.count("TIME_WAIT") < 1000: return
        time.sleep(1)


def part_s3(o, run, own=False):
    stored = files_of(o)
    if not hasattr(o, "buckets"): o.buckets = {}
    for name in ("go", "port") if own else ("go",):
        if name in o.buckets: continue
        o.buckets[name] = s3.Bucket(free_port, "arc")
        for f in stored[name].rglob("*.parquet"): o.buckets[name].call("PUT", f"arc/{f.relative_to(stored[name])}", f.read_bytes())

    def one(name, binary, home):
        drained()
        with Server(binary, home, **o.buckets[name.split()[0] if own else "go"].env) as server: out = ask_all(o, server, o.answers)
        s3.keep_extensions(home)
        return out
    run("queries on S3 (SeaweedFS on this machine), " + ("each on its own files" if own else "both on the files of Go"), one)


def part_start(o, run):
    stored = files_of(o)

    def one(name, binary, home):
        with Server(binary, home / "empty") as server: empty = server.started
        clone(stored[name.split()[0]], home / "full/data/arc")
        with Server(binary, home / "full"): pass
        # The second start with these files: the server finds its database, as after an ordinary stop.
        with Server(binary, home / "full") as server:
            time.sleep(o.settle)
            out = {"first start, no files ms": empty * 1000, "start with files ms": server.started * 1000, "memory MB": server.uses()[0]}
            began = time.perf_counter()
        return out | {"stop ms": (time.perf_counter() - began) * 1000}
    run("start", one)


PARTS = {
    "start": part_start, "write": part_write, "import": part_import, "query": part_query, "s3": part_s3,
    "query-own": lambda o, run: part_query(o, run, True), "s3-own": lambda o, run: part_s3(o, run, True),
}


# --- rounds and the report

HIGHER = re.compile(r"/s\b")


def rank_test(a, b):
    """Mann-Whitney: how sure it is that one of the two lists is higher, as a number of standard deviations."""
    wins = sum((x > y) + (x == y) / 2 for x in a for y in b)
    return abs(wins - len(a) * len(b) / 2) / (len(a) * len(b) * (len(a) + len(b) + 1) / 12) ** 0.5


def report(o, results):
    lines = ["| median (lowest to highest) | Go | port | port to Go | noise | |", "|---|---|---|---|---|---|"]
    show = lambda v: f"{v:,.0f}" if abs(v) >= 100 else f"{v:.3g}"
    for title, runs in results.items():
        if len(runs) < 4: continue
        lines.append(f"| **{title}** | | | | | |")
        for metric in runs["go"][0]:
            one = {n: [r[metric] for r in rs] for n, rs in runs.items()}
            mid = {n: statistics.median(v) for n, v in one.items()}
            both = {n: one[n] + one[n + " again"] for n in ("go", "port")}
            go, port = (statistics.median(both[n]) for n in ("go", "port"))
            if not any(both["go"] + both["port"]): continue
            noise = max(abs(mid[n] - mid[n + " again"]) / (min(mid[n], mid[n + " again"]) or 1) for n in ("go", "port"))
            apart = abs(go - port) / (min(go, port) or 1)
            clear = apart > noise and rank_test(both["go"], both["port"]) > 3.3        # 99.9 %: with this many lines, 99 % would call one of them by chance
            better = "port" if (port > go) == bool(HIGHER.search(metric)) else "Go"
            cells = [f"{show(m)} ({show(min(both[n]))} to {show(max(both[n]))})" for n, m in (("go", go), ("port", port))]
            lines.append(f"| {metric} | {cells[0]} | {cells[1]} | {f'{port / go:.3g}' if go else ''} | {noise * 100:.0f} % | {'' if o.short else better + ' better' if clear else 'no clear difference'} |")
    return "\n".join(lines) + "\n"


def save(o, results):
    """After each run, so that a failure late in the night costs only what comes after it."""
    if not o.out: return
    Path(o.out).mkdir(parents=True, exist_ok=True)
    known = __doc__[__doc__.index("What is not the same"):__doc__.index("Build Go Arc")]
    warning = "SHORT MODE: this checks only the script. Its numbers say nothing about the servers.\n\n" if o.short else ""
    (Path(o.out) / "speed.md").write_text(warning + "\n".join("- " + a for a in o.about) + "\n\n" + known + report(o, results))
    (Path(o.out) / "speed.json").write_text(json.dumps({"short": o.short, "about": o.about, "settings": SETTINGS, "results": results}, indent=1))


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("go")
    a.add_argument("port")
    a.add_argument("--short", action="store_true", help="little data and one round: checks only the script")
    a.add_argument("--only", help="some of " + ", ".join(PARTS) + "; without it, the first five, or all with --short")
    a.add_argument("--rounds", type=int, default=6, help="an even number, so that each server is first as often as the other")
    a.add_argument("--seconds", type=int, default=20, help="how long the clients write in each run")
    a.add_argument("--clients", type=int, default=8)
    a.add_argument("--out", help="a directory for speed.md and speed.json, written again after each run")
    a.add_argument("--buffered", default=SETTINGS["ingest.max_buffered_bytes"], help="ingest.max_buffered_bytes; a small value shows whether answers of 503 work")
    a.add_argument("--busy", action="store_true", help="measure although the machine has other work")
    o = a.parse_args()
    SETTINGS["ingest.max_buffered_bytes"] = o.buffered
    o.binaries = {"go": os.path.abspath(o.go), "port": os.path.abspath(o.port)}
    o.bodies, o.rows, o.requests, o.import_rows, o.repeats, o.settle = (20, 2000, 60, 200_000, 2, 0) if o.short else (200, 5000, 4000, 10_000_000, 9, 5)
    if o.short: o.rounds, o.clients, o.seconds = 1, 4, 1
    parts = o.only.split(",") if o.only else list(PARTS)[:None if o.short else 5]
    if o.out and not o.short and (Path(o.out) / "speed.json").exists(): a.error("--out has results already: name a new directory")
    if set(parts) - set(PARTS): a.error("--only takes " + ", ".join(PARTS))
    load = os.getloadavg()[0]
    if o.short: log("SHORT MODE: this checks only the script. Its numbers say nothing about the servers.")
    elif load > CPUS / 8 and not o.busy: raise SystemExit(f"The load of this machine is {load:.1f}. Measure when it does nothing else, or say --busy.")
    elif o.rounds % 2: a.error("--rounds takes an even number")
    if not o.short and shutil.disk_usage(tempfile.gettempdir()).free < 40e9: raise SystemExit("This needs 40 GB of free disk space.")
    # Otherwise these end only this process, and leave a server and the store behind.
    for s in (signal.SIGTERM, signal.SIGHUP):
        if signal.getsignal(s) != signal.SIG_IGN: signal.signal(s, lambda *_: sys.exit("stopped by a signal"))
    if platform.system() == "Darwin": subprocess.Popen(["caffeinate", "-i", "-s", "-w", str(os.getpid())])      # ends with this process
    o.answers = {}
    o.about = [f"{platform.platform()}, {CPUS} CPUs, load {load:.1f} at the start", f"{o.rounds} rounds of 4 runs, {o.clients} clients, {o.seconds} s of writing in each run"]
    log(o.about[0])
    began, results = time.monotonic(), {}
    with tempfile.TemporaryDirectory(prefix="arc-speed-") as o.dir:
        versions = set()
        for name, binary in o.binaries.items():
            home = Path(o.dir) / f"version-{name}"
            with Server(binary, home, ARC_LOG_LEVEL="info", ARC_WAL_ENABLED="true") as server: version = server.rows("SELECT version()")[0][0]
            versions.add(version)
            o.about.append(f"{name}: SHA-256 {hashlib.sha256(Path(binary).read_bytes()).hexdigest()}, {os.path.getsize(binary) / 1e6:.0f} MB, DuckDB {version}")
            log(o.about[-1])
            # A setting that one of them does not take, or changes, is no longer the same for both.
            for line in (home / "server.log").read_text(errors="replace").splitlines():
                if any(k in line for k in SETTINGS): o.about.append(f"{name} says about a setting: {re.sub(r'"(time|caller)":"[^"]*",?', '', line)[:400]}")
        if len(versions) > 1: raise SystemExit("The two servers have different versions of DuckDB.")

        def run(title, one):
            order = ["go", "port", "go again", "port again"]
            runs = results[title] = {}
            for n in range(o.rounds):
                for name in order if n % 2 == 0 else order[::-1]:
                    home = Path(o.dir) / "run"
                    runs.setdefault(name, []).append(one(name, o.binaries[name.split()[0]], home))
                    shutil.rmtree(home)
                    save(o, results)
                log(f"  {title}: round {n + 1} of {o.rounds}, load {os.getloadavg()[0]:.1f}, {(time.monotonic() - began) / 60:.1f} minutes so far")

        for part in parts:
            log(part)
            PARTS[part](o, run)
    log("\n" + report(o, results))
    if o.short: log("SHORT MODE: this checked only the script. Its numbers say nothing about the servers.")


if __name__ == "__main__": main()
