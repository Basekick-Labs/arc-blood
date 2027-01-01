#!/usr/bin/env python3
"""Conformance harness: is the Blood port of Arc the same as Go Arc?

  conform.py record --go BIN              write golden answers from Go Arc
  conform.py check  --bin BIN             compare an engine with the golden answers
  conform.py check  --bin BIN --go BIN    ... and have Go Arc read what BIN wrote
  conform.py check  --bin BIN --go BIN --live   compare with a fresh Go run, not the files
  conform.py table                        Markdown table of the last check
  conform.py list                         the cases

Python 3.11+, standard library only. Disk checks need a DuckDB 1.5.x CLI
($DUCKDB or --duckdb). See README.md for the case format.
"""
import argparse, atexit, base64, collections, concurrent.futures, contextlib, datetime, email.utils, getpass, gzip, hashlib
import io, json, os, random, re, shutil, signal, socket, sqlite3, struct, subprocess, sys
import tempfile, threading, time, tomllib, zlib
from pathlib import Path

from formats import arrow_schema, arrow_stream, compact, mp_encode, mp_spans
from prom import metrics_json, prometheus
import s3

HERE = Path(__file__).resolve().parent
REFERENCE = "047188b2"
ADMIN = "conformance-admin-token-0123456789abcdef"

# ------------------------------------------------------------ normalisation
#
# A rule replaces a value by <kind> only when the value has the right FORM (and,
# for clocks, is near now). A value of the wrong form stays, and so differs.

NOW_SLACK = 900
ZONE, ZONE_OFFSET = "Asia/Kolkata", "+05:30"    # servers run here, so a local clock shows as one
_RFC = r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d"
_FRAC = r"\.\d{0,8}[1-9]"                         # Go drops trailing zeros


class Clock:
    """What "now" means for a comparison. refs: a time must be near one of them.
    since: earlier times are stored data, which is compared exactly, not masked.
    sizes: the Parquet files' sizes, for answers that report them. backups: those
    of backups. instance: the id of this server in its backups."""

    def __init__(self, refs=None, since=None, sizes=(), stored=(), backups=(), instance=None):
        self.refs, self.since, self.sizes, self.stored, self.backups = refs, since, sizes, stored, backups
        self.instance = instance

    def near(self, t):
        if self.since is not None and t < self.since:
            return False
        return any(abs(t - r) < NOW_SLACK for r in (self.refs or [time.time()]))


def _clock(pattern):
    rx = re.compile(pattern)

    def ok(v, raw, offset, clock):
        if not isinstance(v, str) or not rx.fullmatch(v) or raw != f'"{v}"':
            return False
        zone = "+00:00" if v[-1] == "Z" or v.endswith("+00:00") or len(v) == 19 else v[-6:]
        try:
            return clock.near(datetime.datetime.fromisoformat(v[:19] + zone).timestamp() - offset)
        except ValueError:
            return False
    return ok


def _days_ago(v, raw, _, clock):
    """RFC 3339 in UTC, a whole number of days before now."""
    if not isinstance(v, str) or not re.fullmatch(_RFC + "Z", v):
        return False
    with contextlib.suppress(ValueError):
        t = datetime.datetime.fromisoformat(v[:19] + "+00:00").timestamp()
        return any((days := round((r - t) / 86400)) > 0 and clock.near(t + days * 86400) for r in clock.refs or [time.time()])
    return False


_NUM = re.compile(r"(0|[1-9]\d*)(\.\d*[1-9])?")    # Go's form for ordinary numbers


def _number(low, high):
    return lambda v, raw, *_: bool(_NUM.fullmatch(raw)) and low <= float(raw) <= high


_DUR = re.compile(r"(?:(\d+)m)?(?:([1-9]\d{0,2}|[1-5]\d|0)(\.\d*[1-9])?)(ms|s|µs)")


def _duration(v, raw, *_):
    m = _DUR.fullmatch(v) if isinstance(v, str) and raw == f'"{v}"' else None
    if not m or (m[4] == "s" and int(m[2]) > 59) or (m[1] and m[4] != "s"):
        return False
    return int(m[1] or 0) * 60 + float(m[2] + (m[3] or "")) * {"s": 1, "ms": 1e-3, "µs": 1e-6}[m[4]] < NOW_SLACK


def _rx(pattern):
    rx = re.compile(pattern)
    return lambda v, *_: isinstance(v, str) and bool(rx.fullmatch(v))


_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")


KINDS = {
    "now_s": _clock(_RFC + "Z"),                    # RFC 3339 in UTC, whole seconds
    "now_frac": _clock(_RFC + _FRAC + "Z"),         # ... with a fraction
    "now_local": _clock(_RFC + _FRAC + re.escape(ZONE_OFFSET)),     # ... in the server's zone
    "sql_s": _clock(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d"),          # SQLite's CURRENT_TIMESTAMP
    "sql_frac": _clock(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d" + _FRAC + r"\+00:00"),
    "sql_local": _clock(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d" + _FRAC + re.escape(ZONE_OFFSET)),
    "days_ago": _days_ago,
    "sql_ms": lambda v, *_: isinstance(v, float) and v.is_integer() and 0 <= v <= 60000,
    "sql_seconds": lambda v, *_: isinstance(v, float) and 0 <= v <= 60,
    "seconds": _number(0, 60),
    "go_duration": _duration,
    "uptime": _number(1e-6, NOW_SLACK),
    "boot_id": _rx(r"[0-9a-f]{16}"),
    "gc_time": lambda v, *a: v == "1970-01-01T00:00:00Z" or KINDS["now_s"](v, *a),        # the epoch: never
    "int": lambda v, raw, *_: bool(re.fullmatch(r"[1-9]\d*", raw)),         # 0 is never masked
    "int0": lambda v, raw, *_: bool(re.fullmatch(r"0|[1-9]\d*", raw)),      # for what a runtime may not have
    "number0": lambda v, raw, *_: bool(_NUM.fullmatch(raw)) and float(raw) >= 0,
    "number": lambda v, raw, *_: bool(_NUM.fullmatch(raw)) and float(raw) > 0,
    "text": lambda v, *_: isinstance(v, str) and v != "",
    "ms": lambda v, raw, *_: raw.isdigit() and _number(0, 60000)(v, raw),
    "data_file": lambda v, raw, _, clock: bool(re.fullmatch(r"\w+_<flush>(_rewrite_<nanos>)?\.parquet", mask_stamp(v, clock))),
    "file_mb": lambda v, raw, _, clock: bool(_NUM.fullmatch(raw)) and float(raw) * 1048576 in clock.sizes,
    "backup_bytes": lambda v, raw, _, clock: raw.isdigit() and v > 0 and v in clock.backups,
    "this_server": lambda v, raw, _, clock: bool(_UUID.fullmatch(str(v))) and v == clock.instance,
    "token": _rx(r"[A-Za-z0-9_\-]{43}="),           # 32 random bytes, base64url
    "cq_id": _rx(r"cq-exec-[0-9a-f]{8}"),
    "token_prefix": _rx(r"[0-9a-f]{16}"),
    "pbkdf2": _rx(r"\$pbkdf2-sha256\$600000\$[A-Za-z0-9+/]{22}\$[A-Za-z0-9+/]{43}"),
}
# now_any accepts each of these and is recorded as the one it was, so a change of form shows.
ANY = {"now_any": ("now_s", "now_frac", "now_local"), "sql_any": ("sql_s", "sql_frac", "sql_local")}
# Applied to any JSON member with this name, at any depth. Query result cells
# are positional, so a column called "time" is never touched.
DEFAULT_RULES = {
    "time": "now_s", "timestamp": "now_s", "uptime": "go_duration",
    "uptime_sec": "uptime", "execution_time_ms": "ms", "duration_ms": "ms",
    "last_write_ok_at": "now_any", "created_at": "now_any", "updated_at": "now_any",
    "last_execution_time": "now_any", "execution_time": "now_any", "execution_duration_ms": "ms",
    "execution_id": "cq_id", "executed_at": "now_s", "execution_time_seconds": "seconds", "execution_duration_seconds": "seconds",
    "boot_id": "boot_id", "started_at": "now_any", "completed_at": "now_any", "finished_at": "now_s", "duration_seconds": "seconds",
    "token": "token", "new_token": "token", "owner_instance_id": "this_server",
    "total_size_bytes": "backup_bytes", "size_bytes": "backup_bytes", "total_bytes": "backup_bytes", "processed_bytes": "backup_bytes",
}
TRAILER_RULES = {"arc-execution-time-ms": "ms"}
# Columns of arc.db, by name.
SQL_RULES = {"created_at": "sql_any", "updated_at": "sql_any", "execution_time": "sql_any",
             "execution_duration_ms": "sql_ms", "execution_duration_seconds": "sql_seconds",
             "execution_id": "cq_id", "cutoff_date": "days_ago", "last_used_at": "sql_any", "expires_at": "sql_any",
             "token_hash": "pbkdf2", "token_prefix": "token_prefix"}
# date is a clock; the rest describe framing, which the client checks instead.
IGNORED_HEADERS = {"date", "content-length", "transfer-encoding", "connection", "keep-alive"}


def json_spans(text):
    """Yield (path, start, end, value) for every scalar member of a JSON text."""
    dec, ws, out = json.JSONDecoder(), re.compile(r"[ \t\r\n]*"), []

    def skip(i):
        return ws.match(text, i).end()

    def value(i, path):
        i = skip(i)
        c = text[i:i + 1]
        if c in ("{", "["):
            close, n, i = ("}" if c == "{" else "]"), 0, skip(i + 1)
            if text[i:i + 1] == close:
                return i + 1
            while True:
                if c == "{":
                    key, i = dec.raw_decode(text, skip(i))
                    if not isinstance(key, str):
                        raise ValueError("member name is not a string")
                    i = skip(i)
                    if text[i:i + 1] != ":":
                        raise ValueError("expected ':'")
                    i = value(i + 1, path + (key,))
                else:
                    i, n = value(i, path + (str(n),)), n + 1
                i = skip(i)
                if text[i:i + 1] == close:
                    return i + 1
                if text[i:i + 1] != ",":
                    raise ValueError("expected ','")
                i += 1
        v, end = dec.raw_decode(text, i)
        out.append((path, i, end, v))
        return end

    if skip(value(0, ())) != len(text):
        raise ValueError("trailing data")
    return out


def rule_for(path, rules):
    for pat, kind in rules.items():
        parts = pat.split(".")
        if len(parts) == len(path) and all(p in ("*", q) for p, q in zip(parts, path)):
            return kind
    return DEFAULT_RULES.get(path[-1]) if path else None


def normalise_json(text, rules, clock=None):
    """Mask declared values in place: everything else stays byte for byte."""
    try:
        spans = json_spans(text)
    except (ValueError, RecursionError):
        return mask_backup(text, clock or Clock())
    parts, at, clock = [], 0, clock or Clock()
    for path, start, end, v in spans:
        kind = rule_for(path, rules)
        if not kind:
            continue
        if isinstance(kind, list):                  # Go's answer depends on map order
            if v in kind:
                parts += [text[at:start], json.dumps(f"<one of {json.dumps(kind)}>")]
                at = end
            continue
        name, plus, offset = kind.partition("+")
        for form in ANY.get(name, (name,)):
            if KINDS[form](v, text[start:end], int(offset or 0), clock):
                # Of a data file only the times are masked: the rest says which file it is.
                parts += [text[at:start], json.dumps(mask_stamp(v, clock)) if form == "data_file" else f'"<{form}{plus}{offset}>"']
                at = end
                break
    return mask_backup("".join(parts) + text[at:], clock)


BACKUP_ID = re.compile(r"backup-(\d{4})(\d\d)(\d\d)-(\d\d)(\d\d)(\d\d)-[0-9a-f]{8}(?![0-9a-f])")


def mask_backup(text, clock):
    """Backup ids whose time is about now, also inside longer texts."""
    def one(m):
        with contextlib.suppress(ValueError):
            if clock.near(datetime.datetime(*map(int, m.groups()), tzinfo=datetime.timezone.utc).timestamp()):
                return "backup-<now>-<hex>"
        return m[0]
    return BACKUP_ID.sub(one, text)


def decode_binary(headers, body, rules, clock, rig=None, polls=0):
    """Readable text of a MessagePack or Arrow answer, and for MessagePack the
    bytes with masked values cut out: how a value is encoded matters too."""
    content_type = headers.get("content-type")
    if headers.get("content-encoding", "gzip") != "gzip":       # zstd: compared as bytes
        return None
    if content_type == "application/vnd.apache.arrow.stream":
        return {"arrow": compact(arrow_stream(body))}
    if content_type and content_type.startswith("text/plain; version=0.0.4"):
        return {"body": prometheus(body.decode(), polls)}
    if content_type != "application/msgpack":
        return None
    value, spans = mp_spans(body)
    wire, at = "", 0
    for path, start, end, v in spans:
        kind = rule_for(path, rules)
        text = compact({path[-1]: v})
        if kind and normalise_json(text, {path[-1]: kind}, clock) != text:
            wire, at = wire + body[at:start].hex() + (f"<{kind}>" if isinstance(kind, str) else "<listed>"), end
        elif rig and isinstance(v, str) and rig in v:               # its length is in the bytes too
            wire, at = wire + body[at:start].hex() + "<" + v.replace(rig, "${rig}") + ">", end
    text = compact(value)
    return {"msgpack": normalise_json(text.replace(rig, "${rig}") if rig else text, rules, clock), "wire": wire + body[at:].hex()}


# -------------------------------------------------------------------- HTTP

class Response:
    def __init__(self, status, reason, headers, body, trailers, framing):
        self.status, self.reason, self.headers, self.body = status, reason, headers, body
        self.trailers, self.framing = trailers, framing


def _header_lines(f):
    out = []
    while True:
        line = f.readline()
        if not line:
            raise OSError("connection closed inside the headers")
        line = line.rstrip(b"\r\n")
        if not line:
            return out
        name, sep, val = line.partition(b":")
        if not sep:
            raise OSError(f"malformed header line {line!r}")
        out.append((name.decode("latin-1").strip().lower(), val.decode("latin-1").strip()))


def _exactly(f, n):
    b = f.read(n)
    if len(b) != n:
        raise OSError(f"body is short: {len(b)} of {n} bytes")
    return b


def http(port, method, path, headers, body, timeout=30):
    """One request on its own connection; the path is sent as written."""
    lines = [f"{method} {path} HTTP/1.1", f"Host: 127.0.0.1:{port}", "Connection: close"]
    lines += [f"{k}: {v}" for k, v in headers.items()]
    if body or method in ("POST", "PUT", "PATCH"):
        lines.append(f"Content-Length: {len(body)}")
    # Read to the end first: the deadline covers the whole answer, and bytes after it show.
    end, got = time.monotonic() + timeout, []
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as s:
        s.sendall("\r\n".join(lines).encode() + b"\r\n\r\n" + body)
        while True:
            s.settimeout(max(0.001, end - time.monotonic()))
            chunk = s.recv(65536)
            if not chunk:
                break
            got.append(chunk)
    with io.BytesIO(b"".join(got)) as f:
        first = f.readline().decode("latin-1").rstrip("\r\n").split(" ", 2)
        if len(first) < 3 or first[0] != "HTTP/1.1":
            raise OSError(f"malformed status line {first!r}")
        status, hs, trailers = int(first[1]), _header_lines(f), []
        h = dict(hs)
        for name in ("content-length", "transfer-encoding", "date"):
            if sum(k == name for k, _ in hs) > 1:
                raise OSError(f"repeated {name} header")
        if "content-length" in h and "transfer-encoding" in h:
            raise OSError("both Content-Length and Transfer-Encoding")
        sent = email.utils.parsedate_to_datetime(h.get("date", ""))     # ValueError if absent or malformed
        if not h["date"].endswith(" GMT") or abs(sent.timestamp() - time.time()) > 60:
            raise OSError(f"Date is not now: {h['date']}")
        if method == "HEAD" or status in (204, 304):
            data = b""
            framing = "length" if h.get("content-length", "").isdigit() else "none"
        elif h.get("transfer-encoding", "").lower() == "chunked":
            framing, chunks = "chunked", []
            while True:
                n = int(f.readline().split(b";")[0], 16)
                if n == 0:
                    break
                chunks.append(_exactly(f, n))
                if f.readline().strip():
                    raise OSError("chunk is longer than its size")
            data, trailers = b"".join(chunks), _header_lines(f)
        elif "content-length" in h:
            data, framing = _exactly(f, int(h["content-length"])), "length"
        else:
            data, framing = f.read(), "close"
        if f.read(1):
            raise OSError("bytes after the end of the answer")
    if h.get("content-encoding") == "gzip":
        try:
            data = gzip.decompress(data)
        except zlib.error as e:
            raise OSError(f"corrupt gzip body: {e}") from None
    return Response(status, first[2], hs, data, trailers, framing)


# ------------------------------------------------------------------ engines

LIVE, LIVE_LOCK = set(), threading.Lock()
HANDED_OUT = set()


def free_port():
    """Below the ephemeral ranges, so that no client connection can take it first."""
    with LIVE_LOCK:
        while True:
            p = random.randrange(20000, 30000)
            if p in HANDED_OUT:
                continue
            HANDED_OUT.add(p)
            with socket.socket() as s, contextlib.suppress(OSError):
                s.bind(("127.0.0.1", p))
                return p


class Engine:
    """One server process in its own directory; every path default is relative,
    so the directory isolates config, storage, SQLite and temp files."""

    def __init__(self, binary, rig, env, prefix=None):
        self.binary, self.rig, self.proc = str(Path(binary).resolve()), Path(rig), None
        self.port, self.moved = free_port(), lambda names: None
        self.env = {
            "PATH": "/usr/bin:/bin", "HOME": str(rig), "TZ": ZONE, "LANG": "en_US.UTF-8",
            "ARC_TELEMETRY_ENABLED": "false", "ARC_SERVER_HOST": "127.0.0.1",
            "ARC_AUTH_BOOTSTRAP_TOKEN": ADMIN, **env, "ARC_SERVER_PORT": str(self.port)}
        self.bucket = None if prefix is None else s3.Bucket(free_port, prefix)
        self.env |= self.bucket.env if self.bucket else {}
        self.rig.mkdir(parents=True, exist_ok=True)

    def start(self, timeout=30):
        if self.bucket:                             # while it stands still, a bucket is the directory data/arc
            self.bucket.load(self.rig / "data/arc")
            s3.give_extensions(self.rig)
        with open(self.rig / "server.log", "ab") as log:
            self.proc = subprocess.Popen([self.binary], cwd=self.rig, env=self.env, stdin=subprocess.DEVNULL,
                                         stdout=log, stderr=log, start_new_session=True, umask=0o022)
        with LIVE_LOCK:
            LIVE.add(self)
        end, self.polls = time.monotonic() + timeout, 0        # polls: /ready answers before the 200 one
        while (left := end - time.monotonic()) > 0:
            if self.proc.poll() is not None:
                raise OSError(f"server exited with {self.proc.returncode} at startup: {self.log_tail()}")
            try:
                if http(self.port, "GET", "/ready", {}, b"", left).status == 200:
                    return self
                self.polls += 1
            except (OSError, ValueError):
                pass
            time.sleep(0.03)
        self.stop()
        raise OSError(f"GET /ready did not answer 200 within {timeout}s: {self.log_tail()}")

    def stop(self, sig=signal.SIGTERM):
        """Returns an error text if the server did not stop cleanly."""
        ran = self.proc
        err = self._stop(sig)
        if ran and self.bucket:
            local = [str(p.relative_to(self.rig)) for p in (self.rig / "data/arc").rglob("*") if p.is_file()]
            err = err or (f"files in the local storage directory: {local}" if local else None)
            try:
                err = "; ".join(filter(None, (err, self.bucket.save(self.rig / "data/arc")))) or None
            except (OSError, ValueError) as e:      # what the server did wrong first counts more
                err = f"{err or 'server stopped'}; then: {e}"
            if not err:
                s3.keep_extensions(self.rig)
        return err

    def close(self):
        """Stop it, and give up its bucket."""
        try:
            self.stop()
        finally:
            if self.bucket:
                self.bucket.close()

    def _stop(self, sig):
        p, self.proc = self.proc, None
        with LIVE_LOCK:
            LIVE.discard(self)
        if p is None:
            return None
        if p.poll() is not None:
            return f"server had already exited with {p.returncode}: {self.log_tail()}"
        p.send_signal(sig)
        try:
            p.wait(45)
        except subprocess.TimeoutExpired:
            os.killpg(p.pid, signal.SIGKILL)
            p.wait()
            return "server ignored SIGTERM for 45s"
        try:                                        # its own session, so its own group
            os.killpg(p.pid, signal.SIGKILL)
            return "server left a child process running"
        except (ProcessLookupError, PermissionError):
            pass
        if sig == signal.SIGTERM and p.returncode != 0:
            return f"exit status {p.returncode} after SIGTERM: {self.log_tail()}"
        return None

    def log_tail(self):
        try:
            return (self.rig / "server.log").read_bytes()[-600:].decode(errors="replace").strip()
        except OSError:
            return ""


@atexit.register
def _reap():
    for e in list(LIVE):
        if e.proc:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(e.proc.pid, signal.SIGKILL)


# --------------------------------------------------------------------- disk

FLUSH_STAMP = re.compile(r"_(\d{8}_\d{6})_(\d{9}|\d{19})(?=[_.])")     # flushed, or compacted


AGED = 2 * 86400


def data_files(root):
    """Not the anchors under _schema and the like, also below a storage prefix."""
    return [p for p in sorted(Path(root).rglob("*.parquet")) if not any(x.startswith("_") for x in p.relative_to(root).parts[:-1])]


def age_files(root):
    """Move the times in data files' names back by two days: compaction leaves
    young files alone. Only while no server runs. Returns {old path: new path}."""
    def sub(m):
        t = datetime.datetime.strptime(m[1] + "+0000", "%Y%m%d_%H%M%S%z") - datetime.timedelta(seconds=AGED)
        return t.strftime("_%Y%m%d_%H%M%S_") + m[2]
    moved = {p: p.with_name(FLUSH_STAMP.sub(sub, p.name)) for p in data_files(root)}
    for old, new in moved.items():
        old.rename(new)
    return moved


def mask_stamp(name, clock):
    """The flush time in a data file's name, UTC, masked when it is about now.
    After n `age` steps it is n times two days before, and the mask says so."""
    # A recorded file is dated by the recording and a new one by now: with both
    # allowed, a recording exactly two days old would be ambiguous.
    at = clock if not clock.stored else Clock(clock.refs[1:] if name in clock.stored else clock.refs[:1])

    def sub(m):
        with contextlib.suppress(ValueError):
            t = datetime.datetime.strptime(m[1] + "+0000", "%Y%m%d_%H%M%S%z").timestamp()
            for n in range(6):
                if at.near(t + n * AGED):
                    return f"_<{'flush' if len(m[2]) == 9 else 'compacted'}{f'-{2 * n}d' if n else ''}>"
        return m[0]
    def rewritten(m):
        near = at.near(int(m[1]) / 1e9)
        return "_rewrite_<nanos>" if near else m[0]
    return re.sub(r"_rewrite_(\d{19})(?=\.parquet\b)", rewritten, FLUSH_STAMP.sub(sub, name))


Q = lambda s: "'" + str(s).replace("'", "''") + "'"


def duck(cli, statements):
    """Run statements that each return one JSON cell; one process for all."""
    r = subprocess.run([cli, "-init", "/dev/null", "-noheader", "-list", "-nullvalue", "null", ":memory:"],
                       input=";\n".join(statements) + ";\n", capture_output=True, text=True, timeout=60,
                       env={"PATH": "/usr/bin:/bin", "TZ": "UTC"})
    if r.returncode or r.stderr.strip():
        raise OSError(f"duckdb: {r.stderr.strip()[:500]}")
    cells = [json.loads(x) for x in r.stdout.splitlines() if x.strip()]
    if len(cells) != len(statements):
        raise OSError(f"duckdb: {len(cells)} results for {len(statements)} statements")
    return cells


# Empty files that only the port keeps in the storage root (see README.md).
PORT_LOCKS = (".compaction-jobs.lock", ".compaction-jobs-held.lock", ".arc-server.lock")

# What Go Arc leaves in its working directory outside data/arc. Each unit's spec
# covers its own; the harness only refuses anything else.
EXPECTED = re.compile(r"server\.log|\.tmp(/.*)?|data(/(arc|compaction|backups)(/.*)?|/arc\.db(-wal|-shm)?|/\.arc-backup-instance-id)?")
# Only in a case with `backups`: what a restore leaves.
RESTORED = re.compile(r"data/arc\.db\.(before-restore|pending-restore|cold-metadata-unverified)|arc\.toml(\.before-restore-[\w-]+)?")


WAL_FILE = re.compile(r"arc-(\d{8}_\d{6})\.\d{9}\.wal")


def wal_files(rig, clock):
    """The default WAL directory and what is in it. Of a log only this is
    compared: does it hold more than a header. The other engine has to recover
    its rows instead, which needs --go."""
    def name(f):
        m = WAL_FILE.fullmatch(f.name)
        with contextlib.suppress(ValueError):
            if m and clock.near(datetime.datetime.strptime(m[1] + "+0000", "%Y%m%d_%H%M%S%z").timestamp()):
                return "arc-<opened>.wal"
        return f.name
    root = Path(rig) / "data/wal"
    size = lambda f: f.stat().st_size if f.suffix != ".wal" else "entries" if f.stat().st_size > 32 else "no entries"
    return [[".", f"{root.stat().st_mode & 0o7777:o}", ""]] + sorted(
        [name(f), f"{f.stat().st_mode & 0o7777:o}", size(f)] for f in root.iterdir() if f.name not in PORT_LOCKS)


def rig_problems(rig, wal=False, bucket=False, killed=False, backups=False):
    out = []
    for p in sorted(Path(rig).rglob("*")):
        name = str(p.relative_to(rig))
        if not EXPECTED.fullmatch(name) and not (backups and RESTORED.fullmatch(name)) and not (wal and re.fullmatch(r"data/wal(/.*)?", name)) and not (bucket and re.fullmatch(r"\.duckdb(/.*)?", name)):
            out.append(f"unexpected file or directory {name}")
        # Go Arc keeps copies of the schema anchors in arc-uploads/schema.
        if re.match(r"\.tmp/(?!arc-uploads/schema/)", name) and p.is_file() and not killed:
            out.append(f"temporary file {name}")
        if p.is_file() and any(t.encode() in p.read_bytes() for t in (ADMIN, OTHER_ADMIN, s3.SECRET)):
            out.append(f"an admin token or the S3 secret is in {name}")
    db = Path(rig) / "data/arc.db"
    if db.exists() and db.stat().st_mode & 0o777 != 0o600:
        out.append(f"data/arc.db has mode {db.stat().st_mode & 0o777:o}, not 600")
    return out


def database(path, tables, clock=None):
    """Definition and rows of SQLite tables."""
    out, clock = {}, clock or Clock()
    with contextlib.closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as db:
        for t in tables:
            cols = db.execute(f"PRAGMA table_info({t})").fetchall()
            names = [c[1] for c in cols]
            rows = [json.dumps(dict(zip(names, r)), ensure_ascii=False) for r in db.execute(f"SELECT * FROM {t} ORDER BY 1")]
            if "execution_id" in names and len({json.loads(r)["execution_id"] for r in rows}) < len(rows):
                raise ValueError(f"{t}: an execution_id occurs twice")
            out[t] = {
                "columns": [list(c[1:]) for c in cols],
                "indexes": sorted([i[2], [x[2] for x in db.execute(f"PRAGMA index_info({i[1]})")]]
                                  for i in db.execute(f"PRAGMA index_list({t})").fetchall()),
                "autoincrement": bool(db.execute("SELECT 1 FROM sqlite_master WHERE name=? AND sql LIKE '%AUTOINCREMENT%'", (t,)).fetchone()),
                "rows": [json.loads(normalise_json(r, SQL_RULES, clock)) for r in rows]}
    return out


def sizes_below(root):
    """Each file with its size. The server goes on meanwhile: a name can be gone after the listing."""
    for where, _, names in os.walk(root):           # leaves out a directory that is gone
        for p in (Path(where) / n for n in names):
            with contextlib.suppress(FileNotFoundError):
                yield p, p.stat().st_size


def parquet_sizes(rig):
    """The size of each measurement's data files together."""
    root, totals = Path(rig) / "data/arc", {}
    for p, size in sizes_below(root):
        if p.suffix == ".parquet" and "_schema" not in p.parts:
            table = p.relative_to(root).parts[:2]
            totals[table] = totals.get(table, 0) + size
    return set(totals.values())


def backup_sizes(rig):
    """What a backup may give as a size: that of all its data files, of one database or of one measurement."""
    sizes = set()
    for data in (Path(rig) / "data/backups").glob("backup-*/data"):
        sums = collections.Counter()
        for p, size in sizes_below(data):
            parts = p.relative_to(data).parts
            sums[()] += size
            sums[parts[:1]] += size
            sums[parts[:2]] += size
        sizes |= set(sums.values())
    return sizes


def instance(rig):
    """The id that a server gives the backups it makes."""
    path = Path(rig) / "data/.arc-backup-instance-id"
    return path.read_text().strip() if path.is_file() else None


def sqlite_copy(path, tmp):
    """Reading a database can write beside it, so this reads a copy."""
    where = tempfile.mkdtemp(dir=tmp)
    for f in [path, *(Path(f"{path}{x}") for x in ("-wal", "-shm"))]:
        if f.exists():
            shutil.copy(f, where)
    return Path(where) / path.name


def outline(path):
    """What every table, index, trigger and view is made of, and how many rows each table has."""
    with contextlib.closing(sqlite3.connect(path)) as db:
        parts = {f"{t} {n}": sql for t, n, sql in db.execute("SELECT type, name, sql FROM sqlite_master")}
        rows = {f"rows of {n[6:]}": db.execute(f'SELECT count(*) FROM "{n[6:]}"').fetchone()[0] for n in parts if n.startswith("table ")}
        return parts | rows | {"user_version": db.execute("PRAGMA user_version").fetchone()[0]}


def snapshot_backups(rig, cli, clock, tables, own):
    """The backup directory, and what a restore leaves beside arc.db and the configuration.

    The sizes and hashes in a file list are those of the files beside it, or they stay. own: every
    backup is from this engine, so its arc.db must have all that the live one has."""
    data = Path(rig) / "data"
    real, clock.backups, clock.instance = [], backup_sizes(rig), instance(rig)
    out = snapshot(data / "backups", cli, clock, real)
    with tempfile.TemporaryDirectory() as tmp:
        live = outline(sqlite_copy(data / "arc.db", tmp))

        def describe(e, path, compare):
            e.pop("text", None)
            copy = sqlite_copy(path, tmp)
            with contextlib.closing(sqlite3.connect(copy)) as db:
                e["integrity"] = db.execute("PRAGMA integrity_check").fetchone()[0]
            e["tables"] = database(copy, tables, clock)
            if compare:
                mine, skip = outline(copy), {f"rows of {t}" for t in (*tables, "sqlite_sequence")}
                e["unlike the live one"] = sorted(k for k in live.keys() | mine.keys() if live.get(k) != mine.get(k) and k not in skip)
        for e, p in real:
            if p.name == "manifest-files.json":
                text = p.read_text()
                for f in json.loads(text)["files"]:
                    copy = p.parent / "data" / f["path"]
                    if copy.is_file() and copy.stat().st_size == f["size_bytes"] and hashlib.sha256(copy.read_bytes()).hexdigest() == f["sha256"]:
                        text = text.replace(f'"sha256":"{f["sha256"]}","size_bytes":{f["size_bytes"]}', '"sha256":"<sha256>","size_bytes":"<size>"')
                e["text"] = mask_stamp(normalise_json(text, {}, clock), clock)
            elif p.name in ("manifest.json", "index.json") and BACKUP_ID.fullmatch(p.parent.name):
                with contextlib.suppress(ValueError):   # not JSON: the text is compared
                    e["id of its directory"] = json.loads(p.read_text()).get("backup_id") == p.parent.name
            elif p.name == "arc.db":
                describe(e, p, own)
        for p in data.glob("arc.db.*"):
            e = {"path": f"../{p.name}", "mode": f"{p.stat().st_mode & 0o777:o}"}
            if not p.name.endswith("-unverified"):
                describe(e, p, False)
            out.append(e)
    for p in Path(rig).glob("arc.toml*"):            # restoring one keeps a copy of the other
        out.append({"path": f"../../{p.name}", "mode": f"{p.stat().st_mode & 0o777:o}", "text": p.read_text()})
    if clock.instance:
        out.append({"path": "../.arc-backup-instance-id", "mode": f"{(data / '.arc-backup-instance-id').stat().st_mode & 0o777:o}"})
    # Go Arc leaves the empty directories of a deleted backup.
    out = [e for e in out if not e["path"].endswith("/") or any(f["path"].startswith(e["path"]) and not f["path"].endswith("/") for f in out)]
    for e in out:
        e["path"] = mask_backup(e["path"], clock)
    return sorted(out, key=lambda e: (e["path"], json.dumps(e, sort_keys=True)))


def readable(path, cli):
    """Everything one Parquet file says, as text."""
    f = Q(path)
    return duck(cli, [f"SELECT to_json(list(t::VARCHAR)) FROM read_parquet({f}) t",
                      f"SELECT to_json(list([decode(key), decode(value)])) FROM parquet_kv_metadata({f})"])


def snapshot(root, cli, clock=None, real=None):
    """Everything under the storage root: Parquet by content, the rest as text."""
    files, stmts, parquet, clock = [], [], [], clock or Clock()
    for p in sorted(Path(root).rglob("*")):
        name = str(p.relative_to(root))
        if name == "_arc_write_check":              # left by the startup write check
            continue
        if name in PORT_LOCKS and p.stat().st_size == 0:
            continue
        entry = {"path": mask_stamp(name, clock), "mode": f"{p.stat().st_mode & 0o777:o}"}
        if p.is_dir():
            entry["path"] += "/"
            files.append(entry)
            continue
        files.append(entry)
        if real is not None:
            real.append((entry, p))
        if p.suffix != ".parquet":
            entry["text"] = normalise_json(p.read_bytes().decode(errors="backslashreplace"), {}, clock)
            continue
        f = Q(p)
        parquet.append(entry)
        stmts += [
            f"SELECT to_json(list(s)) FROM (SELECT name, type, type_length, repetition_type, num_children, "
            f"converted_type, scale, precision, field_id, logical_type FROM parquet_schema({f})) s",
            # VARCHAR: to_json would turn decimals and large integers into doubles.
            f"SELECT to_json(list(r)) FROM (SELECT COLUMNS(* EXCLUDE file_row_number)::VARCHAR "
            f"FROM read_parquet({f}, file_row_number=true, hive_partitioning=false) ORDER BY file_row_number) r",
            f"SELECT to_json(list(m)) FROM (SELECT row_group_id, path_in_schema, num_values, compression, "
            f"stats_min_value, stats_max_value, stats_null_count FROM parquet_metadata({f}) "
            f"ORDER BY row_group_id, column_id) m",
            f"SELECT to_json(list(k)) FROM (SELECT decode(key) AS key, "
            f"decode(value) AS value FROM parquet_kv_metadata({f}) ORDER BY 1) k",
            f"SELECT to_json(list(i)) FROM (SELECT created_by, format_version, (SELECT list(DISTINCT encodings "
            f"ORDER BY encodings) FROM parquet_metadata({f})) AS encodings FROM parquet_file_metadata({f})) i",
        ]
    cells = duck(cli, stmts) if stmts else []
    for n, entry in enumerate(parquet):
        for i, key in enumerate(("schema", "rows", "columns", "key_value", "info")):
            entry[key] = cells[n * 5 + i]
        for kv in entry["key_value"] or []:
            if kv["key"] == "ARROW:schema":
                try:
                    kv["value"] = arrow_schema(kv["value"])
                except Exception as e:              # any damage at all
                    kv["value"] = f"unreadable: {type(e).__name__}: {e}"
        if "_schema" not in entry["path"].split("/"):
            # Go Arc orders a data file's columns by map iteration, so it varies
            # from run to run. The anchors under _schema/ have a fixed order.
            if all(c["num_children"] is None for c in entry["schema"][1:]):
                entry["schema"][1:] = sorted(entry["schema"][1:], key=lambda c: c["name"])
            for kv in entry["key_value"] or []:
                if isinstance(kv["value"], list):
                    kv["value"].sort(key=lambda f: f["name"])
            (entry["columns"] or []).sort(key=lambda c: (c["row_group_id"], c["path_in_schema"]))
    return in_order(files)


def in_order(files):
    return sorted(files, key=lambda e: (e["path"], json.dumps(e, sort_keys=True)))


# -------------------------------------------------------------------- cases

STEP_KEYS = {"req", "auth", "headers", "body", "json", "msgpack", "hex", "gzip", "as", "status", "capture",
             "normalise", "sql", "db", "lp", "flush", "restart", "note", "wait", "upload", "age", "prom", "object",
             "copy", "until", "file"}
CASE_KEYS = {"id", "backups", "config", "status", "about", "env", "disk", "step", "cross", "back", "live", "db", "kill", "s3"}


def load_cases(patterns):
    cases = []
    for path in sorted((HERE / "cases").glob("*.toml")):
        doc = tomllib.loads(path.read_text())
        for c in doc["case"]:
            where = f"{path.name}: {c.get('id')}"
            c["unit"] = doc["unit"]
            c["name"] = f"{c['unit']}/{c['id']}"
            c.setdefault("disk", True)
            if set(c) - CASE_KEYS - {"unit", "name"} or c.get("status", c.get("live")) not in ("pass", "todo"):
                sys.exit(f"{where}: bad keys or status {sorted(set(c) - CASE_KEYS)}")
            if ("back" in c, c.get("live") in ("pass", "todo")) not in ((True, True), (False, False)) or "back" in c and "cross" not in c:
                sys.exit(f"{where}: back and live go together, and need cross")
            for s in c["step"] + c.get("cross", []) + c.get("back", []):
                if "prom" in s:
                    if "${" in s["prom"]:
                        sys.exit(f"{where}: no variables in prom, whose lengths are fixed before they are filled in")
                    remote_write(json.loads(s["prom"]))
                if set(s) - STEP_KEYS:
                    sys.exit(f"{where}: unknown step keys {sorted(set(s) - STEP_KEYS)}")
                up = s.get("upload", {"text": ""})
                if set(up) - {"text", "path", "field", "name"} or len({"text", "path"} & set(up)) != 1:
                    sys.exit(f"{where}: upload takes text or path, and field and name")
                for kind in s.get("normalise", {}).values():
                    if not isinstance(kind, list) and kind.partition("+")[0] not in {**KINDS, **ANY}:
                        sys.exit(f"{where}: unknown normaliser {kind}")
            if any(c["name"] == o["name"] for o in cases):
                sys.exit(f"{where}: duplicate id")
            cases.append(c)
    return [c for c in cases if not patterns or any(p in c["name"] for p in patterns)]


def halves(cases):
    """A swap case has two verdicts. `status`: the engine starts on the directory
    Go Arc left when it was recorded. `live`: both engines take turns, which
    needs --go."""
    for c in cases:
        if "live" not in c:
            yield c
            continue
        if "status" in c:
            yield {**c, "half": "recorded"}
        yield {**c, "half": "live", "status": c["live"], "name": c["name"] + "+live"}


def build_request(step):
    """The step's request with ${variables} unresolved."""
    headers, body = {}, b""
    if "db" in step:
        headers["x-arc-database"] = step["db"]
    req = step.get("req")
    if "sql" in step:
        req = req or "POST /api/v1/query"
        headers["Content-Type"] = "application/json"
        body = json.dumps({"sql": step["sql"]}, ensure_ascii=False).encode()
        if "as" in step:
            req = f"POST /api/v1/query/{step['as']}"
    elif "lp" in step:
        req, body = req or "POST /api/v1/write/line-protocol", step["lp"].strip("\n").encode()
    elif step.get("flush"):
        req = "POST /api/v1/write/line-protocol/flush"
    elif "msgpack" in step:
        req = req or "POST /api/v1/write/msgpack"
        headers["Content-Type"] = "application/msgpack"
        body = mp_encode(json.loads(step["msgpack"]))
    elif "prom" in step:
        req = req or "POST /api/v1/write/prometheus"
        headers.update({"Content-Encoding": "snappy", "Content-Type": "application/x-protobuf",
                        "X-Prometheus-Remote-Write-Version": "0.1.0", "User-Agent": "Prometheus/3.0.0"})
        body = snappy_stored(remote_write(json.loads(step["prom"])))
    elif "json" in step:
        headers["Content-Type"], body = "application/json", step["json"].encode()
    elif "hex" in step:
        body = bytes.fromhex(step["hex"])
    elif "body" in step:
        body = step["body"].encode()
    if "upload" in step:                            # the body so far is not used
        up = step["upload"]
        data = (HERE / "files" / up["path"]).read_bytes() if "path" in up else up["text"].encode()
        data = gzip_stored(data) if step.get("gzip") else data
        name = up.get("name", "upload")
        head = (f'--conformance\r\nContent-Disposition: form-data; name="{up.get("field", "file")}"'
                + (f'; filename="{name}"' if name else "") + "\r\n\r\n")
        headers["Content-Type"] = "multipart/form-data; boundary=conformance"
        body = head.encode() + data + b"\r\n--conformance--\r\n"
    elif step.get("gzip"):
        body = gzip_stored(body)
    auth = step.get("auth", "admin")
    if auth != "none":
        headers["Authorization"] = "Bearer " + ("${admin}" if auth == "admin" else auth)
    for k, v in step.get("headers", {}).items():
        for old in [o for o in headers if o.lower() == k.lower()]:
            del headers[old]
        headers[k] = v
    method, _, path = req.partition(" ")
    return method, path, headers, body


def gzip_stored(b):
    """gzip with one stored block: zlib's own output differs between versions."""
    if len(b) > 0xFFFF:
        raise ValueError("gzip = true takes at most 65535 bytes")
    return (bytes.fromhex("1f8b08000000000000ff01") + struct.pack("<HH", len(b), len(b) ^ 0xFFFF) + b
            + struct.pack("<II", zlib.crc32(b), len(b)))


def varint(n):
    n &= (1 << 64) - 1                              # a negative int64 takes ten bytes
    out = bytearray()
    while n > 0x7F:
        out.append(n & 0x7F | 0x80)
        n >>= 7
    return bytes(out) + bytes([n])


def remote_write(series):
    """A Remote Write 1.0 request. Each series: labels as [name, value] pairs,
    samples as [value, milliseconds]; a value may be the text of a float or "stale".
    As in Prometheus, a zero value or time is left out."""
    for s in series:
        if set(s) - {"labels", "samples", "exemplars", "histograms"} or not set(s) & {"labels", "samples"}:
            raise ValueError(f"prom: a series has labels, samples, exemplars and histograms, not {sorted(s)}")
        if any(len(x) != 2 for x in s.get("labels", []) + s.get("samples", [])):
            raise ValueError("prom: labels and samples are pairs")
        if any(type(t) is not int or not -1 << 63 <= t < 1 << 63 for _, t in s.get("samples", [])):
            raise ValueError("prom: a time is an integer of 64 bits")
    part = lambda number, b: varint(number << 3 | 2) + varint(len(b)) + b
    text = lambda v: bytes.fromhex(v["$bin"]) if isinstance(v, dict) else v.encode()
    bits = lambda v: bytes.fromhex("020000000000f07f") if v == "stale" else struct.pack("<d", float(v))
    out = b""
    for s in series:
        body = b"".join(part(1, part(1, text(n)) + part(2, text(v))) for n, v in s.get("labels", []))
        body += b"".join(part(2, (b"\x09" + bits(v) if any(bits(v)) else b"") + (b"\x10" + varint(t) if t else b"")) for v, t in s.get("samples", []))
        body += part(3, b"") * s.get("exemplars", 0) + part(4, b"") * s.get("histograms", 0)
        out += part(1, body)
    return out


def snappy_stored(b):
    """A Snappy block of literals only: encoders differ in what they compress."""
    out = varint(len(b))
    for i in range(0, len(b), 60):
        chunk = b[i:i + 60]
        out += bytes([len(chunk) - 1 << 2]) + chunk
    return out


def text_or_b64(prefix, b):
    try:
        return {prefix: b.decode()}
    except UnicodeDecodeError:
        return {prefix + "_b64": base64.b64encode(b).decode()}


class Mismatch(Exception):
    """The step's own `status` did not hold: the case does not test what it says."""


class Folder:
    """The local storage directory, for the steps that also work on a bucket."""
    def __init__(self, root):
        self.root = root

    def call(self, _, key, body, headers=None):
        p = self.root / key
        for d in reversed(p.relative_to(self.root).parents):
            (self.root / d).mkdir(0o700, exist_ok=True)     # parents=True would ignore the mode
        p.write_bytes(body)
        p.chmod(0o600)

    def copy(self, source, target):
        keys = [k for p in sorted(self.root.rglob("*")) if p.is_file() and (k := str(p.relative_to(self.root))).startswith(source)]
        if not keys:
            raise OSError(f"no file starts with {source!r}")
        for k in keys:
            self.call("PUT", target + k[len(source):], (self.root / k).read_bytes())


def run_steps(engine, steps, variables, rig, strict, since=None):
    out, ended = [], None
    subst = lambda s: re.sub(r"\$\{(\w+)\}", lambda m: str(variables.get(m[1], m[0])), s)
    for n, step in enumerate(steps):
        if "restart" in step or "age" in step:
            err = engine.stop(signal.SIGKILL if step.get("restart") == "kill" else signal.SIGTERM)
            if "age" in step:
                engine.moved(age_files(Path(rig) / "data/arc"))
            engine.start()
            out.append({"restart": step.get("restart", "age"), "error": err})
            continue
        time.sleep(step.get("wait", 0))
        if "file" in step:
            for name, text in step["file"].items():
                p = Path(rig) / subst(name)
                for d in [*reversed(p.parents)][len(Path(rig).parents) + 1:]:
                    d.mkdir(0o700, exist_ok=True)
                p.write_text(subst(text))
                p.chmod(0o600)
            out.append({"bucket": {"file": step["file"]}})
            continue
        if "object" in step or "copy" in step:
            store = engine.bucket or Folder(Path(rig) / "data/arc")
            if "copy" in step:
                store.copy(*step["copy"])
            for key, text in step.get("object", {}).items():
                for i in range(text if isinstance(text, int) else 1):
                    store.call("PUT", key.replace("{}", str(i)), b"x" if isinstance(text, int) else text.encode(), headers={"content-type": "text/plain"})
            out.append({"bucket": {k: step[k] for k in ("copy", "object") if k in step}})
            continue
        method, path, headers, body = build_request(step)
        rec = {"request": {"method": method, "path": path, "headers": headers, **text_or_b64("body", body)}}
        out.append(rec)
        try:
            sent = subst(body.decode()).encode()
        except UnicodeDecodeError:
            sent = body
        try:
            end = time.monotonic() + 30
            while True:
                r = http(engine.port, method, subst(path), {k: subst(v) for k, v in headers.items()}, sent)
                # A background job: only the answer after it ended is compared.
                if "until" not in step or time.monotonic() > end:
                    break
                # A server may show the job before this one until the new one has begun.
                if r.body != ended and any(f'"status":"{s}"'.encode() in r.body for s in step["until"]):
                    ended = r.body
                    time.sleep(0.1)                 # it says so just before the next job may start
                    break
                time.sleep(0.05)
        except (OSError, ValueError, EOFError) as e:
            rec["error"] = f"{type(e).__name__}: {e}"
            if strict:
                raise Mismatch(f"step {n + 1}: {rec['error']}")
            continue
        clock = Clock(since=since, sizes=engine.bucket.sizes() if engine.bucket else parquet_sizes(rig), backups=backup_sizes(rig), instance=instance(rig))
        try:
            body_rec = decode_binary(dict(r.headers), r.body, step.get("normalise", {}), clock, str(rig), engine.polls)
            if body_rec is None and re.match(r"/(api/v1/)?metrics\b", path):
                body_rec = {"body": metrics_json(r.body.decode(), engine.polls)}
        except Exception as e:                      # any damage at all: this case fails, not the run
            body_rec = {"unreadable": f"{type(e).__name__}: {e}"}
            if strict:
                raise Mismatch(f"step {n + 1}: {body_rec['unreadable']}")
        body_rec = body_rec or text_or_b64("body", r.body)
        if "body" in body_rec:
            text = body_rec["body"].replace(str(rig), "${rig}")
            if path.startswith("/api/v1/backup/targets"):    # left out when it took no whole millisecond
                text = re.sub(r',"took_ms":[1-9]\d*(?=})', "", text)
            text = text.replace("proto:\u00a0", "proto: ")    # which space it is depends on the build of Go Arc
            if engine.bucket:
                text = text.replace(engine.bucket.name, "${bucket}")
            for name, path_ in step.get("capture", {}).items():
                try:
                    v = json.loads(text)
                    for part in path_.split("."):
                        v = v[int(part)] if isinstance(v, list) else v[part]
                    variables[name] = v
                except (ValueError, KeyError, IndexError, TypeError):
                    pass                            # the diff reports the body
            body_rec["body"] = normalise_json(text, step.get("normalise", {}), clock)
            if r.status >= 400:                     # an error text may name a data file
                body_rec["body"] = mask_stamp(body_rec["body"], clock)
        rec["response"] = {
            "status": r.status, "reason": r.reason,
            "headers": sorted([k, v] for k, v in r.headers if k not in IGNORED_HEADERS),
            "trailers": sorted([k, f"<{TRAILER_RULES[k]}>" if k in TRAILER_RULES and KINDS[TRAILER_RULES[k]](v, v) else v.replace("<", "\\<")]
                               for k, v in r.trailers), "framing": r.framing, **body_rec}
        if strict and "status" in step and r.status != step["status"]:
            raise Mismatch(f"step {n + 1} {method} {path}: expected {step['status']}, got {r.status}: {r.body[:300]!r}")
    return out


def configure(case, rig):
    """The case's configuration file, once: a restore may have replaced it."""
    if "config" in case and not (path := Path(rig) / "arc.toml").exists():
        path.write_text(case["config"])
        path.chmod(0o600)


def run_case(case, binary, rig, cli, strict, keep_data=None):
    """Steps on a fresh server, then stop it and read what it left on disk."""
    result = {"steps": [], "problems": []}
    engine = Engine(binary, rig, case.get("env", {}), case.get("s3"))
    try:
        configure(case, rig)
        engine.start()
        result["steps"] = run_steps(engine, case["step"], {"admin": ADMIN}, rig, strict)
        finish(engine, case, rig, cli, result, kill=case.get("kill", False), own=True)
        if case.get("db"):
            try:
                result["db"] = database(Path(rig) / "data/arc.db", case["db"])
            except (sqlite3.Error, ValueError) as e:
                result["problems"].append(f"arc.db: {e}")
        if keep_data:
            copy_data(Path(rig) / "data", keep_data, case.get("db"))
    except OSError as e:                            # keep the steps that did run
        result["problems"].append(clip(str(e), 700))
    finally:
        engine.close()
    return result


def finish(engine, case, rig, cli, result, clock=None, kill=False, own=False):
    err = engine.stop(signal.SIGKILL if kill else signal.SIGTERM)
    wal = case.get("env", {}).get("ARC_WAL_ENABLED") == "true"
    if err:
        result["problems"].append(f"stop: {err}")
    result["problems"] += rig_problems(rig, wal, bool(engine.bucket), kill, "backups" in case)
    if wal:
        try:
            result["wal"] = wal_files(rig, clock or Clock())
        except OSError as e:
            result["problems"].append(f"wal: {e}")
    if case.get("backups"):
        try:
            result["backups"] = snapshot_backups(rig, cli, clock or Clock(), case.get("db", ()), own)
        except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError, sqlite3.Error) as e:
            result["problems"].append(f"backups: {clip(str(e), 500)}")
    if case["disk"] and not kill:                   # how far a killed server got is chance
        try:
            result["disk"] = snapshot(Path(rig) / "data/arc", cli, clock)
            if engine.bucket:                       # it has no directories and no modes
                result["disk"] = [{k: v for k, v in e.items() if k != "mode"} for e in result["disk"] if not e["path"].endswith("/")]
                types = {mask_stamp(k, clock or Clock()): t for k, t in engine.bucket.types.items()}
                for e in result["disk"]:
                    e["content_type"] = types[e["path"]]
        except (OSError, subprocess.SubprocessError, ValueError) as e:
            result["problems"].append(f"disk: {clip(str(e), 500)}")


def copy_data(src, dst, db):
    shutil.rmtree(dst, ignore_errors=True)
    if (src / "arc").is_dir():
        shutil.copytree(src / "arc", Path(dst) / "arc", ignore=shutil.ignore_patterns("_arc_write_check"))
    if (src / "backups").is_dir() and any(src.glob("backups/backup-*")):
        shutil.copytree(src / "backups", Path(dst) / "backups", ignore=shutil.ignore_patterns("_arc_write_check"))
        shutil.copy2(src / ".arc-backup-instance-id", dst)
    for f in src.glob("wal/*.wal"):
        (Path(dst) / "wal").mkdir(0o700, parents=True, exist_ok=True)
        shutil.copy2(f, Path(dst) / "wal")
    for f in src.glob("arc.db*") if db else ():
        Path(dst).mkdir(parents=True, exist_ok=True)
        shutil.copy2(f, dst)


def run_cross(case, binary, rig, data, cli, strict, recorded=None):
    """The case's cross steps on a data directory some engine left behind.

    recorded: when the directory was recorded. Times stored in it are then
    compared exactly, and only later ones are masked."""
    if recorded:
        copy_seed(data, rig)
    else:
        shutil.copytree(data, Path(rig) / "data")
    time.sleep(1.1)                                 # so that no stored time is in the first second
    since = int(time.time()) if recorded else None
    result = {"steps": [], "problems": []}
    engine = Engine(binary, rig, case.get("env", {}), case.get("s3"))
    try:
        configure(case, rig)
        engine.start()
        result["steps"] = run_steps(engine, case["cross"], {"admin": ADMIN}, rig, strict, since)
        finish(engine, case, rig, cli, result, Clock([time.time(), recorded or time.time()]))
    except OSError as e:
        result["problems"].append(clip(str(e), 700))
    finally:
        engine.close()
    return result


PHASES = ("step", "cross", "back")
# Later phases start with another bootstrap token: admin must be known from arc.db.
OTHER_ADMIN = "conformance-other-token-not-in-the-file"


class Stored:
    """What the engine before left, to see what the next one did to it."""
    # These columns of an existing row never change.
    FIXED = ("created_at", "query_id", "policy_id", "execution_id", "execution_time", "cutoff_date", "start_time", "end_time")

    def __init__(self, rig, named, recorded=()):
        self.data, self.named = Path(rig) / "data", named
        self.files = self.data_files()
        self.recorded = set(self.files) if recorded is True else set(recorded) & set(self.files)
        self.tables = self.rows()

    def data_files(self):
        root = self.data / "arc"
        return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).digest() for p in data_files(root)}

    def rows(self):
        path = self.data / "arc.db"
        if not path.exists():
            return {}
        with contextlib.closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as db:
            db.row_factory = sqlite3.Row
            names = [r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")]
            return {t: [dict(r) for r in db.execute(f'SELECT rowid AS "#", * FROM "{t}" ORDER BY 1')] for t in names}

    def moved(self, names):
        root = self.data / "arc"
        names = {str(a.relative_to(root)): str(b.relative_to(root)) for a, b in names.items()}
        self.files = {names.get(p, p): h for p, h in self.files.items()}
        self.recorded = {names.get(p, p) for p in self.recorded}

    def kept(self):
        """How many of its data files are still there, by directory: same name, same bytes."""
        now = self.data_files()
        return dict(sorted(collections.Counter(str(Path(p).parent) for p, h in self.files.items() if now.get(p) == h).items()))

    def problems(self):
        """Tables the case does not name keep their rows. In the others, what is
        fixed in a row stays."""
        now, out = self.rows(), []
        for t, before in self.tables.items():
            if t not in now:
                out.append(f"arc.db: table {t} is gone")
            elif t in self.named:
                after = {r["#"]: r for r in now[t]}
                out += [f"arc.db: {t} row {r['#']}: {k} was {r[k]!r}, is {after[r['#']].get(k)!r}"
                        for r in before if r["#"] in after for k in self.FIXED if k in r and r[k] != after[r["#"]].get(k)]
            else:
                a, b = ([{k: v for k, v in r.items() if k != "last_used_at"} for r in x] for x in (before, now[t]))
                if a != b:
                    out.append(f"arc.db: {t} changed, and the case does not name it: {body_diff(json.dumps(a), json.dumps(b))}")
        return out


def run_swap(case, binaries, rig, cli, strict, seed=None, recorded=None, keep=None, empty=()):
    """The phases in one directory, each by its own engine. With seed, the first
    phase is not run: its directory was recorded."""
    out, variables, since, stored = {}, {"admin": ADMIN}, None, None
    if seed:
        copy_seed(seed, rig, empty)
    for phase, binary in zip(PHASES, binaries):
        if phase == "step" and seed:
            continue
        env = dict(case.get("env", {}))
        if phase != "step":
            time.sleep(1.1)                         # so that no stored time is in the first second
            env["ARC_AUTH_BOOTSTRAP_TOKEN"] = OTHER_ADMIN
            if recorded and since is None:
                since = int(time.time())
        r = out[phase] = {"steps": [], "problems": []}
        engine = Engine(binary, rig, env, case.get("s3"))
        try:
            if phase != "step":
                stored = Stored(rig, case.get("db", ()), stored.recorded if stored else bool(recorded) or ())
                engine.moved = stored.moved
            configure(case, rig)
            engine.start()
            if phase != "step":
                s = http(engine.port, "GET", "/api/v1/auth/verify", {"Authorization": f"Bearer {OTHER_ADMIN}"}, b"").status
                if s != 401:
                    r["problems"].append(f"the new bootstrap token was taken although arc.db has tokens: status {s}")
            r["steps"] = run_steps(engine, case[phase], variables, rig, strict, since)
            kill = case.get("kill", False) and phase != "back"
            clock = Clock([time.time(), recorded or time.time()], stored=stored.recorded if stored else ())
            finish(engine, case, rig, cli, r, clock, kill, own=phase == "step")
            if case.get("db") and not kill:
                r["db"] = database(Path(rig) / "data/arc.db", case["db"], clock)
            if stored:
                r["kept"] = stored.kept()
                r["problems"] += stored.problems()
        except (OSError, sqlite3.Error, ValueError) as e:
            r["problems"].append(clip(str(e), 700))
            break                                   # the next engine would get a half-written directory
        finally:
            engine.close()
        if keep and phase == "step":
            copy_data(Path(rig) / "data", keep, True)
            private(keep, rig, cli)
    return out


def copy_seed(seed, rig, empty=()):
    """A recorded directory as Go Arc left it. git keeps neither empty
    directories, which the recording lists, nor modes, which are always these."""
    shutil.copytree(seed, Path(rig) / "data")
    for d in empty:
        (Path(rig) / "data" / d).mkdir(parents=True, exist_ok=True)
    (Path(rig) / "data").chmod(0o700)
    for p in (Path(rig) / "data").rglob("*"):
        p.chmod(0o700 if p.is_dir() else 0o600)


def private(data, rig, cli):
    """Refuse to record a directory that names this machine, its user or a path.
    Parquet pages are compressed, so disk contents are searched as text too."""
    words = {str(rig), str(Path.home()), tempfile.gettempdir(), os.path.realpath(tempfile.gettempdir()), getpass.getuser(), socket.gethostname().split(".")[0], "arcx", ADMIN, OTHER_ADMIN, s3.SECRET}
    for p in sorted(Path(data).rglob("*")):
        text = p.read_bytes() if p.is_file() else b""
        if p.suffix == ".parquet":
            text += json.dumps(readable(p, cli), ensure_ascii=False).encode()
        # A shorter name is in some file by chance: look for that one yourself.
        found = [w for w in words if len(w) > 3 and w.encode().lower() in (text + p.name.encode()).lower()]
        if found:
            raise Mismatch(f"the recorded {p.relative_to(data)} contains {found}")


def mask_stored(steps, recorded, rules):
    """Recorded cross answers with stored times masked too: for a directory of
    another age, and to see whether a new recording really changed."""
    out = json.loads(json.dumps(steps))
    for s, r in zip(out, rules):
        if "body" in s.get("response", {}):
            s["response"]["body"] = normalise_json(s["response"]["body"], r.get("normalise", {}), Clock([recorded]))
    return out


# --------------------------------------------------------------- comparison

def clip(s, n=160):
    s = s if isinstance(s, str) else json.dumps(s, ensure_ascii=False)
    s = s.strip()
    return s if len(s) <= n else s[:n] + "…"


def body_diff(want, got):
    at = next((i for i, (a, b) in enumerate(zip(want, got)) if a != b), min(len(want), len(got)))
    lo = max(0, at - 40)
    msg = f"body differs at byte {at}: want …{want[lo:at + 80]!r}, got …{got[lo:at + 80]!r}"
    try:
        if json.loads(want) == json.loads(got):
            msg = "same JSON value, different text (order, number form or escaping); " + msg
    except ValueError:
        pass
    return msg


# Each table of exceptions.toml: its keys, and those whose values the spec must have.
EXCEPTIONS = {"exception": ({"case", "step", "go", "blood", "spec", "reason"}, ("case", "go", "blood")),
              "metadata": ({"case", "file", "key", "value", "spec", "reason"}, ("case", "key"))}


def load_exceptions(cases):
    """exceptions.toml: the only place where an engine may word an error unlike Go Arc, or
    write a metadata entry into a file that the recording does not have."""
    path = HERE / "exceptions.toml"
    doc = tomllib.loads(path.read_text()) if path.exists() else {}
    if set(doc) - set(EXCEPTIONS):
        sys.exit(f"exceptions.toml: unknown tables {sorted(set(doc) - set(EXCEPTIONS))}")
    names, out = {c["name"] for c in cases}, []
    read_by_go = {c["name"] for c in cases if c.get("cross") and "half" not in c}
    for kind, n, e in ((k, n, e) for k in EXCEPTIONS for n, e in enumerate(doc.get(k, []))):
        where = f"exceptions.toml {kind} #{n + 1}"
        keys, quoted = EXCEPTIONS[kind]
        if kind == "metadata" and e.get("go_reads") is not True and "go_reads" in e:
            sys.exit(f"{where}: go_reads is true, or not there")
        if set(e) - ({"go_reads"} if kind == "metadata" else set()) != keys or not all(e.values()):
            sys.exit(f"{where}: needs {', '.join(sorted(keys))}")
        if e["case"] not in names:
            sys.exit(f"{where}: no case {e['case']}")
        if "go_reads" in e and e["case"] not in read_by_go:
            sys.exit(f"{where}: Go Arc does not read what {e['case']} left")
        spec = (HERE.parent / e["spec"]).resolve()
        if spec.parent != HERE.parent / "docs/spec" or spec.name == "conformance.md" or not spec.is_file():
            sys.exit(f"{where}: spec must be the owning unit's file in docs/spec")
        text = spec.read_text()
        if not all(e[k] in text for k in quoted):
            sys.exit(f"{where}: {e['spec']} must have the text of {', '.join(quoted)}")
        e["id"] = f"{kind} #{n + 1}"
        out.append(e)
    return out


def allow(want, exceptions):
    """Go's body with the excepted wording, inside string members called "error" only."""
    try:
        spans = [(a, b) for path, a, b, v in json_spans(want) if path and path[-1] == "error" and isinstance(v, str)]
    except (ValueError, RecursionError):
        return want, []
    used = []
    for a, b in reversed(spans):
        for e in exceptions:
            go, blood = (json.dumps(e[k], ensure_ascii=False)[1:-1] for k in ("go", "blood"))
            if go in want[a:b]:
                want = want[:a] + want[a:b].replace(go, blood) + want[b:]
                used.append(e["id"])
                break
    return want, used


def compare_steps(want, got, label="", exceptions=(), used=None):
    diffs, used = [], set() if used is None else used
    if len(want) != len(got):
        diffs.append(f"{label}{len(want)} steps recorded, {len(got)} run")
    for n, w in enumerate(want):
        g = got[n] if n < len(got) else {"error": "step did not run"}
        tag = f"{label}step {n + 1}"
        if "restart" in w:
            if g.get("error") != w.get("error"):
                diffs.append(f"{tag} restart: {g.get('error')}")
            continue
        if "bucket" in w:
            if w != g:
                diffs.append(f"{tag}: the case changed since it was recorded; run record")
            continue
        tag += f" {w['request']['method']} {w['request']['path']}"
        if w["request"] != g.get("request", w["request"]):
            diffs.append(f"{tag}: the case changed since it was recorded; run record")
            continue
        if "response" not in g:
            diffs.append(f"{tag}: {g.get('error')}")
            continue
        a, b = w["response"], g["response"]
        if (a["status"], a["reason"]) != (b["status"], b["reason"]):
            diffs.append(f"{tag}: status want {a['status']} {a['reason']}, got {b['status']} {b['reason']}: {clip(b.get('body', ''))}")
            continue
        for part in ("headers", "trailers"):
            left, right = list(a[part]), list(b[part])      # repeated headers count
            for item in a[part]:
                if item in right:
                    left.remove(item)
                    right.remove(item)
            diffs += [f"{tag}: {part[:-1]} want {k}: {v}" for k, v in left]
            diffs += [f"{tag}: {part[:-1]} got {k}: {v}" for k, v in right]
        if w["request"]["method"] == "HEAD" and a["framing"] != b["framing"]:
            diffs.append(f"{tag}: Content-Length want {a['framing']}, got {b['framing']}")
        for part in ("arrow", "msgpack", "wire"):
            if a.get(part) != b.get(part):
                diffs.append(f"{tag}: {part}: {b.get('unreadable') or body_diff(a.get(part) or '', b.get(part) or '')}")
                break
        x, y = (r.get("body", r.get("body_b64", "")) for r in (a, b))
        if x != y:
            allowed, used_now = allow(x, [e for e in exceptions if e.get("step") == n + 1]) if "body" in a else (x, [])
            if allowed == y:
                used.update(used_now)
            else:
                diffs.append(f"{tag}: {b.get('unreadable') or body_diff(x, y)}")
    return diffs


# Notes of unfinished work: Go Arc and the port keep different ones. Only their empty directories may differ.
NOTES = ("_delete_retired/", "_compaction_state/", "_continuous_queries/")


def without_empty_notes(entries):
    used = {root for root in NOTES for e in entries if e["path"].startswith(root) and not e["path"].endswith("/")}
    return [e for e in entries if not any(e["path"].startswith(root) and root not in used for root in NOTES)]


def without_age(name):
    """A masked name as it is before any `age` step: a file of a live run can be older than the recorded one."""
    return re.sub(r"_<(flush|compacted)-\d+d>", r"_<\1>", name)


def without_metadata(want, got, exceptions, used):
    """got, where a file that is a recorded one but for an entry in its metadata that
    exceptions.toml has is without that entry. Several files can have the same name."""
    def content(e):
        return json.dumps({k: v for k, v in e.items() if k != "info"}, sort_keys=True)
    left, got = collections.Counter(map(content, want)), list(got)
    for pick in (None, *(e for e in exceptions if "file" in e)):
        for i, g in enumerate(got):
            if pick:
                extra, kvs = {"key": pick["key"], "value": pick["value"]}, g.get("key_value") or []
                if without_age(g["path"]) != without_age(pick["file"]) or [kv for kv in kvs if kv["key"] == pick["key"]] != [extra]:
                    continue
                g = {**g, "key_value": [kv for kv in kvs if kv != extra] or None}
            if left[content(g)] > 0:
                left[content(g)] -= 1
                if pick:
                    got[i] = g
                    used.add(pick["id"])
    return in_order(got)


def compare_disk(want, got, exceptions=(), used=None):
    diffs, notes = [], []
    want, got = without_empty_notes(want), without_empty_notes(got)
    got = without_metadata(want, got, exceptions, set() if used is None else used)
    a, b = [e["path"] for e in want], [e["path"] for e in got]
    if a != b:
        return [f"disk: files want {clip(a, 400)}, got {clip(b, 400)}"], notes
    for w, g in zip(want, got):
        for key in [*w, *(k for k in g if k not in w)]:
            if key in w and key in g and w[key] == g[key]:
                continue
            if key == "mode" and "_rewrite_" in w["path"] and (w[key], g[key]) == ("644", "600"):
                continue                            # see README.md
            text = f"disk {w['path']}: {key} want {clip(w.get(key), 300)}, got {clip(g.get(key), 300)}"
            (notes if key == "info" else diffs).append(text)
    return diffs, notes


def compare_backups(want, got):
    if "backups" not in got:                        # the case has none, or a problem is reported already
        return [] if "backups" not in want or got.get("problems") else ["backups: not compared"]
    return [d.replace("disk", "backups", 1) for d in compare_disk(want.get("backups", []), got.get("backups", []))[0]]


# ----------------------------------------------------------------- commands

def setup(case):
    """What else a case starts with, for its recording."""
    return ({"config": case["config"]} if "config" in case else {}) | ({"with_backups": True} if case.get("backups") else {})


def golden_paths(root, case):
    base = Path(root) / case["unit"] / case["id"]
    return base.with_suffix(".json"), Path(str(base) + ".data")


def record_swap(case, go, root, cli, tmp):
    rig = Path(tmp) / case["name"].replace("/", "-")
    path, data = golden_paths(root, case)
    kept, now = Path(str(rig) + "-kept") if "status" in case else None, time.time()
    r = run_swap(case, [go] * 3, rig, cli, True, keep=kept)
    if kept:                                        # its later phases start from the recorded directory
        r = {"step": r["step"], **run_swap(case, [go] * 3, f"{rig}-seed", cli, True, kept, now)}
    bad = [f"{k}: {p}" for k in r for p in r[k]["problems"]]
    if bad or set(r) != set(PHASES):
        raise Mismatch("; ".join(bad))
    doc = {"case": case["name"], "about": case.get("about", ""), "reference": REFERENCE, "recorded_at": int(now),
           "env": case.get("env", {}), "seed": bool(kept), **setup(case),
           "empty": sorted(str(p.relative_to(kept)) for p in kept.rglob("*") if p.is_dir() and not any(p.iterdir())) if kept else [], **({"kill": True} if case.get("kill") else {}),
           **({"s3": case["s3"]} if "s3" in case else {}), "phases": {k: {x: v for x, v in r[k].items() if x != "problems"} for k in PHASES}}
    old = json.loads(path.read_text()) if path.exists() else None
    try:
        same = old is not None and timeless_swap(case, old) == timeless_swap(case, doc)
    except (KeyError, TypeError):                   # an older format
        same = False
    if same and (not kept or data.is_dir()):
        return "unchanged"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc, indent=1, ensure_ascii=False) + "\n")
    if kept:
        copy_data(kept, data, True)
    return "changed" if old else "new"


def timeless_swap(case, doc):
    """The recording with stored times masked, as for a directory of another age."""
    return {**doc, "recorded_at": 0, "phases": {
        k: {**v, "steps": mask_stored(v["steps"], doc["recorded_at"], case[k])} for k, v in doc["phases"].items()}}


def check_swap(case, args, path, data, rig):
    want = json.loads(path.read_text())
    if setup(case) != {k: want[k] for k in ("config", "with_backups") if k in want}:
        return ["the case changed since it was recorded; run record"], []
    if (want["env"], want["seed"], want.get("kill", False), want.get("s3"), sorted(want["phases"]["back"].get("db", {}))) != (
            case.get("env", {}), data.is_dir(), case.get("kill", False), case.get("s3"), sorted(case.get("db", []))):
        return ["the case changed since it was recorded; run record"], []
    masked, diffs = timeless_swap(case, want), []
    mine = [e for e in args.exceptions if e["case"] in (case["name"], case["name"].removesuffix("+live")) and "go_reads" not in e]
    if case["half"] == "recorded":
        runs = [("on Go's data, ", [args.bin] * 3, data, want["recorded_at"], want)]
    else:
        runs = [("Blood, Go, Blood: ", [args.bin, args.go, args.bin], None, None, masked),
                ("Go, Blood, Go: ", [args.go, args.bin, args.go], None, None, masked)]
    for i, (label, binaries, seed, recorded, answers) in enumerate(runs):
        got = run_swap(case, binaries, f"{rig}-{i}", args.duckdb, False, seed, recorded, empty=want["empty"])
        for phase in PHASES[bool(seed):]:
            w, g, tag = answers["phases"][phase], got.get(phase), f"{label}{phase}: "
            if g is None:
                diffs.append(tag + "did not run")
                break
            diffs += [tag + p for p in g["problems"]] + compare_steps(
                w["steps"], g["steps"], tag, mine if binaries[PHASES.index(phase)] == args.bin else (), args.used)
            if "disk" in w and "disk" in g:
                diffs += [tag + d for d in compare_disk(w["disk"], g["disk"], mine, args.used)[0]]
            for d in compare_backups(w, g):
                diffs.append(tag + d)
            for part in ("wal", "db", "kept"):
                if w.get(part) != g.get(part):
                    diffs.append(f"{tag}{part} " + body_diff(*(json.dumps(x.get(part), ensure_ascii=False) for x in (w, g))))
    return diffs, []


def record_case(case, go, root, cli, tmp):
    if "live" in case:
        return record_swap(case, go, root, cli, tmp)
    rig = Path(tmp) / case["name"].replace("/", "-")
    path, data = golden_paths(root, case)
    kept = Path(str(rig) + "-kept") if case.get("cross") else None
    now = time.time()
    r = run_case(case, go, rig, cli, True, kept)
    if r["problems"]:
        raise Mismatch("; ".join(r["problems"]))
    doc = {"case": case["name"], "about": case.get("about", ""), "reference": REFERENCE, "recorded_at": int(now),
           "env": case.get("env", {}), **setup(case), **{k: r[k] for k in ("steps", "disk", "db", "wal", "backups") if k in r},
           **({"kill": True} if case.get("kill") else {}), **({"s3": case["s3"]} if "s3" in case else {})}
    if kept:
        private(kept, rig, cli)
        x = run_cross(case, go, str(rig) + "-cross", kept, cli, True, now)
        if x["problems"]:
            raise Mismatch("cross: " + "; ".join(x["problems"]))
        doc["cross"] = {k: x[k] for k in ("steps", "disk", "wal", "backups") if k in x}
    old = json.loads(path.read_text()) if path.exists() else None

    def timeless(d):
        d = {k: v for k, v in d.items() if k != "recorded_at"} | {"at": d.get("recorded_at", 0)}
        at = d.pop("at")
        if "cross" in d:
            d["cross"] = {**d["cross"], "steps": mask_stored(d["cross"]["steps"], at, case["cross"])}
        return d

    try:
        same = old is not None and timeless(old) == timeless(doc)
    except (KeyError, TypeError):                   # an older format
        same = False
    if same and (not kept or data.is_dir()):
        return "unchanged"                          # keep timestamps out of the git history
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc, indent=1, ensure_ascii=False) + "\n")
    if kept:
        copy_data(kept, data, case.get("db"))
    return "changed" if old else "new"


def check_case(case, args, root, tmp):
    path, data = golden_paths(root, case)
    if not path.exists():
        return ["no golden answer; run record"], []
    if "half" in case:
        return check_swap(case, args, path, data, Path(tmp) / case["name"].replace("/", "-"))
    want = json.loads(path.read_text())
    if setup(case) != {k: want[k] for k in ("config", "with_backups") if k in want}:
        return ["the case changed since it was recorded; run record"], []
    if (want["env"], "disk" in want, sorted(want.get("db", {})), "cross" in want, want.get("kill", False), want.get("s3")) != (
            case.get("env", {}), case["disk"] and not case.get("kill"), sorted(case.get("db", [])), "cross" in case, case.get("kill", False), case.get("s3")):
        return ["the case changed since it was recorded; run record"], []
    listed = [e for e in args.exceptions if e["case"] == case["name"]]
    mine = [e for e in listed if "go_reads" not in e]
    rig = Path(tmp) / case["name"].replace("/", "-")
    kept = Path(str(rig) + "-kept") if case.get("cross") and args.go else None
    r = run_case(case, args.bin, rig, args.duckdb, False, kept)
    diffs = r["problems"] + compare_steps(want["steps"], r["steps"], "", mine, args.used)
    notes = []
    if "disk" in want and "disk" in r:
        d, notes = compare_disk(want["disk"], r["disk"], mine, args.used)
        diffs += d
    diffs += compare_backups(want, r)
    if want.get("wal") != r.get("wal"):
        diffs.append(f"data/wal: want {clip(want.get('wal'), 400)}, got {clip(r.get('wal'), 400)}")
    if "db" in want and want["db"] != r.get("db"):
        diffs.append("arc.db " + body_diff(*(json.dumps(d, ensure_ascii=False) for d in (want["db"], r.get("db")))))
    if case.get("cross"):
        x = want["cross"]
        runs = [("reads Go's data: ", args.bin, data, x["steps"], want["recorded_at"], mine, mine)]
        if kept and not kept.is_dir() and not r["problems"]:
            diffs.append("Go reads its data: nothing was kept for it")
        if kept and kept.is_dir():
            runs.append(("Go reads its data: ", args.go, kept, mask_stored(x["steps"], want["recorded_at"], case["cross"]), None, (), listed))
        for i, (label, binary, src, steps, recorded, allowed, files) in enumerate(runs):
            g = run_cross(case, binary, f"{rig}-cross{i}", src, args.duckdb, False, recorded)
            diffs += [label + p for p in g["problems"]] + compare_steps(steps, g["steps"], label, allowed, args.used)
            if x.get("wal") != g.get("wal"):
                diffs.append(f"{label}data/wal: want {clip(x.get('wal'), 400)}, got {clip(g.get('wal'), 400)}")
            diffs += [label + d for d in compare_backups(x, g)]
            if "disk" in x and "disk" in g:
                diffs += [label + d for d in compare_disk(x["disk"], g["disk"], files, args.used)[0]]
    return diffs, notes


def pooled(cases, jobs, fn):
    pool = concurrent.futures.ThreadPoolExecutor(jobs)
    try:
        futures = [(c, pool.submit(fn, c)) for c in cases]
        for c, f in futures:
            try:
                yield c, f.result(), None
            except Exception as e:                  # one broken case must not hide the others
                yield c, None, e
    except BaseException:                           # interrupted: do not start the rest
        pool.shutdown(wait=False, cancel_futures=True)
        _reap()
        raise
    pool.shutdown()


def cmd_record(args, cases, root):
    bad = 0
    with tempfile.TemporaryDirectory(prefix="arc-conf-") as tmp:
        tmp = os.path.realpath(tmp)
        for c, r, e in pooled(cases, args.jobs, lambda c: record_case(c, args.go, root, args.duckdb, tmp)):
            bad += e is not None
            print(f"{'ERROR' if e else r:<10}{c['name']}{f'  {type(e).__name__}: {e}' if e else ''}")
    return bad


def cmd_check(args, cases):
    results, exit_code = {}, 0
    args.exceptions = [] if args.reference else load_exceptions(list(halves(load_cases([]))))
    args.used = set()
    with tempfile.TemporaryDirectory(prefix="arc-conf-") as tmp:
        tmp = os.path.realpath(tmp)
        root = args.golden
        if args.live:
            root = Path(tmp) / "live"
            if cmd_record(args, cases, root):
                sys.exit("the live Go run failed")
        cases = list(halves(cases))
        todo = [c for c in cases if c.get("half") != "live" or args.go]
        if len(todo) < len(cases):
            print(f"{len(cases) - len(todo)} live halves of swap cases are not run: they need --go")
        if any("s3" in c for c in todo) and not s3.weed():
            print(f"{sum('s3' in c for c in todo)} cases on S3 are not run: they need SeaweedFS (scripts/fetch-seaweedfs.sh)")
            todo, exit_code = [c for c in todo if "s3" not in c], int(args.strict)
        for c, r, e in pooled(todo, args.jobs, lambda c: check_case(c, args, root, tmp)):
            diffs, notes = r if r else ([f"harness error: {type(e).__name__}: {e}"], [])
            expected = "pass" if args.reference else c["status"]
            verdict = (("ok" if expected == "pass" else "PROMOTE") if not diffs
                       else ("FAIL" if expected == "pass" else "todo"))
            exit_code |= verdict == "FAIL" or e is not None
            results[c["name"]] = {"verdict": verdict, "diffs": diffs, "notes": notes}
            print(f"{verdict:<9}{c['name']}")
            if verdict == "PROMOTE" and os.environ.get("GITHUB_ACTIONS"):
                print(f"::warning::{c['name']} passes now: mark it `pass`")
            if diffs and (verdict == "FAIL" or args.verbose):
                print("".join(f"           {d}\n" for d in diffs[:20]), end="")
            if notes and args.verbose:
                print("".join(f"           note: {d}\n" for d in notes[:20]), end="")
    for e in args.exceptions:
        if "go_reads" in e and not args.go:
            continue                                # nobody looked
        if results.get(e["case"], {}).get("verdict") in ("ok", "PROMOTE") and e["id"] not in args.used:
            print(f"UNUSED   exceptions.toml {e['id']} ({e['case']}): there is no such difference; remove it")
            exit_code = 1
    if not args.reference:
        Path(args.results).write_text(json.dumps(results, indent=1, ensure_ascii=False) + "\n")
    counts = {v: sum(r["verdict"] == v for r in results.values()) for v in ("ok", "FAIL", "PROMOTE", "todo")}
    print(f"\n{counts['ok']} ok, {counts['FAIL']} FAIL, {counts['PROMOTE']} pass but are marked todo, {counts['todo']} not ported")
    return exit_code


def cmd_table(args, cases):
    try:
        results = json.loads(Path(args.results).read_text())
    except FileNotFoundError:
        results = {}
    print(f"| Unit | Cases | Same as Go Arc | Regressed | Not yet ported | Not run |\n|---|---:|---:|---:|---:|---:|")
    total, cases = [0] * 5, list(halves(cases))
    for unit in sorted({c["unit"] for c in cases}):
        vs = [results.get(c["name"], {}).get("verdict") for c in cases if c["unit"] == unit]
        row = [len(vs), sum(v in ("ok", "PROMOTE") for v in vs), vs.count("FAIL"), vs.count("todo"), vs.count(None)]
        total = [a + b for a, b in zip(total, row)]
        print(f"| {unit} | " + " | ".join(map(str, row)) + " |")
    print("| **All** | " + " | ".join(f"**{n}**" for n in total) + " |")
    print(f"\nReference: Go Arc `{REFERENCE}`.")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("command", choices=["record", "check", "table", "list"])
    p.add_argument("filter", nargs="*", help="substrings of unit/case")
    p.add_argument("--bin", help="the engine under test")
    p.add_argument("--go", help="Go Arc, the reference")
    p.add_argument("--live", action="store_true", help="compare with a fresh Go run")
    p.add_argument("--reference", action="store_true", help="--bin is Go Arc itself: every case must pass")
    p.add_argument("--strict", action="store_true", help="fail when cases on S3 cannot run")
    p.add_argument("--duckdb", default=os.environ.get("DUCKDB") or shutil.which("duckdb"))
    p.add_argument("--golden", default=HERE / "golden")
    p.add_argument("--results", default=HERE / "results.json")
    p.add_argument("-j", "--jobs", type=int, default=4)
    p.add_argument("-v", "--verbose", action="store_true", help="also show why todo cases differ")
    args = p.parse_args()
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    cases = load_cases(args.filter)
    if args.command == "list":
        for c in halves(cases):
            print(f"{c['status']:<6}{c['name']:<40}{c.get('about', '')}")
        return 0
    if args.command == "table":
        return cmd_table(args, cases)
    if not cases:
        sys.exit("no case matches")
    if (args.command == "record" or args.live) and not args.go:
        sys.exit("--go is required")
    if args.command == "check" and not args.bin:
        sys.exit("--bin is required")
    for what, path in (("--bin", args.bin), ("--go", args.go), ("--duckdb (or $DUCKDB)", args.duckdb or "")):
        if path is not None and not (os.path.isfile(path) and os.access(path, os.X_OK)):
            sys.exit(f"{what}: not an executable file: {path!r}")
    version = subprocess.run([args.duckdb, "--version"], capture_output=True, text=True, timeout=20).stdout
    if not version.startswith("v1.5."):
        sys.exit(f"DuckDB CLI 1.5.x is required, not {version.strip()!r}")
    for conf in ("/etc/arc/arc.toml",):
        if os.path.exists(conf):
            sys.exit(f"{conf} exists and would change every engine's configuration")
    return (cmd_record(args, cases, args.golden) if args.command == "record" else cmd_check(args, cases))


if __name__ == "__main__":
    sys.exit(main() or 0)
