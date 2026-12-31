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
import argparse, atexit, base64, concurrent.futures, datetime, gzip, json, os, re
import shutil, signal, socket, struct, subprocess, sys, tempfile, threading, time
import tomllib
from pathlib import Path

HERE = Path(__file__).resolve().parent
REFERENCE = "047188b2"
ADMIN = "conformance-admin-token-0123456789abcdef"

# ------------------------------------------------------------ normalisation
#
# A rule replaces a value by <kind> only when the value has the right FORM (and,
# for clocks, is near now). A value of the wrong form stays, and so differs.

NOW_SLACK = 900
_RFC = r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d"


def _clock(pattern):
    rx = re.compile(pattern + r"Z")

    def ok(v, offset):
        if not isinstance(v, str) or not rx.fullmatch(v):
            return False
        t = datetime.datetime.fromisoformat(v[:19] + "+00:00").timestamp()
        return abs(t - offset - time.time()) < NOW_SLACK
    return ok


def _rx(pattern):
    rx = re.compile(pattern)
    return lambda v, _: isinstance(v, str) and bool(rx.fullmatch(v))


KINDS = {
    "now_s": _clock(_RFC),                          # RFC 3339, whole seconds
    "now_frac": _clock(_RFC + r"\.\d{1,9}"),        # RFC 3339, fractional
    "go_duration": _rx(r"(\d+h)?(\d+m)?\d+(\.\d+)?(ns|µs|ms|s)"),
    "number": lambda v, _: isinstance(v, (int, float)) and not isinstance(v, bool) and v >= 0,
    "token": _rx(r"[A-Za-z0-9_\-]{43}=?"),          # 32 random bytes, base64url
    "hex": _rx(r"[0-9a-f]+"),
}
# now_any accepts either and is recorded as the one it was, so a change of form shows.
ANY = {"now_any": ("now_s", "now_frac")}
# Applied to any JSON member with this name, at any depth. Query result cells
# are positional, so a column called "time" is never touched.
DEFAULT_RULES = {
    "time": "now_s", "timestamp": "now_s", "uptime": "go_duration",
    "uptime_sec": "number", "execution_time_ms": "number",
    "last_write_ok_at": "now_any", "created_at": "now_any",
    "token": "token", "new_token": "token",
}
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


def normalise_json(text, rules):
    """Mask declared values in place: everything else stays byte for byte."""
    try:
        spans = json_spans(text)
    except (ValueError, RecursionError):
        return text
    parts, at = [], 0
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
            if KINDS[form](v, int(offset or 0)):
                parts += [text[at:start], f'"<{form}{plus}{offset}>"']
                at = end
                break
    return "".join(parts) + text[at:]


# ----------------------------------------------------------------- msgpack

def mp_encode(v):
    if v is None: return b"\xc0"
    if v is True: return b"\xc3"
    if v is False: return b"\xc2"
    if isinstance(v, int):
        if 0 <= v < 128: return struct.pack("B", v)
        if -32 <= v < 0: return struct.pack("b", v)
        if v >= 0:
            for lim, tag, f in ((1 << 8, b"\xcc", ">B"), (1 << 16, b"\xcd", ">H"),
                                (1 << 32, b"\xce", ">I"), (1 << 64, b"\xcf", ">Q")):
                if v < lim: return tag + struct.pack(f, v)
        for lim, tag, f in ((1 << 7, b"\xd0", ">b"), (1 << 15, b"\xd1", ">h"),
                            (1 << 31, b"\xd2", ">i"), (1 << 63, b"\xd3", ">q")):
            if -lim <= v: return tag + struct.pack(f, v)
    if isinstance(v, float): return b"\xcb" + struct.pack(">d", v)
    if isinstance(v, str):
        b = v.encode()
        n = len(b)
        head = (bytes([0xa0 | n]) if n < 32 else b"\xd9" + struct.pack(">B", n) if n < 256
                else b"\xda" + struct.pack(">H", n) if n < 65536 else b"\xdb" + struct.pack(">I", n))
        return head + b
    if isinstance(v, list):
        n = len(v)
        head = bytes([0x90 | n]) if n < 16 else b"\xdc" + struct.pack(">H", n) if n < 65536 else b"\xdd" + struct.pack(">I", n)
        return head + b"".join(map(mp_encode, v))
    if isinstance(v, dict):
        if set(v) == {"$bin"}:                      # {"$bin": "00ff"} -> msgpack bin
            b = bytes.fromhex(v["$bin"])
            return b"\xc4" + struct.pack(">B", len(b)) + b
        n = len(v)
        head = bytes([0x80 | n]) if n < 16 else b"\xde" + struct.pack(">H", n)
        return head + b"".join(mp_encode(k) + mp_encode(x) for k, x in v.items())
    raise ValueError(f"cannot encode {v!r}")


# -------------------------------------------------------------------- HTTP

class Response:
    def __init__(self, status, headers, body, trailers, framing):
        self.status, self.headers, self.body = status, headers, body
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
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as s:
        s.sendall("\r\n".join(lines).encode() + b"\r\n\r\n" + body)
        with s.makefile("rb") as f:
            first = f.readline().decode("latin-1").split(" ", 2)
            if len(first) < 2 or not first[0].startswith("HTTP/1."):
                raise OSError(f"malformed status line {first!r}")
            status, hs, trailers = int(first[1]), _header_lines(f), []
            h = dict(hs)
            if method == "HEAD" or status in (204, 304):
                data, framing = b"", "none"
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
    if h.get("content-encoding") == "gzip":
        data = gzip.decompress(data)
    return Response(status, hs, data, trailers, framing)


# ------------------------------------------------------------------ engines

LIVE, LIVE_LOCK = set(), threading.Lock()
HANDED_OUT = set()


def free_port():
    with LIVE_LOCK:
        while True:
            with socket.socket() as s:
                s.bind(("127.0.0.1", 0))
                p = s.getsockname()[1]
            if p not in HANDED_OUT:
                HANDED_OUT.add(p)
                return p


class Engine:
    """One server process in its own directory; every path default is relative,
    so the directory isolates config, storage, SQLite and temp files."""

    def __init__(self, binary, rig, env):
        self.binary, self.rig, self.proc = str(Path(binary).resolve()), Path(rig), None
        self.port = free_port()
        self.env = {
            "PATH": "/usr/bin:/bin", "HOME": str(rig), "TZ": "UTC", "LANG": "en_US.UTF-8",
            "ARC_TELEMETRY_ENABLED": "false", "ARC_SERVER_HOST": "127.0.0.1",
            "ARC_AUTH_BOOTSTRAP_TOKEN": ADMIN, **env, "ARC_SERVER_PORT": str(self.port)}
        self.rig.mkdir(parents=True, exist_ok=True)

    def start(self, timeout=30):
        with open(self.rig / "server.log", "ab") as log:
            self.proc = subprocess.Popen([self.binary], cwd=self.rig, env=self.env, stdin=subprocess.DEVNULL,
                                         stdout=log, stderr=log, start_new_session=True)
        with LIVE_LOCK:
            LIVE.add(self)
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if self.proc.poll() is not None:
                raise OSError(f"server exited with {self.proc.returncode} at startup: {self.log_tail()}")
            try:
                if http(self.port, "GET", "/ready", {}, b"", 2).status == 200:
                    return self
            except (OSError, ValueError):
                pass
            time.sleep(0.03)
        self.stop()
        raise OSError(f"GET /ready did not answer 200 within {timeout}s: {self.log_tail()}")

    def stop(self, sig=signal.SIGTERM):
        """Returns an error text if the server did not stop cleanly."""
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
            p.kill()
            p.wait()
            return "server ignored SIGTERM for 45s"
        if sig == signal.SIGTERM and p.returncode not in (0, -signal.SIGTERM):
            return f"exit status {p.returncode} after SIGTERM"
        return None

    def log_tail(self):
        try:
            return (self.rig / "server.log").read_bytes()[-600:].decode(errors="replace").strip()
        except OSError:
            return ""


@atexit.register
def _reap():
    for e in list(LIVE):
        if e.proc and e.proc.poll() is None:
            e.proc.kill()


# --------------------------------------------------------------------- disk

FLUSH_STAMP = re.compile(r"_\d{8}_\d{6}_\d{9}(?=[_.])")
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


def snapshot(root, cli):
    """Every file under the storage root: Parquet by content, the rest as text."""
    files, stmts, parquet = [], [], []
    for p in sorted(Path(root).rglob("*")):
        if not p.is_file():
            continue
        entry = {"path": FLUSH_STAMP.sub("_<flush>", str(p.relative_to(root)))}
        files.append(entry)
        if p.suffix != ".parquet":
            entry["text"] = normalise_json(p.read_bytes().decode(errors="backslashreplace"), {})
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
            f"SELECT to_json(list(k)) FROM (SELECT decode(key) AS key, CASE WHEN decode(key)='ARROW:schema' "
            f"THEN '<present>' ELSE decode(value) END AS value FROM parquet_kv_metadata({f}) ORDER BY 1) k",
            f"SELECT to_json(list(i)) FROM (SELECT created_by, format_version, (SELECT list(DISTINCT encodings "
            f"ORDER BY encodings) FROM parquet_metadata({f})) AS encodings FROM parquet_file_metadata({f})) i",
        ]
    cells = duck(cli, stmts) if stmts else []
    for n, entry in enumerate(parquet):
        for i, key in enumerate(("schema", "rows", "columns", "key_value", "info")):
            entry[key] = cells[n * 5 + i]
        if not entry["path"].startswith("_schema/"):
            # Go Arc orders a data file's columns by map iteration, so it varies
            # from run to run. The anchors under _schema/ have a fixed order.
            if all(c["num_children"] is None for c in entry["schema"][1:]):
                entry["schema"][1:] = sorted(entry["schema"][1:], key=lambda c: c["name"])
            entry["columns"].sort(key=lambda c: (c["row_group_id"], c["path_in_schema"]))
    return sorted(files, key=lambda e: (e["path"], json.dumps(e, sort_keys=True)))


# -------------------------------------------------------------------- cases

STEP_KEYS = {"req", "auth", "headers", "body", "json", "msgpack", "hex", "gzip", "status", "capture",
             "normalise", "sql", "db", "lp", "flush", "restart", "note"}
CASE_KEYS = {"id", "status", "about", "env", "disk", "step", "cross", "keep_db"}


def load_cases(patterns):
    cases = []
    for path in sorted((HERE / "cases").glob("*.toml")):
        doc = tomllib.loads(path.read_text())
        for c in doc["case"]:
            where = f"{path.name}: {c.get('id')}"
            c["unit"] = doc["unit"]
            c["name"] = f"{c['unit']}/{c['id']}"
            if set(c) - CASE_KEYS - {"unit", "name"} or c.get("status") not in ("pass", "todo"):
                sys.exit(f"{where}: bad keys or status {sorted(set(c) - CASE_KEYS)}")
            for s in c["step"] + c.get("cross", []):
                if set(s) - STEP_KEYS:
                    sys.exit(f"{where}: unknown step keys {sorted(set(s) - STEP_KEYS)}")
                for kind in s.get("normalise", {}).values():
                    if not isinstance(kind, list) and kind.partition("+")[0] not in {**KINDS, **ANY}:
                        sys.exit(f"{where}: unknown normaliser {kind}")
            if any(c["name"] == o["name"] for o in cases):
                sys.exit(f"{where}: duplicate id")
            cases.append(c)
    return [c for c in cases if not patterns or any(p in c["name"] for p in patterns)]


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
    elif "lp" in step:
        req, body = req or "POST /api/v1/write/line-protocol", step["lp"].strip("\n").encode()
    elif step.get("flush"):
        req = "POST /api/v1/write/line-protocol/flush"
    elif "msgpack" in step:
        req = req or "POST /api/v1/write/msgpack"
        headers["Content-Type"] = "application/msgpack"
        body = mp_encode(json.loads(step["msgpack"]))
    elif "json" in step:
        headers["Content-Type"], body = "application/json", step["json"].encode()
    elif "hex" in step:
        body = bytes.fromhex(step["hex"])
    elif "body" in step:
        body = step["body"].encode()
    if step.get("gzip"):
        body = gzip.compress(body, mtime=0)
    auth = step.get("auth", "admin")
    if auth != "none":
        headers["Authorization"] = "Bearer " + ("${admin}" if auth == "admin" else auth)
    headers.update(step.get("headers", {}))
    method, _, path = req.partition(" ")
    return method, path, headers, body


def text_or_b64(prefix, b):
    try:
        return {prefix: b.decode()}
    except UnicodeDecodeError:
        return {prefix + "_b64": base64.b64encode(b).decode()}


class Mismatch(Exception):
    """The step's own `status` did not hold: the case does not test what it says."""


def run_steps(engine, steps, variables, rig, strict):
    out = []
    subst = lambda s: re.sub(r"\$\{(\w+)\}", lambda m: str(variables.get(m[1], m[0])), s)
    for n, step in enumerate(steps):
        if "restart" in step:
            err = engine.stop(signal.SIGKILL if step["restart"] == "kill" else signal.SIGTERM)
            engine.start()
            out.append({"restart": step["restart"], "error": err})
            continue
        method, path, headers, body = build_request(step)
        rec = {"request": {"method": method, "path": path, "headers": headers, **text_or_b64("body", body)}}
        out.append(rec)
        try:
            sent = subst(body.decode()).encode()
        except UnicodeDecodeError:
            sent = body
        try:
            r = http(engine.port, method, subst(path), {k: subst(v) for k, v in headers.items()}, sent)
        except (OSError, ValueError, EOFError) as e:
            rec["error"] = f"{type(e).__name__}: {e}"
            if strict:
                raise Mismatch(f"step {n + 1}: {rec['error']}")
            continue
        body_rec = text_or_b64("body", r.body)
        if "body" in body_rec:
            text = body_rec["body"].replace(str(rig), "${rig}").replace(str(engine.port), "${port}")
            for name, path_ in step.get("capture", {}).items():
                try:
                    v = json.loads(text)
                    for part in path_.split("."):
                        v = v[int(part)] if isinstance(v, list) else v[part]
                    variables[name] = v
                except (ValueError, KeyError, IndexError, TypeError):
                    pass                            # the diff reports the body
            body_rec["body"] = normalise_json(text, step.get("normalise", {}))
        rec["response"] = {
            "status": r.status,
            "headers": sorted([k, v] for k, v in r.headers if k not in IGNORED_HEADERS),
            "trailers": sorted(map(list, r.trailers)), "framing": r.framing, **body_rec}
        if strict and "status" in step and r.status != step["status"]:
            raise Mismatch(f"step {n + 1} {method} {path}: expected {step['status']}, got {r.status}: {r.body[:300]!r}")
    return out


def run_case(case, binary, rig, cli, strict, keep_data=None):
    """Steps on a fresh server, then stop it and read what it left on disk."""
    result, variables = {}, {"admin": ADMIN}
    engine = Engine(binary, rig, case.get("env", {}))
    try:
        engine.start()
        result["steps"] = run_steps(engine, case["step"], variables, rig, strict)
        result["stop_error"] = engine.stop()
        if case.get("disk"):
            result["disk"] = snapshot(Path(rig) / "data/arc", cli)
        if keep_data:
            copy_data(Path(rig) / "data", keep_data, case.get("keep_db"))
    finally:
        engine.stop()
    return result


def copy_data(src, dst, db):
    shutil.rmtree(dst, ignore_errors=True)
    if (src / "arc").is_dir():
        shutil.copytree(src / "arc", Path(dst) / "arc")
    for f in src.glob("arc.db*") if db else ():
        Path(dst).mkdir(parents=True, exist_ok=True)
        shutil.copy2(f, dst)


def run_cross(case, binary, rig, data, strict):
    """The case's cross steps on a data directory some engine left behind."""
    shutil.copytree(data, Path(rig) / "data")
    engine = Engine(binary, rig, case.get("env", {}))
    try:
        engine.start()
        return run_steps(engine, case["cross"], {"admin": ADMIN}, rig, strict)
    finally:
        engine.stop()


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


def load_exceptions(cases):
    """exceptions.toml: the only place where an engine may word an error unlike Go Arc."""
    path = HERE / "exceptions.toml"
    out = tomllib.loads(path.read_text()).get("exception", []) if path.exists() else []
    names = {c["name"] for c in cases}
    for n, e in enumerate(out):
        where = f"exceptions.toml #{n + 1}"
        if set(e) != {"case", "go", "blood", "spec", "reason"} or not all(e.values()):
            sys.exit(f"{where}: needs case, go, blood, spec and reason")
        if e["case"] not in names:
            sys.exit(f"{where}: no case {e['case']}")
        spec = HERE.parent / e["spec"]
        if not spec.is_file() or e["case"] not in spec.read_text():
            sys.exit(f"{where}: {e['spec']} does not record a difference for {e['case']}")
        e["id"] = n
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
        tag += f" {w['request']['method']} {w['request']['path']}"
        if w["request"] != g.get("request", w["request"]):
            diffs.append(f"{tag}: the case changed since it was recorded; run record")
            continue
        if "response" not in g:
            diffs.append(f"{tag}: {g.get('error')}")
            continue
        a, b = w["response"], g["response"]
        if a["status"] != b["status"]:
            diffs.append(f"{tag}: status want {a['status']}, got {b['status']}: {clip(b.get('body', ''))}")
            continue
        for part in ("headers", "trailers"):
            left, right = list(a[part]), list(b[part])      # repeated headers count
            for item in a[part]:
                if item in right:
                    left.remove(item)
                    right.remove(item)
            diffs += [f"{tag}: {part[:-1]} want {k}: {v}" for k, v in left]
            diffs += [f"{tag}: {part[:-1]} got {k}: {v}" for k, v in right]
        x, y = (r.get("body", r.get("body_b64")) for r in (a, b))
        if x != y:
            allowed, used_now = allow(x, exceptions) if "body" in a else (x, [])
            if allowed == y:
                used.update(used_now)
            else:
                diffs.append(f"{tag}: {body_diff(x, y)}")
    return diffs


def compare_disk(want, got):
    diffs, notes = [], []
    a, b = [e["path"] for e in want], [e["path"] for e in got]
    if a != b:
        return [f"disk: files want {clip(a, 400)}, got {clip(b, 400)}"], notes
    for w, g in zip(want, got):
        for key in w:
            if w[key] == g.get(key):
                continue
            text = f"disk {w['path']}: {key} want {clip(w[key], 300)}, got {clip(g.get(key), 300)}"
            (notes if key == "info" else diffs).append(text)
    return diffs, notes


# ----------------------------------------------------------------- commands

def golden_paths(root, case):
    base = Path(root) / case["unit"] / case["id"]
    return base.with_suffix(".json"), Path(str(base) + ".data")


def record_case(case, go, root, cli, tmp):
    rig = Path(tmp) / case["name"].replace("/", "-")
    path, data = golden_paths(root, case)
    kept = Path(str(rig) + "-kept") if case.get("cross") else None
    r = run_case(case, go, rig, cli, True, kept)
    if r["stop_error"]:
        raise Mismatch(r["stop_error"])
    doc = {"case": case["name"], "about": case.get("about", ""), "reference": REFERENCE,
           "env": case.get("env", {}), "steps": r["steps"]}
    if "disk" in r:
        doc["disk"] = r["disk"]
    if kept:
        doc["cross"] = run_cross(case, go, str(rig) + "-cross", kept, True)
    old = json.loads(path.read_text()) if path.exists() else None
    if old == doc and (not kept or data.is_dir()):
        return "unchanged"                          # keep timestamps out of the git history
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc, indent=1, ensure_ascii=False) + "\n")
    if kept:
        copy_data(kept, data, case.get("keep_db"))
    return "changed" if old else "new"


def check_case(case, args, root, tmp):
    path, data = golden_paths(root, case)
    if not path.exists():
        return ["no golden answer; run record"], []
    want = json.loads(path.read_text())
    if (want["env"], "disk" in want, "cross" in want) != (case.get("env", {}), bool(case.get("disk")), "cross" in case):
        return ["the case changed since it was recorded; run record"], []
    mine = [e for e in args.exceptions if e["case"] == case["name"]]
    rig = Path(tmp) / case["name"].replace("/", "-")
    kept = Path(str(rig) + "-kept") if case.get("cross") and args.go else None
    diffs, notes = [], []
    try:
        r = run_case(case, args.bin, rig, args.duckdb, False, kept)
        diffs += compare_steps(want["steps"], r["steps"], "", mine, args.used)
        if r["stop_error"]:
            diffs.append(f"stop: {r['stop_error']}")
        if "disk" in want:
            d, notes = compare_disk(want["disk"], r["disk"])
            diffs += d
    except (OSError, subprocess.SubprocessError) as e:
        return [clip(str(e), 700)], notes
    if case.get("cross"):
        pairs = [("reads Go's data: ", args.bin, data)]
        if kept:
            pairs.append(("Go reads its data: ", args.go, kept))
        for i, (label, binary, src) in enumerate(pairs):
            try:
                got = run_cross(case, binary, f"{rig}-cross{i}", src, False)
                diffs += compare_steps(want["cross"], got, label, () if binary == args.go else mine, args.used)
            except OSError as e:
                diffs.append(label + clip(str(e), 700))
    return diffs, notes


def pooled(cases, jobs, fn):
    with concurrent.futures.ThreadPoolExecutor(jobs) as pool:
        futures = [(c, pool.submit(fn, c)) for c in cases]
        for c, f in futures:
            try:
                yield c, f.result(), None
            except Exception as e:                  # one broken case must not hide the others
                yield c, None, e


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
    args.exceptions = [] if args.reference else load_exceptions(load_cases([]))
    args.used = set()
    with tempfile.TemporaryDirectory(prefix="arc-conf-") as tmp:
        tmp = os.path.realpath(tmp)
        root = args.golden
        if args.live:
            root = Path(tmp) / "live"
            if cmd_record(args, cases, root):
                sys.exit("the live Go run failed")
        for c, r, e in pooled(cases, args.jobs, lambda c: check_case(c, args, root, tmp)):
            diffs, notes = r if r else ([f"harness error: {type(e).__name__}: {e}"], [])
            expected = "pass" if args.reference else c["status"]
            verdict = (("ok" if expected == "pass" else "PROMOTE") if not diffs
                       else ("FAIL" if expected == "pass" else "todo"))
            exit_code |= verdict == "FAIL" or (args.strict and verdict == "PROMOTE") or e is not None
            results[c["name"]] = {"verdict": verdict, "diffs": diffs, "notes": notes}
            print(f"{verdict:<9}{c['name']}")
            if diffs and (verdict == "FAIL" or args.verbose):
                print("".join(f"           {d}\n" for d in diffs[:20]), end="")
            if notes and args.verbose:
                print("".join(f"           note: {d}\n" for d in notes[:20]), end="")
    for e in args.exceptions:
        if results.get(e["case"], {}).get("verdict") in ("ok", "PROMOTE") and e["id"] not in args.used:
            print(f"UNUSED   exceptions.toml #{e['id'] + 1} ({e['case']}): the answer is already the same; remove it")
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
    total = [0] * 5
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
    p.add_argument("--strict", action="store_true", help="fail when a todo case passes")
    p.add_argument("--duckdb", default=os.environ.get("DUCKDB") or shutil.which("duckdb"))
    p.add_argument("--golden", default=HERE / "golden")
    p.add_argument("--results", default=HERE / "results.json")
    p.add_argument("-j", "--jobs", type=int, default=4)
    p.add_argument("-v", "--verbose", action="store_true", help="also show why todo cases differ")
    args = p.parse_args()
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    cases = load_cases(args.filter)
    if args.command == "list":
        for c in cases:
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
    if any(c.get("disk") for c in cases) and not args.duckdb:
        sys.exit("a DuckDB CLI is required: set $DUCKDB")
    for conf in ("/etc/arc/arc.toml",):
        if os.path.exists(conf):
            sys.exit(f"{conf} exists and would change every engine's configuration")
    return (cmd_record(args, cases, args.golden) if args.command == "record" else cmd_check(args, cases))


if __name__ == "__main__":
    sys.exit(main() or 0)
