#!/usr/bin/env python3
"""What Go Arc has and this port does not: routes, settings, headers, metrics, log messages, and what the specs leave open.

    python3 scripts/gaps.py --go-repo ../arc [--go GO_BINARY --bin target/arc --license FILE]

Without the two servers only the sources are compared. With them each route is asked for with no token and with
tokens that may only read, write or delete, never as an administrator, and the port is started once for each setting.
Both get directories of their own, and Go Arc no telemetry. The tables go into docs/gaps.md between its markers; the text around
them is written by hand. The full lists go to target/gaps/. Python 3.11+, standard library only.
"""
import argparse
import http.client
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

COMMIT = "047188b2"
ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "target" / "gaps"
ADMIN = "gaps-administrator-token-0123456789abcdef"
# A route or setting that begins so belongs to what this port leaves out on purpose.
UNPLANNED = [
    ("clustering", r"/api/v1/(cluster|rehome|reconciliation|internal)\b|(cluster|reconciliation)\."),
    ("edge sync", r"/api/v1/(sync|sync-spokes|spoke-sync|bundle-import)\b|edge_sync\."),
    ("Flight SQL", r"/api/v1/flight|flight_sql\."),
    ("telemetry", r"telemetry\."),
]
RBAC = r"/api/v1/rbac\b|/api/v1/auth/tokens/:id/(teams|permissions)"


def unplanned(name):
    return next((what for what, rx in UNPLANNED if re.match(rx, name)), None)


# ---- sources ----

def go_sources(repo):
    def git(*a):
        return subprocess.run(["git", "-C", repo, *a], capture_output=True, text=True, check=True).stdout
    names = [f for f in git("ls-tree", "-r", "--name-only", COMMIT, "cmd/arc", "internal").split() if f.endswith(".go") and not f.endswith("_test.go")]
    return {f: git("show", f"{COMMIT}:{f}") for f in names}


def port_sources():
    files = [f for d in ("pkg", "app") for f in sorted((ROOT / d).rglob("*.blood")) if not f.name.endswith("_tests.blood") and "vendor" not in f.parts]
    return {str(f.relative_to(ROOT)): f.read_text() for f in files}


def go_routes(src):
    """(method, path) -> file. Follows `x := app.Group("/prefix")` inside one function, and functions that register for others."""
    consts = {m[1]: m[2] for t in src.values() for m in re.finditer(r'^\s*(?:const\s+)?(\w+)\s*(?:string)?\s*=\s*"(/[^"]*)"', t, re.M)}
    out, odd = {}, []
    for f, text in src.items():
        for fn in re.split(r"(?m)^(?=func )", text):
            groups, local = {}, {}

            def value(e):
                s = ""
                for part in re.split(r"\s*\+\s*", e.strip()):
                    name = part.split(".")[-1]
                    s2 = part[1:-1] if re.fullmatch(r'"[^"]*"', part) else local.get(name, consts.get(name))
                    if s2 is None:
                        return None
                    s += s2
                return s

            helper = re.search(r"(\w+) := func\(path string", fn)
            for line in fn.split("\n"):
                if line.strip().startswith("//"):
                    continue
                if m := re.match(r'\s*(\w+)\s*:?=\s*"(/[^"]*)"', line):
                    local[m[1]] = m[2]
                if m := re.search(r"(\w+)\s*:?=\s*([\w.]+)\.Group\(\s*([^,)]+)", line):
                    groups[m[1]] = groups.get(m[2], "") + (value(m[3]) or "?")
                    continue
                if helper and (m := re.match(rf'\s*{helper[1]}\("(/[^"]+)"', line)):
                    out[("GET", m[1])] = f
                    continue
                m = re.search(r"\b([\w.]+)\.(Get|Post|Put|Delete|Patch|All)\(\s*([^,]+),", line)
                if not m or not (m[1] in groups or re.search(r"(?i)(app|router)$", m[1])) or m[3].strip() == "path":
                    continue
                path = value(m[3])
                if path is None:
                    odd.append(f"{f}: {line.strip()}")
                    continue
                out.setdefault((m[2].upper(), (groups.get(m[1], "") + path).rstrip("/") or "/"), f)
    return out, odd


def port_routes(src):
    out, odd = {}, []
    for f, text in src.items():
        local = dict(re.findall(r'let (\w+) = "(/[^"]*)"', text))
        for m in re.finditer(r'\bb\.add(?:_inline|_rest)?\(\.(\w+), ("[^"]*"|\w+), \w+(?:, \.(\w+))?', text):
            path = m[2].strip('"') if m[2].startswith('"') else local.get(m[2])
            if path is None:
                # A loop over a list of routes.
                block = text[text.rfind("for (", 0, m.start()):m.start()]
                found = re.findall(r'\("(/[^"]*)", \w+(?:, (?:server\.Access)?\.?(\w+))?', block)
                out.update({(m[1].upper(), p): f for p, _ in found})
                if not found:
                    odd.append(f"{f}: {m[0]}")
                continue
            path = re.sub(r"\$\{?(\w+)\}?", lambda v: local.get(v[1], v[0]), path)
            out[(m[1].upper(), path)] = f
    return out, odd


def settings_of():
    """Each key of docs/spec/config-keys.md with its type, default and unit."""
    out, unit = [], ""
    for line in (ROOT / "docs/spec/config-keys.md").read_text().split("\n"):
        if line.startswith("## "):
            unit = line[3:]
        if m := re.match(r"\| `([a-z0-9_.]+)` \| `ARC_\w+` \| ([\w\[\]]+) \| (.*?) \| (.*?) \|", line):
            out.append((m[1], m[2], m[3].strip("`"), unit))
    return out


def reads_of(src, keys):
    """The keys that code outside of the loader names, with the file. Only says that it is read, not what it does."""
    out = {}
    literals = {}
    for f, text in src.items():
        # The list of all keys is no use of them. Neither are the lists of what is refused or has no effect.
        if f.endswith("arc_config/keys.blood") or "arc_config" not in f + text:
            continue
        text = re.sub(r"priv const (NOT_PORTED|IDLE|WITHOUT_EFFECT)\b.*?\n?\](?=\n)", "", text, flags=re.S)
        for lit in re.findall(r'\.(?:flag|text|int|size|list|float|number|positive_duration|duration|uint)\(\s*"([^"]+)"|\("?[a-z]*"([a-z0-9_]+\.[a-z0-9_.]+)"|seconds\(s, "([^"]+)"|"([a-z0-9_$]+\.[a-z0-9_.$]+)"', text):
            literals.setdefault(next(x for x in lit if x), f)
    for lit, f in literals.items():
        if "$" in lit:
            # `$unit.enabled` says too little.
            if "_" not in lit.split(".")[-1]:
                continue
            # What stands for the variable has to be a text of its own in the same unit or the app.
            rx = re.compile(re.sub(r"\\\$\w+", "([a-z0-9_.]+)", re.escape(lit)))
            near = "\n".join(t for g, t in src.items() if g.split("/")[:2] == f.split("/")[:2] or g.startswith("app/"))
            for k in keys:
                if (m := rx.fullmatch(k)) and all(f'"{part}"' in near for part in m.groups()):
                    out.setdefault(k, f)
        elif lit in keys:
            out[lit] = f
    return out


def without_comments(text):
    return re.sub(r"(?m)^\s*//.*$", "", text)


def headers_of(src):
    out = {}
    for f, text in src.items():
        for h in re.findall(r'"((?:X|x)-[A-Za-z-]+|Arc-[A-Za-z-]+)"', without_comments(text)):
            out.setdefault(h.lower(), f)
    return out


def metrics_of(src):
    out = {}
    for f, text in src.items():
        for name in re.findall(r"\barc_[a-z0-9_]*[a-z0-9]\b(?!\.)", without_comments(text)):
            out.setdefault(name, f)
    return out


def unfed_metrics(src):
    """value -> metric, for metrics of which nothing outside of their own package ever changes a value."""
    own = "\n".join(t for f, t in src.items() if f.startswith("pkg/arc_metrics/"))
    families = src["pkg/arc_metrics/families.blood"]
    others = "\n".join(without_comments(t) for f, t in src.items() if not f.startswith("pkg/arc_metrics/"))
    family = {}
    at = ""
    for line in families.split("\n"):
        at = m[1] if (m := re.search(r'"(arc_[a-z0-9_]+)', line)) else at
        for name in re.findall(r"\b[A-Z][A-Z0-9_]{3,}\b", line):
            family.setdefault(name, at)
    others += "\n".join(re.findall(r"(?:Metrics\.(?:add|set)\(|raise\(cells\[)(\w+)", own))
    fed = {n for n in re.findall(r"(?m)^pub const ([A-Z0-9_]+):", own) if re.search(rf"\b{n}\b", others)}
    names = {family[n] for n in family} - {family[n] for n in fed if n in family}
    out = {n: f for n, f in family.items() if f in names}
    observed = set(re.findall(r"\.observe\(\.(\w+)", own + others))
    return out | {h: name for name, h in re.findall(r'p\.histogram\("(\w+)".*?\.(\w+)\)', families) if h not in observed}


def go_messages(src):
    """(level, text, file) for what Go Arc logs at Warn or above."""
    out = []
    for f, text in src.items():
        text = without_comments(text)
        for m in re.finditer(r"\.(Warn|Error|Fatal)\(\)", text):
            # The chain of one statement ends at the first message after it.
            part = text[m.end():m.end() + 1500]
            end = re.search(r'\.Msgf?\(\s*"((?:[^"\\]|\\.)*)"', part)
            other = re.search(r"\.(Trace|Debug|Info|Warn|Error|Fatal)\(\)", part)
            if end and not (other and other.start() < end.start()):
                out.append((m[1], end[1].replace('\\"', '"'), f))
    return out


WORD = re.compile(r"[a-z0-9_]{3,}")


def like(text, pool):
    """How near the nearest message of the port is, from 0 to 1: shared words over all words."""
    a = set(WORD.findall(text.lower()))
    return max(((len(a & b) / len(a | b), t) for t, b in pool if a & b), default=(0, ""))


# ---- servers ----

class Server:
    """One server in an empty directory. `log` is what it printed."""

    def __init__(self, binary, port, more, token=True):
        self.dir = tempfile.TemporaryDirectory(prefix="arc-gaps-")
        d = self.dir.name
        self.port = port
        env = {
            "PATH": os.environ.get("PATH", ""), "HOME": d, "ARC_TELEMETRY_ENABLED": "false", "ARC_SERVER_HOST": "127.0.0.1", "ARC_SERVER_PORT": str(port), "ARC_LOG_FORMAT": "json",
            "ARC_STORAGE_LOCAL_PATH": f"{d}/data", "ARC_AUTH_DB_PATH": f"{d}/arc.db", "ARC_DATABASE_TEMP_DIRECTORY": f"{d}/tmp", "ARC_COMPACTION_TEMP_DIRECTORY": f"{d}/compaction",
            "ARC_BACKUP_LOCAL_PATH": f"{d}/backups", "ARC_WAL_DIRECTORY": f"{d}/wal", "ARC_MQTT_DB_PATH": f"{d}/arc.db",
        } | ({"ARC_AUTH_BOOTSTRAP_TOKEN": ADMIN} if token else {}) | more
        self.out = open(f"{d}/out", "w+")
        self.process = subprocess.Popen([binary], cwd=d, env=env, stdout=self.out, stderr=subprocess.STDOUT)

    def up(self, seconds=60):
        end = time.time() + seconds
        while time.time() < end and self.process.poll() is None:
            try:
                self.ask("GET", "/health")
                return True
            except OSError:
                time.sleep(0.02)
        return False

    def ask(self, method, path, body="", token=None, more={}):
        c = http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)
        c.request(method, path, body, {"Content-Type": "application/json"} | ({"Authorization": f"Bearer {token}"} if token else {}) | more)
        r = c.getresponse()
        answer = r.status, r.read().decode("utf-8", "replace"), {k.lower() for k, _ in r.getheaders()}
        c.close()
        return answer

    def log(self):
        return Path(self.dir.name, "out").read_text(errors="replace")

    def close(self):
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGTERM)
            try:
                self.process.wait(40)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
        self.out.close()
        self.dir.cleanup()


def switches(license_file):
    on = ["tiered_storage", "governance", "query_management", "audit_log", "backup", "mqtt", "delete", "retention", "continuous_query", "compaction"]
    return {f"ARC_{k.upper()}_ENABLED": "true" for k in on} | ({"ARC_LICENSE_FILE_PATH": str(license_file)} if license_file else {})


def refusal(answer):
    """What a login check says, or None when the request got past it. Licenses and single tables refuse with 403 too."""
    status, body, _ = answer
    if status == 401:
        return "token"
    m = re.search(r"[Pp]ermission denied: (\w+) (?:permission )?required|no (\w+) permission", body) if status == 403 else None
    return (m[1] or m[2]) if m else None


def levels(server, routes):
    """(method, path) -> who may use it, or None when the server does not have it."""
    tokens = {}
    for right in ("read", "write", "delete"):
        status, body, _ = server.ask("POST", "/api/v1/auth/tokens", json.dumps({"name": f"gaps-{right}", "permissions": [right]}), ADMIN)
        if status not in (200, 201):
            sys.exit(f"no {right} token: {status} {body}")
        tokens[right] = json.loads(body)["token"]
    out = {}
    for method, pattern in sorted(routes):
        path = re.sub(r":\w+", "999999", pattern).replace("*", "x")
        verb = "GET" if method == "ALL" else method
        bare = server.ask(verb, path)
        by = {right: server.ask(verb, path, token=t) for right, t in tokens.items()}
        if any(s in (404, 405) and ("Cannot " in b or "Method Not Allowed" in b) for s, b, _ in by.values()):
            out[(method, pattern)] = None
            continue
        passed = [r for r in tokens if refusal(by[r]) is None]
        if refusal(bare) is None:
            out[(method, pattern)] = "anyone"
        elif len(passed) == len(tokens):
            out[(method, pattern)] = "any token"
        else:
            out[(method, pattern)] = "/".join(passed) or "admin"
    return out


def work(server):
    """The same small jobs for both servers. Returns the series of /metrics that changed, and the messages of the log."""
    def series():
        text = server.ask("GET", "/metrics", token=ADMIN)[1]
        return {m[1]: float(m[2]) for m in re.finditer(r"(?m)^(arc_\S+) (\S+)$", text) if "_bucket{" not in m[1]}
    before = series()
    hour = time.time_ns() // 3600_000_000_000 * 3600_000_000_000
    for n in range(6):
        lines = "\n".join(f"m,host=h{i % 7} v={i}.5,n={i}i {hour - (n % 2 + 2) * 3600_000_000_000 + i * 1000_000}" for i in range(500))
        server.ask("POST", "/api/v1/write/line-protocol", lines, ADMIN, {"x-arc-database": "gaps"})
        server.ask("POST", "/api/v1/write/line-protocol/flush", token=ADMIN)
    jobs = [
        ("POST", "/api/v1/write/line-protocol", "no line protocol"), ("POST", "/api/v1/write/msgpack", "no messagepack"), ("POST", "/api/v1/write/tle", "no tle"),
        ("POST", "/api/v1/query", '{"sql":"SELECT count(*), avg(v) FROM gaps.m"}'), ("POST", "/api/v1/query", '{"sql":"SELECT nothing FROM gaps.m"}'), ("POST", "/api/v1/query", '{"sql":"SHOW TABLES FROM gaps"}'),
        ("POST", "/api/v1/query", '{"sql":"SELECT * FROM gaps.m WHERE time > now() - INTERVAL 1 DAY LIMIT 5"}'), ("POST", "/api/v1/query/arrow", '{"sql":"SELECT * FROM gaps.m LIMIT 5"}'),
        ("POST", "/api/v1/query/msgpack", '{"sql":"SELECT * FROM gaps.m LIMIT 5"}'), ("POST", "/api/v1/query/estimate", '{"sql":"SELECT * FROM gaps.m"}'), ("GET", "/api/v1/query/m?database=gaps&limit=5", ""),
        ("GET", "/api/v1/measurements?database=gaps", ""), ("POST", "/api/v1/compaction/trigger", '{"database":"gaps"}'), ("POST", "/api/v1/delete", '{"database":"gaps","measurement":"m","where":"n = 3","confirm":true}'),
        ("POST", "/api/v1/backup", '{}'), ("POST", "/api/v1/tiering/scan", "{}"),
    ]
    answers = {f"{m} {p} {b[:60]}": server.ask(m, p, b, ADMIN)[0] for m, p, b in jobs}
    server.ask("GET", "/api/v1/databases", token="not-a-token")
    time.sleep(12)
    after = series()
    return {k: v for k, v in after.items() if v != before.get(k, 0)}, answers, before


def logged(server):
    """(level, message) of the log so far, without lines of level debug."""
    out = {}
    for line in server.log().split("\n"):
        try:
            e = json.loads(line)
        except ValueError:
            continue
        if isinstance(e, dict) and e.get("level") not in ("debug", "trace", None):
            out.setdefault((e["level"], e.get("message", "")), line[:400])
    return out


REQUEST_HEADERS = [
    ("x-arc-database", "gaps"), ("x-arc-measurement", "other"), ("x-arc-profile", "true"), ("x-arc-freshness", "flush"), ("x-arc-freshness", "gaps"), ("x-arc-wait", "visible"), ("x-arc-wait", "gaps"),
    ("x-arc-decimals", "string"), ("x-arc-decimals", "gaps"), ("x-arc-arrow-compression", "zstd"), ("x-arc-arrow-compression", "gaps"), ("x-arc-arrow-dictionary", "true"), ("x-arc-arrow-dictionary", "gaps"),
    ("accept-encoding", "gzip"), ("accept-encoding", "zstd"), ("x-arc-query-id", "gaps-1"),
]


def with_headers(server):
    """(request, header) -> the status and the headers that come only with this header, for writes and queries."""
    requests = [
        ("write", "POST", "/api/v1/write/line-protocol", "m,host=a v=1.5,n=1i"), ("query", "POST", "/api/v1/query", '{"sql":"SELECT * FROM gaps.m LIMIT 1000"}'),
        ("arrow", "POST", "/api/v1/query/arrow", '{"sql":"SELECT * FROM gaps.m LIMIT 1000"}'), ("msgpack", "POST", "/api/v1/query/msgpack", '{"sql":"SELECT * FROM gaps.m LIMIT 1000"}'),
    ]
    out = {}
    for name, method, path, body in requests:
        plain = server.ask(method, path, body, ADMIN)
        for h, v in REQUEST_HEADERS:
            status, text, heads = server.ask(method, path, body, ADMIN, {h: v})
            fields = ""
            if name == "query" and status == 200 and text.startswith("{"):
                fields = " ".join(sorted(json.loads(text).keys() - json.loads(plain[1]).keys()))
            out[f"{name}, {h}: {v}"] = [status, " ".join(sorted(heads - plain[2])), fields, text[:160] if status >= 400 else ""]
    return out


def other_value(key, kind, default):
    """A value for `key` that is not the default and that an operator could set."""
    special = {
        "log.level": "debug", "log.format": "console", "wal.sync_mode": "fsync", "wal.ack_mode": "queued", "compaction.hourly_schedule": "7 * * * *",
        "compaction.daily_schedule": "7 4 * * *", "database.memory_limit": "1GB", "server.max_payload_size": "512MB", "query.max_sql_length": "20000", "mqtt.max_message_bytes": "2MB", "auth.platform_token": "gaps-platform-token-0123456789abcdef",
        "ingest.compression": "zstd", "ingest.data_page_version": "1.0", "ingest.default_decimal_columns": "price:18,4", "ingest.default_sort_keys": "host,time", "ingest.max_buffered_bytes": "auto", "ingest.max_write_bytes_in_flight": "1GB",
        "database.external_file_cache": "true", "compaction.memory_limit": "1GB", "storage.backend": "azure", "storage.s3_region": "eu-west-1", "tiered_storage.cold.s3_region": "eu-west-1", "tiered_storage.cold.backend": "azure", "iceberg.layout": "database",
    }
    lists = {"compaction.exclude_databases": "other", "database.extensions": "spatial", "ingest.decimal_columns": "m:price=18,4", "ingest.sort_keys": "m:host,time"}
    if key in lists:
        return lists[key]
    if key in special:
        return special[key]
    if re.search(r"(size|bytes)$", key) and kind == "string":
        return "256MB"
    if kind == "bool":
        return "false" if default == "true" else "true"
    if kind in ("int", "int64", "uint64", "float64", "float"):
        n = float(default) if re.fullmatch(r"[\d.]+", default) else 0
        return str(int(n * 2) if n else 7)
    if re.search(r"schedule$", key):
        return "7 4 * * *"
    if re.fullmatch(r'"?\d+[smh]"?', default):
        return "77m"
    return "gaps"


def try_settings(binary, port, settings, out):
    """key -> (what the start did, its words)"""
    for n, (key, kind, default, _) in enumerate(settings):
        print(f"\r{n + 1}/{len(settings)} {key:60}", end="", file=sys.stderr, flush=True)
        value = other_value(key, kind, default)
        mine = {"server.port", "server.host", "auth.bootstrap_token", "telemetry.enabled"}
        if key in mine:
            continue
        s = Server(binary, port, {"ARC_" + key.upper().replace(".", "_"): value})
        try:
            up = s.up()
            lines = s.log().split("\n")
            named = next((line for line in lines if key in line and not re.search(r'"level":"(info|debug)"', line)), None)
            if not up:
                text = named or " ".join(lines)[-300:]
                out[key] = ("refused" if re.search(r"this port|not (available|supported)|no .{0,30} yet", text) else "stops", text)
            elif named:
                out[key] = ("named", named)
            else:
                out[key] = ("silent", "")
        finally:
            s.close()
        (OUT / "settings.json").write_text(json.dumps(out, indent=1))
    print(file=sys.stderr)
    return out


def json_names(x, at=""):
    if isinstance(x, dict):
        return {n for k, v in x.items() for n in json_names(v, f"{at}.{k}" if at else k)}
    return {at}


# ---- the document ----

def table(head, rows):
    return "\n".join(["| " + " | ".join(head) + " |", "|" + "---|" * len(head)] + ["| " + " | ".join(str(c).replace("|", "\\|") for c in r) + " |" for r in rows])


def write_part(text, name, body):
    lead, end = f"<!-- begin {name}: written by scripts/gaps.py -->", f"<!-- end {name} -->"
    if lead not in text or end not in text:
        sys.exit(f"docs/gaps.md has no place for {name}")
    return text[:text.index(lead) + len(lead)] + "\n\n" + body + "\n\n" + text[text.index(end):]


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--go-repo", required=True)
    p.add_argument("--go")
    p.add_argument("--bin")
    p.add_argument("--license")
    p.add_argument("--port", type=int, default=28597)
    p.add_argument("--settings", default=".", metavar="REGEX", help="try only settings that match, and take the last results for the others; '' tries none")
    a = p.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    go, port = go_sources(a.go_repo), port_sources()
    result = {}

    ours, odd2 = port_routes(port)
    theirs, odd1 = go_routes(go)
    (OUT / "unread-routes.txt").write_text("\n".join(odd1 + odd2))
    live = {}
    if a.go and a.bin:
        both = set(theirs) | set(ours)
        for name, binary, more in [("go", a.go, {"ARC_ICEBERG_ENABLED": "true", "ARC_ICEBERG_REST_CATALOG_ENABLED": "true"}), ("port", a.bin, {})]:
            s = Server(str(Path(binary).resolve()), a.port, switches(Path(a.license).resolve() if a.license else None) | more)
            try:
                if not s.up(120):
                    sys.exit(f"{name} did not start:\n{s.log()[-2000:]}")
                live[name] = levels(s, {r for r in both if not re.match(RBAC, r[1]) and not unplanned(r[1])})
                live[name + "-metrics"] = set(re.findall(r"(?m)^(arc_\w+)", s.ask("GET", "/metrics", token=ADMIN)[1]))
                live[name + "-json"] = json_names(json.loads(s.ask("GET", "/api/v1/metrics", token=ADMIN)[1]))
                live[name + "-changed"], live[name + "-answers"], live[name + "-start"] = work(s)
                live[name + "-with"] = with_headers(s)
                live[name + "-log"] = logged(s)
                live[name + "-headers"] = s.ask("POST", "/api/v1/query", '{"sql":"SELECT 1"}', ADMIN)[2]
            finally:
                s.close()
    rows = []
    for key in sorted(set(theirs) | set(ours), key=lambda r: (r[1], r[0])):
        if re.match(RBAC, key[1]) or unplanned(key[1]):
            continue
        g, o = live.get("go", {}).get(key), live.get("port", {}).get(key)
        state = "only here" if key not in theirs else "missing" if key not in ours else "there"
        if live and state == "there":
            state = "not in the server" if o is None else "not in Go's server" if g is None else "other login" if g != o else "there"
        rows.append((key[0], key[1], state, g or "", o or ""))
    result["routes"] = rows

    settings = settings_of()
    keys = {s[0] for s in settings}
    read = reads_of(port, keys)
    tried_file = OUT / "settings.json"
    tried = json.loads(tried_file.read_text()) if tried_file.exists() else {}
    if a.bin and a.settings:
        tried = try_settings(str(Path(a.bin).resolve()), a.port, [s for s in settings if not unplanned(s[0]) and re.search(a.settings, s[0])], tried)
    result["settings"] = [(k, unit, tried.get(k, ["not tried"])[0], read.get(k, "")) for k, _, _, unit in settings if not unplanned(k)]

    # Some are named only for the value that the port cannot do, and that can be the default, which is not tried.
    named = re.search(r"const WITHOUT_EFFECT.*?\n\]", port["pkg/arc_config/load.blood"], re.S)
    result["no_effect"] = sorted({k for k, (did, text) in tried.items() if did == "named" and re.search(r"no effect|this port", text)} | set(re.findall(r'(?m)^ +\("([^"]+)"', named[0])))

    gh, ph = headers_of(go), headers_of(port)
    lower = "\n".join(port.values()).lower()
    result["port_source_headers"] = [h for h in gh if h in lower]
    result["headers"] = [(h, gh.get(h, ""), ph.get(h, "")) for h in sorted(set(gh) | set(ph))]
    gm, pm = metrics_of(go), metrics_of(port)
    result["metrics"] = [(m, gm.get(m, ""), pm.get(m, ""), m in live.get("go-metrics", ()), m in live.get("port-metrics", ())) for m in sorted(set(gm) | set(pm) | live.get("go-metrics", set()))]
    if live:
        never = lambda k: k not in live["port-changed"] and not live["port-start"].get(k)
        # These fields belong to an engine that is not in the public source.
        for n in ("go", "port"):
            live[n + "-json"] = {k for k in live[n + "-json"] if "arcx" not in k}
        result["still"] = sorted((k, v) for k, v in live["go-changed"].items() if (v or k == "arc_goroutines") and never(k) and "iceberg" not in k)  # Their number can be the same again by chance.
        result["answers"] = [(k, v, live["port-answers"][k]) for k, v in live["go-answers"].items()]
        result["log"] = {n: [[*k, v] for k, v in live[n + "-log"].items()] for n in ("go", "port")}
        result["with"] = [(k, v, live["port-with"][k]) for k, v in live["go-with"].items() if v[:3] != live["port-with"][k][:3]]
        result["query_headers"] = [sorted(live["go-headers"] - live["port-headers"]), sorted(live["port-headers"] - live["go-headers"])]
    result["unfed"] = sorted(unfed_metrics(port).items())
    result["json"] = [sorted(live.get("go-json", set()) - live.get("port-json", set())), sorted(live.get("port-json", set()) - live.get("go-json", set()))]

    everything = "\n".join(port.values())
    result["same_messages"] = sum(f'"{text}"' in everything for _, text, _ in go_messages(go) if "%" not in text)
    pool = [(t, set(WORD.findall(t.lower()))) for text in port.values() for t in re.findall(r'"((?:[^"\\]|\\.){12,})"', text)]
    result["messages"] = [(level, f, text, *like(text, pool)) for level, text, f in go_messages(go)]

    specs = []
    rx = re.compile(r"\bnot yet\b|\bgaps?\b|\bnot covered\b|\bfor now\b|\bso far\b|difference is open|is not here\b|are not here\b|\bnot there yet\b|\bno effect\b|\bnot ported\b|\bstill missing\b|\blimits?\b.{0,40}\bdocumented\b|\bknown limit", re.I)
    for f in sorted((ROOT / "docs/spec").glob("*.md")):
        for n, line in enumerate(f.read_text().split("\n"), 1):
            if rx.search(line):
                specs.append((f.name, n, line.strip()))
    result["specs"] = specs
    cases = subprocess.run([sys.executable, str(ROOT / "conformance/conform.py"), "list"], capture_output=True, text=True, check=True).stdout
    result["cases"] = [line.split(None, 2)[1:] for line in cases.split("\n") if line.startswith("todo")]
    (OUT / "all.json").write_text(json.dumps(result, indent=1))

    doc = ROOT / "docs/gaps.md"
    if doc.exists():
        render(doc, result, bool(live))
    for k, v in result.items():
        print(k, v if isinstance(v, int) else len(v))


def parent(key):
    """The setting that switches off what `key` belongs to, when that one cannot be used."""
    for rx, on in [
        (r"iceberg\.", "iceberg.enabled"), (r"storage\.(azure|gcs)_", "storage.backend"), (r"tiered_storage\.cold\.(azure|gcs|s3)_", "tiered_storage.cold.enabled"), (r"tiered_storage\.migration_", "tiered_storage.enabled"),
        (r"query\.fresh_flush_", "query.fresh_flush_enabled"), (r"query\.s3_cache_", "query.enable_s3_cache"), (r"ingest\.write_admission_", "ingest.max_write_bytes_in_flight"), (r"ingest\.wait_visible_", "ingest.wait_visible_enabled"),
    ]:
        if re.match(rx, key) and key != on:
            return on
    return None


# The port checks or shows these and does nothing else with them. Found by reading; no search can tell.
ONLY_CHECKED = ["tiered_storage.default_hot_max_age_days", "tiered_storage.migration_timeout"]
# These are on by default, so the start always says it.
ALWAYS_SAID = ["continuous_query.enabled"]
# Routes that are there and answer 501 to a part of what Go Arc does.
IN_PART = {("POST", "/api/v1/backup/restore"): "the data; **501** for `arc.db` and the configuration"}
# Go Arc reads these and does nothing with them, or only in a cluster. Also found by reading.
NOTHING_IN_GO = r"cache\.|compaction\.completion_|database\.enable_wal$"


def render(doc, r, live):
    if not live:
        print("docs/gaps.md is left as it is: that needs --go and --bin")
        return
    text = doc.read_text()
    code = lambda names: ", ".join(f"`{n}`" for n in names) or "none"

    words = {"there": "yes", "missing": "**no**", "not in the server": "**no**: written, but the server does not have it", "other login": "**other login**", "not in Go's server": "not in Go's", "only here": "only here"}
    text = write_part(text, "routes", table(["Method", "Route", "Who may use it", "In the port"], [(m, f"`{p}`", g or o, IN_PART.get((m, p), words[s])) for m, p, s, g, o in r["routes"]]))

    groups = {"stops": [], "says": [], "checked": [], "child": [], "go": [], "silent": [], "read": []}
    for key, _, tried, read in r["settings"]:
        if tried == "refused":
            groups["stops"].append(key)
        elif key in ONLY_CHECKED:
            groups["checked"].append(key)
        elif key in r["no_effect"] or key in ALWAYS_SAID:
            groups["says"].append(key)
        elif read or tried == "stops":
            groups["read"].append(key)
        elif re.match(NOTHING_IN_GO, key):
            groups["go"].append(key)
        else:
            groups["child" if parent(key) else "silent"].append(key)
    children = {}
    for key in groups["child"]:
        children.setdefault(parent(key), []).append(key)
    body = table(["What happens when it is set", "Keys"], [
        ("**No effect, and nothing says so**", code(groups["silent"])), ("No effect or a part of it, and the start says so", code(groups["says"])), ("The start is refused", code(groups["stops"])),
        ("Only checked or shown, by itself without an effect", code(groups["checked"])),
        *[(f"No effect, belongs to `{on}`", code(keys)) for on, keys in sorted(children.items())],
        ("No effect in Go Arc either, or only in a cluster", code(groups["go"])), ("The port reads it", f"the other {len(groups['read'])}"),
    ])
    text = write_part(text, "settings", body)

    gone = [(h, g) for h, g, o in r["headers"] if g and not o and h not in r["port_source_headers"] and not re.search(r"cluster|edgesync|flight|routing|forward|cmd/arc/cache", g)]
    body = "Names of headers in Go Arc's source and nowhere in the port's: " + code(h for h, _ in gone) + ".\n\n"
    body += table(["Request", "Go Arc", "The port"], [(f"`{k}`", *(f"{v[0]}" + (f", adds `{' '.join(filter(None, v[1:3]))}`" if v[1] or v[2] else "") for v in (g, o))) for k, g, o in r["with"]]) if r["with"] else "No request with such a header is answered differently."
    text = write_part(text, "headers", body)

    off = r"arc_(cluster|edgesync|flight|standby|stream_takeover|origin_stream|manifest_repair|reconciliation|stale_local|telemetry|wal_(coverage|parked|registered|held)|compaction_(finished|wedged)|query_(cold_mark|cold_unlisted|days_read)|tiering_cold_rows_retired)"
    zero = sorted({m for _, m in r["unfed"] if m and not re.match(off, m)})
    body = "Shown by both, and moved by the jobs only in Go Arc (Iceberg, which is on only there, is left out): " + code(k for k, _ in r["still"]) + ". Fields of `/api/v1/metrics` that only Go Arc has: " + code(r["json"][0]) + ".\n\nShown by the port, but nothing in its source ever changes them, without those that are only for a cluster, edge sync or Flight SQL: " + code(zero) + "."
    text = write_part(text, "metrics", body)

    logs = {n: {(lv, m) for lv, m, _ in r["log"][n]} for n in ("go", "port")}
    said = {n: {m for _, m in logs[n]} for n in logs}
    both = said["go"] & said["port"]
    body = f"Go Arc's source has {len(r['messages'])} messages of the levels warn, error and fatal; {r['same_messages']} of them are in the port word for word. From the jobs, Go Arc logs {len(said['go'])} different messages of level info or above, the port {len(said['port'])}, and {len(both)} are the same."
    text = write_part(text, "log", body)

    text = write_part(text, "cases", table(["Case", "About"], [(f"`{c}`", about) for c, about in r["cases"]]))
    doc.write_text(text)


if __name__ == "__main__":
    main()
