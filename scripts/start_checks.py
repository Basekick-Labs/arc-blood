#!/usr/bin/env python3
"""Starts the built server with settings that it must refuse, with a license that it must not trust, and with TLS: `start_checks.py target/arc`.

A refused start exits with 1, says why, creates no file and shows no token. Each start gets a new,
empty working directory, which also holds its data.
"""

import json
import base64
import fcntl
import os
import re
import signal
import socket
import ssl
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

BINARY = os.path.abspath(sys.argv[1])
TOKEN = re.compile(r"[A-Za-z0-9_-]{30,}")
failures = 0
CERTIFICATES = tempfile.mkdtemp()


def ok(name, right, detail=""):
    global failures
    failures += not right
    print("ok   " if right else "FAIL ", name, "" if right else detail, flush=True)


def end_of(text):
    """The end of an output, without the tokens in it: CI logs are public."""
    return TOKEN.sub("<token>", text)[-500:]


def start(where, **settings):
    env = {"PATH": os.environ["PATH"], "HOME": where, "ARC_TELEMETRY_ENABLED": "false", "ARC_SERVER_HOST": "127.0.0.1", "ARC_LOG_FORMAT": "json", **settings}
    return subprocess.Popen([BINARY], env=env, cwd=where, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


def refused(name, want, **settings):
    """Its two outputs."""
    with tempfile.TemporaryDirectory() as where:
        p = start(where, **settings)
        try:
            out, err = p.communicate(timeout=60)
        except subprocess.TimeoutExpired:
            p.kill()
            out, err = p.communicate()
        ok(f"{name}: exit code 1 and the reason", p.returncode == 1 and want in err, (p.returncode, end_of(err)))
        ok(f"{name}: no file and no token", not os.listdir(where) and not TOKEN.search((out + err).replace(CERTIFICATES, "")), (os.listdir(where), end_of(out), end_of(err)))
        return out, err


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return str(s.getsockname()[1])


with socket.socket() as taken:
    taken.bind(("127.0.0.1", 0))
    taken.listen()
    refused("a port in use", "Cannot listen on server.host \"127.0.0.1\", server.port", ARC_SERVER_PORT=str(taken.getsockname()[1]))
refused("a name as host", "server.host is not an address to listen on: example.org", ARC_SERVER_HOST="example.org")
refused("an address of another machine", "Cannot listen on server.host \"192.0.2.1\"", ARC_SERVER_HOST="192.0.2.1", ARC_SERVER_PORT=free_port())
refused("a port that does not exist", "server.port: address 70000: invalid port", ARC_SERVER_PORT="70000")
refused("a key for MQTT passwords that cannot be read", "ARC_ENCRYPTION_KEY must be 32 bytes in base64", ARC_MQTT_ENABLED="true", ARC_ENCRYPTION_KEY="c2hvcnQ=")
refused("an unknown sync mode of the log", "wal.sync_mode must be fsync, fdatasync or async, got \"none\"", ARC_WAL_ENABLED="true", ARC_WAL_SYNC_MODE="none")

with tempfile.TemporaryDirectory() as where:
    open(where + "/file", "w").close()
    p = start(where, ARC_SERVER_PORT=free_port(), ARC_WAL_ENABLED="true", ARC_WAL_DIRECTORY="./file/wal")
    try:
        out, err = p.communicate(timeout=60)
    except subprocess.TimeoutExpired:
        p.kill()
        out, err = p.communicate()
    ok("a log that cannot be opened: the reason, and no token", p.returncode == 1 and "Cannot use wal.directory" in err and not TOKEN.search(err), (p.returncode, end_of(err)))
# It can be locked, but takes no new file. Root may write there all the same.
if os.getuid():
    with tempfile.TemporaryDirectory() as where:
        os.mkdir(where + "/wal"); open(where + "/wal/.arc-server.lock", "w").close(); os.chmod(where + "/wal", 0o500)
        p = start(where, ARC_SERVER_PORT=free_port(), ARC_WAL_ENABLED="true", ARC_WAL_DIRECTORY="./wal")
        try:
            out, err = p.communicate(timeout=60)
        except subprocess.TimeoutExpired:
            p.kill()
            out, err = p.communicate()
        ok("a log without a new file: the reason, and no token", p.returncode == 1 and "Failed to initialize WAL writer" in err and not TOKEN.search(err), (p.returncode, end_of(err)))
        os.chmod(where + "/wal", 0o700)



def served(where, **settings):
    """Starts a server that must run, stops it when it answers, and returns its exit code and output.
    The answer of /health comes first in the output."""
    port, health = free_port(), ""
    p = start(where, ARC_SERVER_PORT=port, **settings)
    for _ in range(300):
        if p.poll() is not None:
            break
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=5) as r:
                health = r.read().decode()
            break
        except OSError:
            time.sleep(0.1)
    p.send_signal(signal.SIGTERM)
    try:
        out, err = p.communicate(timeout=60)
    except subprocess.TimeoutExpired:
        p.kill()
        out, err = p.communicate()
    return p.returncode, health + "\n" + out, err


# The same start without a mistake creates files and shows a token, so the checks above can fail.
with tempfile.TemporaryDirectory() as where:
    code, out, err = served(where)
    ok("a good start creates files and shows a token", code == 0 and os.listdir(where) and TOKEN.search(err) and '"license"' not in out, (code, os.listdir(where), len(err)))

# Reading a pipe would wait for ever: neither file may keep the server from starting.
with tempfile.TemporaryDirectory() as where:
    os.mkdir(os.path.join(where, "data"))
    os.mkfifo(os.path.join(where, "l.json"))
    os.mkfifo(os.path.join(where, "data", "license_clock.json"))
    code, out, err = served(where, ARC_LICENSE_FILE_PATH="l.json", ARC_AUTH_DB_PATH="data/arc.db")
    ok("a pipe as license file and license clock", code == 0 and "l.json is not a regular file" in out + err, (code, end_of(out + err)))

# This port's own list of the files of a table in cold storage. One that cannot be read must not look like an empty table.
with tempfile.TemporaryDirectory() as where:
    port, root = free_port(), os.path.join(where, "data")
    lists = os.path.join(root, "_arc_tiering", "files", "d")
    os.makedirs(lists)
    with open(os.path.join(lists, "cpu.json"), "w") as f:
        f.write("{")
    p = start(where, ARC_SERVER_PORT=port, ARC_AUTH_ENABLED="false", ARC_STORAGE_LOCAL_PATH=root)

    def rows(table):
        request = urllib.request.Request(f"http://127.0.0.1:{port}/api/v1/query", json.dumps({"sql": f"SELECT * FROM d.{table}"}).encode(), {"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=10) as r:
                return r.status, r.read().decode()
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode()
        except OSError:
            return 0, ""

    def becomes(table, right):
        got = 0, ""
        for _ in range(200):
            got = rows(table)
            if right(got) or p.poll() is not None:
                break
            time.sleep(0.1)
        return got

    first = becomes("cpu", lambda got: got[0] != 0)
    ok("a list of cold files that cannot be read: 503 for its table, without a path", first[0] == 503 and "cpu.json" in first[1] and where not in first[1], first)
    ok("and no other table", rows("mem")[0] != 503, rows("mem"))
    os.rename(os.path.join(lists, "cpu.json"), os.path.join(where, "cpu.json"))
    gone = becomes("cpu", lambda got: "is gone" in got[1])
    ok("a list that is away: still 503", gone[0] == 503 and "is gone" in gone[1], gone)
    with open(os.path.join(where, "cpu.json"), "w") as f:
        f.write('{"version":1,"files":[],"drop":["2025/01/01/x.parquet"]}')
    os.rename(os.path.join(where, "cpu.json"), os.path.join(lists, "cpu.json"))
    after = becomes("cpu", lambda got: got[0] not in (0, 503))
    ok("a repaired list opens the table without a restart", after[0] not in (0, 503), after)
    p.send_signal(signal.SIGTERM)
    ok("that server ends", p.wait(timeout=60) == 0)

# A compaction job that somebody started by hand keeps the files, so the server cannot read the lists of cold files yet. Writes
# and the rows in the log of a server that was killed do not wait for that.
with tempfile.TemporaryDirectory() as where:
    port, root = free_port(), os.path.join(where, "data")
    settings = dict(ARC_SERVER_PORT=port, ARC_AUTH_ENABLED="false", ARC_STORAGE_LOCAL_PATH=root, ARC_QUERY_STABLE_SCHEMA="false", ARC_WAL_ENABLED="true", ARC_WAL_DIRECTORY=os.path.join(where, "wal"), ARC_WAL_SYNC_MODE="fsync", ARC_INGEST_MAX_BUFFER_AGE_MS="600000")

    def asked(path, body, **headers):
        try:
            with urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{port}{path}", body, headers), timeout=10) as r:
                return r.status, r.read().decode()
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode()
        except OSError:
            return 0, ""

    def write(table):
        got = 0, ""
        for _ in range(300):
            got = asked("/api/v1/write/line-protocol", f"{table} v=1.5 1700000000000000000".encode(), **{"x-arc-database": "d"})
            if got[0] != 0:
                break
            time.sleep(0.1)
        return got

    p = start(where, **settings)
    first = write("old")
    p.kill()
    p.communicate()
    held = os.path.join(root, ".compaction-jobs-held.lock")
    stored = [name for _, _, names in os.walk(os.path.join(root, "d")) for name in names if name.endswith(".parquet")]
    ok("a row that is only in the log", first[0] == 204 and os.path.exists(held) and not stored, (first, stored, os.listdir(root)))
    with open(held, "r+") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        p = start(where, **settings)
        got = write("new")
        closed = asked("/api/v1/query", json.dumps({"sql": "SELECT count(*) FROM d.old"}).encode(), **{"Content-Type": "application/json"})
        ok("a job by hand: a write is taken at once, and queries wait", got[0] == 204 and closed[0] == 503, (got, closed))
    for _ in range(300):
        got = asked("/api/v1/query", json.dumps({"sql": "SELECT count(*) AS n FROM d.old"}).encode(), **{"Content-Type": "application/json"})
        if got[0] != 503 or p.poll() is not None:
            break
        time.sleep(0.1)
    ok("and the row of the log is there when they may", got[0] == 200 and '"data":[[1]]' in got[1], got)
    p.send_signal(signal.SIGTERM)
    out, err = p.communicate(timeout=60)
    ok("without a word about cold storage", p.returncode == 0 and "cold storage are not known" not in out + err, (p.returncode, end_of(out + err)))

# Go Arc's list of files in cold storage. Nothing here can read those files, so their rows would be left out without a word.
INDEX = "idx_tier_migrations_started_normalized"
for tier, marker, index in [("cold", False, True), ("cold", False, False), ("hot", False, True), ("hot", True, True), ("hot", True, False), ("hot", False, False)]:
    with tempfile.TemporaryDirectory() as where:
        db = sqlite3.connect(os.path.join(where, "a.db"))
        db.execute("CREATE TABLE tier_files (id INTEGER PRIMARY KEY AUTOINCREMENT, path TEXT UNIQUE NOT NULL, database TEXT NOT NULL, measurement TEXT NOT NULL, partition_time TIMESTAMP NOT NULL, tier TEXT NOT NULL DEFAULT 'hot', size_bytes INTEGER NOT NULL)")
        db.execute("INSERT INTO tier_files (path, database, measurement, partition_time, tier, size_bytes) VALUES ('d/cpu/2026/01/01/00/x_daily.parquet', 'd', 'cpu', '2026-01-01', ?, 9)", (tier,))
        db.execute("CREATE TABLE tier_migrations (id INTEGER PRIMARY KEY, started_at TIMESTAMP)")
        if index:
            db.execute(f"CREATE INDEX {INDEX} ON tier_migrations(datetime(started_at))")
        db.commit()
        db.close()
        if marker:
            open(os.path.join(where, "a.db.cold-metadata-unverified"), "w").close()
        code, out, err = served(where, ARC_AUTH_DB_PATH="a.db")
        warned = "may have gaps since a restore" in out + err
        if tier == "cold":
            ok(f"files in cold storage stop the start, without a token, index {index}", code == 1 and "says that 1 data files are in cold storage, for example of \"d/cpu\"" in err and not TOKEN.search(err), (code, end_of(err)))
        elif index:
            ok(f"Go Arc's index stops the start and names the command, marker {marker}", code == 1 and ("may have gaps" in err) == marker and "make a copy of it first" in err and "Go Arc makes it again" in err and f"sqlite3 'a.db' 'DROP INDEX {INDEX}'" in err and not TOKEN.search(err.replace(INDEX, "")), (code, end_of(err)))
            db = sqlite3.connect(os.path.join(where, "a.db"))
            db.execute(f"DROP INDEX {INDEX}")
            db.close()
            code, out, err = served(where, ARC_AUTH_DB_PATH="a.db")
            ok("after that command the server runs", code == 0 and TOKEN.search(err), (code, end_of(out + err)))
        else:
            ok(f"only hot files, marker {marker}: the server runs", code == 0 and warned == marker, (code, end_of(out + err)))

# Rows of files that this port has moved: its lists decide about those, and without the list of a table nobody does.
for lists in [True, False]:
    with tempfile.TemporaryDirectory() as where:
        db = sqlite3.connect(os.path.join(where, "a.db"))
        db.execute("CREATE TABLE tier_files (id INTEGER PRIMARY KEY AUTOINCREMENT, path TEXT UNIQUE NOT NULL, database TEXT NOT NULL, measurement TEXT NOT NULL, partition_time TIMESTAMP NOT NULL, tier TEXT NOT NULL DEFAULT 'hot', size_bytes INTEGER NOT NULL)")
        db.execute("INSERT INTO tier_files (path, database, measurement, partition_time, tier, size_bytes) VALUES ('d/cpu/2026/01/01/x_daily_rewrite_3-0123456789abcdef.parquet', 'd', 'cpu', '2026-01-01', 'cold', 9)")
        db.commit()
        db.close()
        os.mkdir(os.path.join(where, "data"))
        if lists:
            os.makedirs(os.path.join(where, "data", "_arc_tiering", "files", "d"))
            # As after the last file has left cold storage and before its row is gone.
            with open(os.path.join(where, "data", "_arc_tiering", "files", "d", "cpu.json"), "w") as f:
                f.write('{"version":1,"files":[],"drop":[]}')
        code, out, err = served(where, ARC_AUTH_DB_PATH="a.db", ARC_STORAGE_LOCAL_PATH="data")
        if lists:
            ok("rows of files that this port has moved do not stop the start", code == 0 and TOKEN.search(err), (code, end_of(out + err)))
        else:
            # Other tables have theirs.
            os.makedirs(os.path.join(where, "data", "_arc_tiering", "files", "d"), exist_ok=True)
            code, out, err = served(where, ARC_AUTH_DB_PATH="a.db", ARC_STORAGE_LOCAL_PATH="data")
            ok("without the list of their table they do, without a token", code == 1 and '"d/cpu"' in err and "_arc_tiering/files/d/cpu.json" in err and not TOKEN.search(err), (code, end_of(err)))

# Another process may hold the file for a moment, for example an Arc that is just ending.
with tempfile.TemporaryDirectory() as where:
    db = sqlite3.connect(os.path.join(where, "a.db"), check_same_thread=False)
    db.execute("CREATE TABLE t (a)")
    db.commit()
    db.execute("BEGIN EXCLUSIVE")
    release = threading.Timer(2, db.rollback)
    release.start()
    code, out, err = served(where, ARC_AUTH_DB_PATH="a.db")
    release.join()
    db.close()
    ok("a database that is locked for two seconds: the start waits", code == 0 and TOKEN.search(err), (code, end_of(out + err)))

UNLICENSED = '"license":{"tier":"oss","status":"unlicensed","source":"none"}'
for auth in ["true", "false"]:
    with tempfile.TemporaryDirectory() as where:
        code, out, err = served(where, ARC_LICENSE_KEY="ARC-NO-KEY", ARC_AUTH_ENABLED=auth)
        ok(f"the log says that the login is off when it is, auth.enabled={auth}", ("Authentication is DISABLED - all endpoints are public" in out + err) == (auth == "false"), end_of(out + err))
        ok(f"/health says that a configured license is not used, auth.enabled={auth}", code == 0 and UNLICENSED in out and "ARC-NO-KEY" not in out + err, (code, end_of(out + err)))

# One line may turn the login off, and it looks at `auth.enabled` only. Who needs another one changes this check, and explains it.
offs = []
repo = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
for part in ["app", "pkg"]:
    for folder, _, names in os.walk(os.path.join(repo, part)):
        for name in sorted(names):
            if name.endswith(".blood") and not name.endswith("_tests.blood"):
                with open(os.path.join(folder, name), encoding="utf-8") as f:
                    offs += [(name, line.strip()) for line in f if re.search(r"TokensConfig \{[^}]*\boff:|\.off = ", line)]
ok("one line turns the login off", len(offs) == 1 and offs[0][0] == "main.blood" and "off: !start.tokens.enabled," in offs[0][1], offs)

# The unit tests show that this license is good under the key made for tests. The server must trust only its own key.
with tempfile.TemporaryDirectory() as where:
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "../pkg/license/signed_tests.blood"), encoding="utf-8") as f:
        parts = dict(re.findall(r'^priv const (FILE|SIGNATURE): str = "([^"]+)"', f.read(), re.M))
    with open(os.path.join(where, "l.json"), "w", encoding="utf-8") as f:
        json.dump({"license_file": parts["FILE"], "license_signature": parts["SIGNATURE"]}, f)
    code, out, err = served(where, ARC_LICENSE_FILE_PATH="l.json")
    log = out + err
    ok(
        "a license signed with the test key is refused, and the server runs without one",
        code == 0 and "signature verification failed" in log and "enterprise features disabled" in log and "license loaded" not in log and UNLICENSED in out,
        (code, end_of(log)),
    )


LEAF = ("-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1", "-addext", "basicConstraints=critical,CA:FALSE")


def openssl(*args):
    subprocess.run(["openssl", *args], check=True, capture_output=True, cwd=CERTIFICATES)


def self_signed(name, kind="rsa:2048", *extra):
    openssl("req", "-x509", "-newkey", *kind.split(), "-nodes", "-keyout", name + ".key", "-out", name + ".crt", "-days", "2", "-subj", "/CN=localhost", *extra)


def text(name):
    with open(os.path.join(CERTIFICATES, name)) as f:
        return f.read()


def write(name, data):
    with open(os.path.join(CERTIFICATES, name), "w") as f:
        f.write(data)


def signed(name, by, extensions, kind="ec -pkeyopt ec_paramgen_curve:P-256"):
    """A certificate signed by the one called `by`."""
    openssl("req", "-newkey", *kind.split(), "-nodes", "-keyout", name + ".key", "-out", name + ".csr", "-subj", f"/CN={name}")
    write(name + ".ext", extensions)
    openssl("x509", "-req", "-in", name + ".csr", "-CA", by + ".crt", "-CAkey", by + ".key", "-CAcreateserial", "-days", "2", "-extfile", name + ".ext", "-out", name + ".crt")


def tls(cert, key=None):
    return {"ARC_SERVER_TLS_ENABLED": "true", "ARC_SERVER_TLS_CERT_FILE": cert and os.path.join(CERTIFICATES, cert), "ARC_SERVER_TLS_KEY_FILE": os.path.join(CERTIFICATES, key or cert.replace(".crt", ".key"))}


self_signed("good", "rsa:2048", *LEAF)
self_signed("other", "rsa:2048", *LEAF)
self_signed("root", "rsa:2048", "-addext", "keyUsage=critical,keyCertSign,cRLSign")
signed("middle", "root", "basicConstraints=critical,CA:TRUE,pathlen:0\nkeyUsage=critical,digitalSignature,keyCertSign,cRLSign\nextendedKeyUsage=serverAuth,clientAuth\n")
signed("leaf", "middle", "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n")
write("chain.crt", text("leaf.crt") + text("middle.crt"))
write("chain.key", text("leaf.key"))
write("wrong_order.crt", text("middle.crt") + text("leaf.crt"))
write("wrong_order.key", text("leaf.key"))
write("extra.crt", text("leaf.crt") + text("other.crt"))
write("extra.key", text("leaf.key"))
# One file with everything, and text around the blocks, as some tools write it.
openssl("ecparam", "-name", "prime256v1", "-genkey", "-out", "params.key")
openssl("req", "-x509", "-key", "params.key", "-out", "params.crt", "-days", "2", "-subj", "/CN=localhost", *LEAF)
write("together.crt", "Bag Attributes\r\n    name: arc\r\n" + text("params.crt").replace("\n", " \r\n") + text("params.key"))
openssl("rsa", "-aes128", "-passout", "pass:secret", "-in", "good.key", "-out", "locked.key")
write("broken.crt", text("good.crt").replace("\nMII", "\n*II"))
write("empty.crt", "")

for value in ("yes", "on", "tRue", "2"):
    refused(f"TLS set to {value}", "server.tls_enabled must be true or false", **{**tls("good.crt"), "ARC_SERVER_TLS_ENABLED": value})
key = text("params.key")[text("params.key").index("-----BEGIN EC PRIVATE"):]
for form, value in (("with its frame", key), ("in base64", base64.b64encode(key.encode()).decode()), ("without its frame", "".join(key.split("\n")[1:-2])), ("in one line", key.replace("\n", "\\n"))):
    for which in ("CERT", "KEY"):
        name = f"TLS with the key itself {form} as ARC_SERVER_TLS_{which}_FILE"
        out, err = refused(name, f"server.tls_{which.lower()}_file", **{**tls("good.crt"), f"ARC_SERVER_TLS_{which}_FILE": value})
        ok(f"{name}: is not shown", not any(value[i:i + 12] in out + err for i in range(30, len(value) - 30, 12)))
os.mkfifo(os.path.join(CERTIFICATES, "pipe"))
refused("TLS with a pipe", "is not a regular file", **tls("good.crt", "pipe"))
refused("TLS with a device", "is not a regular file", **tls("/dev/zero", "good.key"))
self_signed("client", "rsa:2048", *LEAF, "-addext", "extendedKeyUsage=clientAuth")
self_signed("cipher", "rsa:2048", *LEAF, "-addext", "keyUsage=critical,keyEncipherment")
refused("TLS with a certificate for clients", "names serverAuth", **tls("client.crt"))
refused("TLS with a certificate that may not sign", "digitalSignature", **tls("cipher.crt"))
for name, extra in (("a critical extended key usage", "extendedKeyUsage=critical,serverAuth"), ("any extended key usage", "extendedKeyUsage=serverAuth,anyExtendedKeyUsage")):
    self_signed("usage", "rsa:2048", *LEAF, "-addext", extra)
    refused(f"TLS with {name}", "names serverAuth, not anyExtendedKeyUsage, and is not critical", **tls("usage.crt"))
self_signed("signs", "rsa:2048", *LEAF, "-addext", "keyUsage=critical,digitalSignature,keyCertSign")
refused("TLS with a leaf that may sign others", "has digitalSignature and not keyCertSign", **tls("signs.crt"))
self_signed("loose", "rsa:2048", "-addext", "subjectAltName=critical,DNS:localhost", "-addext", "basicConstraints=critical,CA:FALSE")
refused("TLS with a certificate that breaks RFC 5280", "a critical subjectAltName next to a subject", **tls("loose.crt"))
self_signed("limits", "rsa:2048", *LEAF, "-addext", "nameConstraints=critical,permitted;DNS:localhost")
refused("TLS with name constraints", "has name constraints", **tls("limits.crt"))
self_signed("unknown", "rsa:2048", *LEAF, "-addext", "1.2.3.4.5=critical,ASN1:NULL")
refused("TLS with an unknown critical extension", "has a critical extension", **tls("unknown.crt"))
self_signed("sha1", "rsa:2048", *LEAF, "-sha1")
refused("TLS with SHA-1", "have it signed with SHA-256", **tls("sha1.crt"))
signed("below", "good", "basicConstraints=critical,CA:FALSE\nsubjectAltName=DNS:localhost\n")
write("not_ca.crt", text("below.crt") + text("good.crt"))
refused("TLS with a chain whose signer is no CA", "is not marked as a CA", **tls("not_ca.crt", "below.key"))
signed("lower", "middle", "basicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign\n")
signed("deep", "lower", "basicConstraints=critical,CA:FALSE\nsubjectAltName=DNS:localhost\n")
write("path.crt", text("deep.crt") + text("lower.crt") + text("middle.crt"))
refused("TLS with a chain longer than a CA allows", "its pathlen is too small", **tls("path.crt", "deep.key"))
write("openssh.key", "-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC1rZXktdjEAAAAA\n-----END OPENSSH PRIVATE KEY-----\n")
refused("TLS with an OpenSSH key", "such as an OpenSSH or a DSA key", **tls("good.crt", "openssh.key"))
write("two\nlines.crt", "")
refused("TLS with a line end in the path", "/two\\nlines.crt\"", **tls("two\nlines.crt", "good.key"))
write("one\u009bline.crt", "")
refused("TLS with a terminal's control character in the path", "/one\\u009bline.crt\"", **tls("one\u009bline.crt", "good.key"))
refused("TLS with a path that is too long", "is the path of a file", **tls("good.crt", "x" * 2000))
write("large.crt", text("good.crt") + "\n" * (1 << 20))
refused("TLS with a file above 1 MiB", "is larger than 1048576 bytes", **tls("large.crt", "good.key"))
refused("TLS without a certificate", "TLS configuration error: TLS enabled but server.tls_cert_file not specified", **tls("", "good.key"))
refused("TLS with a file that is not there", "TLS configuration error: TLS certificate file not found: server.tls_cert_file must be", **tls("none.crt", "good.key"))
refused("TLS with a directory", f"TLS configuration error: TLS key path is a directory, not a file: {CERTIFICATES}/", **tls("good.crt", "."))
refused("TLS with an empty file", "TLS configuration error: no certificate in ", **tls("empty.crt", "good.key"))
refused("TLS with a damaged certificate", "the PEM text is damaged", **tls("broken.crt", "good.key"))
refused("TLS with the key of another certificate", "does not belong to the first certificate", **tls("good.crt", "other.key"))
refused("TLS with a certificate for a key", "TLS configuration error: no private key in ", **tls("good.crt", "good.crt"))
refused("TLS with an encrypted key", "is encrypted; Arc needs it without a password", **tls("good.crt", "locked.key"))
refused("TLS with a CA's certificate", "-addext subjectAltName=DNS:arc.example.com -addext basicConstraints=critical,CA:FALSE", **tls("root.crt"))
refused("TLS with a chain in the wrong order", "the server's own certificate comes first", **tls("wrong_order.crt"))
refused("TLS with a certificate that does not belong to the chain", "certificate 2 in ", **tls("extra.crt"))
for name, kind in (("RSA with 1024 bits", "rsa:1024"), ("RSA with 8192 bits", "rsa:8192"), ("P-521", "ec -pkeyopt ec_paramgen_curve:P-521")):
    self_signed("kind", kind, *LEAF)
    refused(f"TLS with {name}", "2048 to 4096 bits", **tls("kind.crt"))
openssl("req", "-new", "-key", "good.key", "-out", "old.csr", "-subj", "/CN=localhost")
# Which of them writes version 1 depends on its age.
for tool in ("openssl", "/usr/bin/openssl"):
    subprocess.run([tool, "x509", "-req", "-in", "old.csr", "-signkey", "good.key", "-days", "2", "-out", "old.crt"], cwd=CERTIFICATES, check=True, capture_output=True)
    if "Version: 1 " in subprocess.run([tool, "x509", "-in", "old.crt", "-noout", "-text"], cwd=CERTIFICATES, capture_output=True, text=True).stdout:
        refused("TLS with X.509 version 1", "is not of X.509 version 3", **tls("old.crt", "good.key"))
        break
else:
    ok("a certificate of version 1 can be made", False)



def good(name, token=False, trust=None, **settings):
    """Starts the server, asks for /health, and stops it. Its two outputs."""
    with tempfile.TemporaryDirectory() as where:
        port = free_port()
        p = start(where, ARC_SERVER_PORT=port, **settings)
        context = ssl.create_default_context(cafile=os.path.join(CERTIFICATES, trust)) if trust else None
        answer = b""
        for _ in range(300):
            try:
                with urllib.request.urlopen(f"{'https' if trust else 'http'}://localhost:{port}/health", timeout=5, context=context) as r:
                    answer = r.read()
                break
            except OSError as e:
                answer = str(e).encode()
                if p.poll() is not None:
                    break
                time.sleep(0.1)
        if b'"status":"ok"' in answer:
            with socket.create_connection(("localhost", int(port)), timeout=10) as c:
                c = context.wrap_socket(c, server_hostname="localhost") if trust else c
                c.sendall(b"GET /health HTTP/1.1\r\nHost: x\r\nContent-Length: 65537\r\n\r\n")
                ok(f"{name}: a public route takes no long body without a token", c.recv(12) == b"HTTP/1.1 401")
                c.close()
        if p.poll() is None:
            p.send_signal(signal.SIGTERM)
        try:
            out, err = p.communicate(timeout=60)
        except subprocess.TimeoutExpired:
            p.kill()
            out, err = p.communicate()
        ok(f"{name}: answers and ends", p.returncode == 0 and b'"status":"ok"' in answer, (p.returncode, answer[:200], end_of(err)))
        if token:
            ok(f"{name}: creates files and shows a token", os.listdir(where) and TOKEN.search(err), (os.listdir(where), len(err)))
        return out, err


# A stop during the checks of the store: the lines that the log has by then are written. The store takes connections and never answers.
with socket.socket() as silent, tempfile.TemporaryDirectory() as where:
    silent.bind(("127.0.0.1", 0))
    silent.listen(16)
    silent.settimeout(60)
    p = start(where, ARC_SERVER_PORT=free_port(), ARC_STORAGE_BACKEND="s3", ARC_STORAGE_S3_BUCKET="b", ARC_STORAGE_S3_ENDPOINT=f"127.0.0.1:{silent.getsockname()[1]}", ARC_STORAGE_S3_USE_SSL="false", ARC_STORAGE_S3_PATH_STYLE="true", ARC_STORAGE_S3_ACCESS_KEY="k", ARC_STORAGE_S3_SECRET_KEY="s")
    try:
        asked = silent.accept()[0]
        p.send_signal(signal.SIGTERM)
        out, err = p.communicate(timeout=60)
        asked.close()
    except (TimeoutError, subprocess.TimeoutExpired):
        p.kill()
        out, err = p.communicate()
    ok("a stop during the checks of the store: exit code 1, and the log is written", p.returncode == 1 and "Stopped by a signal" in err and "Storage backend initialized" in out, (p.returncode, end_of(out), end_of(err)))

# The same start without a mistake creates files and shows a token, so the checks above can fail.
good("a good start", token=True)
for name, trust in (("good", "good.crt"), ("chain", "root.crt")):
    out, err = good(f"TLS with {name}.crt", trust=trust, **tls(name + ".crt"))
    ok(f"TLS with {name}.crt: the log says HTTPS and holds no key", "HTTPS" in out and "PRIVATE" not in out + err and text(name + ".key").split("\n")[1] not in out + err)
good("TLS with one file for all, with text in it", trust="params.crt", **tls("together.crt", "together.crt"))
for value in ("false", ""):
    out, err = good(f"TLS files with server.tls_enabled '{value}'", **{**tls("none.crt"), "ARC_SERVER_TLS_ENABLED": value})
    ok(f"TLS files with server.tls_enabled '{value}': a warning without the paths", "Arc serves plain HTTP" in out and "none.crt" not in out + err)


def text_of(s):
    b = s.encode()
    return bytes([0xA0 | len(b)]) + b


def waiting(path, kind, body):
    """A write that waits until its rows are visible, sent on a connection of its own."""
    c = socket.create_connection(("127.0.0.1", int(port)), timeout=60)
    c.sendall(f"POST /api/v1/write/{path} HTTP/1.1\r\nHost: a\r\nConnection: close\r\nContent-Type: {kind}\r\nx-arc-database: d\r\nx-arc-wait: visible\r\nContent-Length: {len(body)}\r\n\r\n".encode() + body)
    return c


def line(table):
    return waiting("line-protocol", "text/plain", f"{table} v=1i {time.time_ns()}".encode())


def reply(c):
    """Status, reason and whether the rows are visible."""
    with c:
        data = b""
        while part := c.recv(65536):
            data += part
    head = data.decode().partition("\r\n\r\n")[0]
    reason = re.search(r"(?im)^x-arc-visible-reason: (\S+)", head)
    return head[9:12], reason[1] if reason else "", "x-arc-visible: true" in head.lower()


# Writes that wait are answered by a task of the server and not by their worker.
with tempfile.TemporaryDirectory() as where:
    for interval in ("1000", "3600000"):
        port = free_port()
        p = start(where, ARC_SERVER_PORT=port, ARC_AUTH_ENABLED="false", ARC_INGEST_WAIT_VISIBLE_ENABLED="true", ARC_INGEST_WAIT_VISIBLE_MIN_INTERVAL_MS=interval, ARC_INGEST_MAX_BUFFER_AGE_MS="90000")
        try:
            for _ in range(300):
                try:
                    urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=5).close()
                    break
                except OSError:
                    time.sleep(0.1)
            if interval == "1000":
                got = reply(line("a"))
                ok("a waiting write of line protocol", got == ("204", "", True), got)
                got = reply(waiting("msgpack", "application/msgpack", b"\x82" + text_of("m") + text_of("b") + text_of("columns") + b"\x82" + text_of("time") + b"\x91\xd3" + time.time_ns().to_bytes(8, "big") + text_of("v") + b"\x91\x01"))
                ok("a waiting write of MessagePack", got == ("204", "", True), got)
                # Together more than the 1,024 that may wait at once: an answer gives its place back.
                answers = [reply(c) for _ in range(4) for c in [line("c") for _ in range(300)]]
                ok("1,200 waiting writes, 300 at once", answers == [("204", "", True)] * 1200, {x: answers.count(x) for x in set(answers)})
            else:
                # Stored a moment ago, so the next ones wait for the whole time, and the stop comes first.
                reply(line("c"))
                late = [line("c") for _ in range(20)]
                # A new measurement gets no directory: that flush fails, and there is no log.
                os.chmod(os.path.join(where, "data/arc/d"), 0o500)
                half = waiting("line-protocol", "text/plain", f"new v=1i {time.time_ns()}\nc v=1i {time.time_ns()}".encode())
                time.sleep(2)
                since = time.monotonic()
                p.send_signal(signal.SIGTERM)
                answers = [reply(c) for c in late]
                got = reply(half)
                os.chmod(os.path.join(where, "data/arc/d"), 0o700)
                took = time.monotonic() - since
                ok("a stop hides no flush that failed", got == ("500", "flush_failed_rows_at_risk", False), got)
                ok("a stop answers the writes that wait", answers == [("202", "shutdown", False)] * 20 and took < 10, (answers, took))
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
            out, err = p.communicate(timeout=60)
            ok("a server with waiting writes stops", p.returncode == 0, (p.returncode, end_of(out + err)))
        finally:
            if p.poll() is None:
                p.kill()
                p.communicate()

# A restored arc.db waits beside the current one. The start puts it in its place, and one that is no good stops the start.
def token_names(path):
    db = sqlite3.connect(path)
    try:
        return sorted(r[0] for r in db.execute("SELECT name FROM api_tokens WHERE enabled = 1"))
    finally:
        db.close()


with tempfile.TemporaryDirectory() as where:
    os.mkdir(where + "/data")
    current, waits = where + "/data/arc.db", where + "/data/arc.db.pending-restore"
    settings = {"ARC_AUTH_DB_PATH": "data/arc.db"}
    served(where, **settings)
    # The same database at an earlier time: another token was there, and the current one has a later token.
    for path, extra in ((waits, "restored"), (current, "later")):
        if path == waits:
            a, b = sqlite3.connect(current), sqlite3.connect(waits)
            a.backup(b)
            a.close()
            b.close()
        db = sqlite3.connect(path)
        db.execute("INSERT INTO api_tokens(name, token_hash, permissions) VALUES (?, ?, 'read')", (extra, "made-up-" + extra))
        db.commit()
        db.close()
    now = token_names(current)
    with open(waits, "rb") as f:
        good = f.read()
    for name, body in (("empty", b""), ("another file", b"x" * 5000), ("damaged", good[:100] + b"\xff" * (len(good) - 100))):
        with open(waits, "wb") as f:
            f.write(body)
        code, out, err = served(where, **settings)
        ok(f"a restored arc.db that is {name} stops the start", code == 1 and "pending-restore to keep the current database" in err and token_names(current) == now and not os.path.exists(current + ".before-restore"), (code, end_of(err)))
    with open(waits, "wb") as f:
        f.write(good)
    db = sqlite3.connect(waits)
    db.execute("INSERT INTO rbac_token_memberships(token_id, team_id) VALUES (1, 1)")
    db.commit()
    db.close()
    code, out, err = served(where, **settings)
    ok("a restored arc.db that this port does not support stops the start", code == 1 and "would not start with it" in err and token_names(current) == now, (code, end_of(err)))
    with open(waits, "wb") as f:
        f.write(good)
    code, out, err = served(where, **settings)
    got = token_names(current)
    ok("a restored arc.db is put in its place, and the one from before is kept", code == 0 and "restored" in got and "later" not in got and token_names(current + ".before-restore") == now and not os.path.exists(waits), (code, got, end_of(out + err)))
    ok("the log names the tokens that work again, and no hash", "restored" in out + err and "made-up-" not in out + err, end_of(out + err))
    ok("the files are private", all(os.stat(p).st_mode & 0o777 == 0o600 for p in (current, current + ".before-restore")))
    # Now the current one is damaged, and a restore repairs it.
    with open(waits, "wb") as f:
        f.write(good)
    with open(current, "wb") as f:
        f.write(b"x" * 5000)
    code, out, err = served(where, **settings)
    ok("a restored arc.db replaces one that is damaged", code == 0 and "restored" in token_names(current), (code, end_of(err)))

print(f"{failures} failed")
sys.exit(failures != 0)
