#!/usr/bin/env python3
"""Starts the built server with settings that it must refuse, and with a license that it must not trust: `start_checks.py target/arc`.

A refused start exits with 1, says why, creates no file and shows no token. Each start gets a new,
empty working directory, which also holds its data.
"""

import json
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request

BINARY = os.path.abspath(sys.argv[1])
TOKEN = re.compile(r"[A-Za-z0-9_-]{30,}")
failures = 0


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
    with tempfile.TemporaryDirectory() as where:
        p = start(where, **settings)
        try:
            out, err = p.communicate(timeout=60)
        except subprocess.TimeoutExpired:
            p.kill()
            out, err = p.communicate()
        ok(f"{name}: exit code 1 and the reason", p.returncode == 1 and want in err, (p.returncode, end_of(err)))
        ok(f"{name}: no file and no token", not os.listdir(where) and not TOKEN.search(out + err), (os.listdir(where), end_of(out), end_of(err)))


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
refused("TLS, which is not here yet", "server.tls_enabled", ARC_SERVER_TLS_ENABLED="true")
refused("an unknown sync mode of the log", "wal.sync_mode must be fsync, fdatasync or async, got \"none\"", ARC_WAL_ENABLED="true", ARC_WAL_SYNC_MODE="none")

with tempfile.TemporaryDirectory() as where:
    open(where + "/file", "w").close()
    p = start(where, ARC_SERVER_PORT=free_port(), ARC_WAL_ENABLED="true", ARC_WAL_DIRECTORY="./file/wal")
    try:
        out, err = p.communicate(timeout=60)
    except subprocess.TimeoutExpired:
        p.kill()
        out, err = p.communicate()
    ok("a log that cannot be opened: the reason, and no token", p.returncode == 1 and "Failed to initialize WAL writer" in err and not TOKEN.search(err), (p.returncode, end_of(err)))



def served(where, **settings):
    """Starts a server that must run, stops it when it answers, and returns its exit code and output.
    The answer of /health comes first in the output."""
    port, health = free_port(), ""
    p = start(where, ARC_SERVER_PORT=port, **settings)
    for _ in range(300):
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

UNLICENSED = '"license":{"tier":"oss","status":"unlicensed","source":"none"}'
for auth in ["true", "false"]:
    with tempfile.TemporaryDirectory() as where:
        code, out, err = served(where, ARC_LICENSE_KEY="ARC-NO-KEY", ARC_AUTH_ENABLED=auth)
        ok(f"/health says that a configured license is not used, auth.enabled={auth}", code == 0 and UNLICENSED in out and "ARC-NO-KEY" not in out + err, (code, end_of(out + err)))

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


def good(name, token=False, **settings):
    """Starts the server, asks for /health, and stops it. Its two outputs."""
    with tempfile.TemporaryDirectory() as where:
        port = free_port()
        p = start(where, ARC_SERVER_PORT=port, **settings)
        answer = b""
        for _ in range(300):
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=5) as r:
                    answer = r.read()
                break
            except OSError as e:
                answer = str(e).encode()
                if p.poll() is not None:
                    break
                time.sleep(0.1)
        if b'"status":"ok"' in answer:
            with socket.create_connection(("127.0.0.1", int(port)), timeout=10) as c:
                c.sendall(b"GET /health HTTP/1.1\r\nHost: x\r\nContent-Length: 65537\r\n\r\n")
                ok(f"{name}: a public route takes no long body without a token", c.recv(12) == b"HTTP/1.1 401")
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


# The same start without a mistake creates files and shows a token, so the checks above can fail.
good("a good start", token=True)

print(f"{failures} failed")
sys.exit(failures != 0)
