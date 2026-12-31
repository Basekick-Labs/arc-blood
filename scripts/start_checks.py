#!/usr/bin/env python3
"""Starts the built server with settings that it must refuse: `start_checks.py target/arc`.

A refused start exits with 1, says why, creates no file and shows no token. Each start gets a new,
empty working directory, which also holds its data.
"""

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
    env = {"PATH": os.environ["PATH"], "HOME": where, "ARC_TELEMETRY_ENABLED": "false", "ARC_SERVER_HOST": "127.0.0.1", **settings}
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
refused("an unknown sync mode of the log", "wal.sync_mode must be fsync, fdatasync or async, got \"none\"", ARC_WAL_ENABLED="true", ARC_WAL_SYNC_MODE="none")
refused("TLS, which is not here yet", "server.tls_enabled", ARC_SERVER_TLS_ENABLED="true")

with tempfile.TemporaryDirectory() as where:
    open(where + "/file", "w").close()
    p = start(where, ARC_SERVER_PORT=free_port(), ARC_WAL_ENABLED="true", ARC_WAL_DIRECTORY="./file/wal")
    try:
        out, err = p.communicate(timeout=60)
    except subprocess.TimeoutExpired:
        p.kill()
        out, err = p.communicate()
    ok("a log that cannot be opened: the reason, and no token", p.returncode == 1 and "Failed to initialize WAL writer" in err and not TOKEN.search(err), (p.returncode, end_of(err)))

# The same start without a mistake creates files and shows a token, so the checks above can fail.
with tempfile.TemporaryDirectory() as where:
    port = free_port()
    p = start(where, ARC_SERVER_PORT=port)
    for _ in range(300):
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=5).close()
            break
        except OSError:
            time.sleep(0.1)
    p.send_signal(signal.SIGTERM)
    try:
        out, err = p.communicate(timeout=60)
    except subprocess.TimeoutExpired:
        p.kill()
        out, err = p.communicate()
    ok("a good start creates files and shows a token", p.returncode == 0 and os.listdir(where) and TOKEN.search(err), (p.returncode, os.listdir(where), len(err)))

print(f"{failures} failed")
sys.exit(failures != 0)
