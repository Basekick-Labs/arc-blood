#!/usr/bin/env python3
"""Checks pkg/server over real sockets: routing, refusals, time limits, fairness, shutdown.

    blood build server_probe.main -o target/server_probe
    python3 scripts/server_checks.py target/server_probe [--tls] [part ...]

The parts run at the same time, each with its own server. Latency limits are wide, so that a busy
machine passes; they catch a loop that waits for a client or a worker.
"""
import atexit
import json
import os
import resource
import select
import signal
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
import threading
import time

HOST = b" HTTP/1.1\r\nHost: x\r\n"
HEALTH = b"GET /health" + HOST + b"\r\n"
failures = 0


def ok(name, good, info=""):
    global failures
    failures += not good
    print(("ok    " if good else "FAIL  ") + name + ("" if good else f"  {info}"), flush=True)


class Server:
    def __init__(self, host="127.0.0.1", workers=8, read=3000, write=3000, idle=5000, stop=10000, body=1 << 30, connections=10000, unknown=0, public=0, silent_log=False, wait=4000, silent=700):
        args = [host, workers, read, write, idle, stop, body, connections, unknown, public, wait, silent] + ([CERTIFICATES] if TLS else [])
        self.process = subprocess.Popen([BINARY, *map(str, args)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        # A check that fails must not leave its server behind.
        atexit.register(self.process.kill)
        self.port = int(self.process.stderr.readline().split()[1])
        self.lines = []
        self.signalled = False
        self.readers = [threading.Thread(target=f, daemon=True) for f in ([self._read] if silent_log else [self._read, self._read_log])]
        [t.start() for t in self.readers]

    def _read(self):
        for line in self.process.stderr:
            self.lines.append(line.strip())

    def _read_log(self):
        """Log lines as `log LEVEL COMPONENT: MESSAGE key=value ...`."""
        for line in self.process.stdout:
            e = json.loads(line)
            fields = "".join(f" {k}={v}" for k, v in e.items() if k not in ("level", "component", "message", "time"))
            self.lines.append(f"log {e['level']} {e['component']}: {e['message']}{fields}")

    def saw(self, text, seconds=5):
        end = time.time() + seconds
        while time.time() < end:
            if any(text in line for line in self.lines):
                return True
            time.sleep(0.01)
        return False

    def ask(self, path, **more):
        c = Client(self.port)
        try:
            return c.ask(path, **more)
        finally:
            c.close()

    def latency(self, count):
        """The median and the longest time of `count` requests to /health, in seconds."""
        times = []
        for _ in range(count):
            start = time.time()
            self.ask("/health")
            times.append(time.time() - start)
        times.sort()
        return times[count // 2], times[-1]

    def memory_mb(self):
        return int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(self.process.pid)])) >> 10

    def cpu_seconds(self):
        text = subprocess.check_output(["ps", "-o", "time=", "-p", str(self.process.pid)], text=True).strip()
        total = 0.0
        for part in text.replace("-", ":").split(":"):
            total = total * 60 + float(part)
        return total

    def begin_stop(self, sig=signal.SIGTERM):
        """Sends it once: a second signal in the last moments of the process would kill it."""
        if not self.signalled:
            self.signalled = True
            self.process.send_signal(sig)

    def stop(self, name, want=0, sig=signal.SIGTERM):
        self.begin_stop(sig)
        try:
            code = self.process.wait(25)
        except subprocess.TimeoutExpired:
            self.process.kill()
            code = "none, it hung"
        # Its last lines may still be on their way to `lines`.
        [t.join(10) for t in self.readers]
        ok(f"{name}: exit code {want}", code == want, code)


def turned_away(port):
    """Whether one more connection is refused: with 503, or without an answer where that would need a handshake."""
    try:
        return Client(port).answer()[0] == 503
    except OSError:
        return bool(TLS)


class Client:
    def __init__(self, port, host="127.0.0.1", seconds=15, shake=True):
        self.socket = socket.create_connection((host, port), 5)
        self.socket.settimeout(seconds)
        if TLS and shake:
            # An end without `close_notify` is an error here, see `cut`.
            self.socket = TLS.wrap_socket(self.socket, suppress_ragged_eofs=False)
        self.file = self.socket.makefile("rb")

    def send(self, data):
        self.socket.sendall(data)

    def request(self, path, method="GET", body=None, extra="", version="1.1"):
        length = "" if body is None else f"Content-Length: {len(body)}\r\n"
        self.send(f"{method} {path} HTTP/{version}\r\nHost: x\r\n{length}{extra}\r\n".encode() + (body or b""))

    def answer(self, head_only=False):
        """Status, headers and body of the next answer; status 0 when the connection ended."""
        line = self.file.readline().split()
        if not line:
            return 0, {}, b""
        headers = {}
        while (text := self.file.readline().decode().strip()):
            key, value = text.split(": ", 1)
            headers[key] = value
        length = 0 if head_only else int(headers.get("Content-Length", 0))
        return int(line[1]), headers, self.file.read(length)

    def ask(self, path, head_only=False, **more):
        self.request(path, **more)
        return self.answer(head_only)

    def rest(self):
        """Everything until the connection ends, and how it ended."""
        data = b""
        try:
            while (part := self.socket.recv(1 << 20)):
                data += part
            return data, "closed"
        except OSError as e:
            return data, type(e).__name__

    def swap(self, data):
        """Sends `data` and closes the client's side, while it reads all that comes back."""
        self.socket.setblocking(False)
        got, waits = b"", (BlockingIOError, ssl.SSLWantReadError, ssl.SSLWantWriteError)
        while data:
            before = len(data), len(got)
            try:
                data = data[self.socket.send(data[:16384]):]
            except waits:
                pass
            try:
                got += self.socket.recv(1 << 20)
            except waits:
                pass
            if (len(data), len(got)) == before:
                select.select([self.socket], [], [], 0.01)
        self.socket.settimeout(15)
        self.end_sending()
        return got + self.rest()[0]

    def next_line(self):
        """The next line, or nothing at the end of the connection, however it ends."""
        try:
            return self.file.readline()
        except ssl.SSLEOFError:
            return b""

    def end_sending(self):
        """Closes the client's side of TCP."""
        with socket.socket(fileno=os.dup(self.socket.fileno())) as s:
            s.shutdown(socket.SHUT_WR)

    def closed(self):
        return self.rest() == (b"", "closed")

    def close(self):
        self.file.close()
        self.socket.close()


def together(*jobs):
    threads = [threading.Thread(target=job) for job in jobs]
    for t in threads:
        t.start()
    return threads


def join(threads):
    for t in threads:
        t.join()


def requests():
    s = Server(host="")
    c = Client(s.port)
    ok("an inline route", c.ask("/health")[::2] == (200, b'{"status":"ok"}'))
    ok("a body comes back", c.ask("/echo", method="POST", body=b"abc")[2] == b"abc")
    status, headers, _ = c.ask("/health", method="HEAD", head_only=True)
    ok("HEAD has the length and no body", (status, headers["Content-Length"]) == (200, "15") and c.ask("/wait/1")[2] == b"waited")
    ok("404 names method and path", c.ask("/nope?x=1")[2] == b'{"error":"Cannot GET /nope"}')
    ok("405 names the methods", c.ask("/health", method="POST", body=b"")[1].get("Allow") == "GET, HEAD")
    _, headers, body = c.ask("/headers")
    ok("a header with a line break is dropped", "X-Ok" in headers and not {"X-Bad", "X-Injected"} & set(headers) and body == b"x", headers)
    status, headers, _ = c.ask("/none")
    ok("204 has no length", status == 204 and "Content-Length" not in headers)
    c.send(b"POST /echo" + HOST + b"Transfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n")
    time.sleep(0.1)
    c.send(b"2\r\nde\r\n0\r\n\r\n")
    ok("a chunked body", c.answer()[2] == b"abcde")
    c.request("/wait/200")
    c.request("/echo", method="POST", body=b"two")
    c.request("/health")
    ok("answers keep the order of the requests", [c.answer()[2][:3] for _ in range(3)] == [b"wai", b"two", b'{"s'])
    c.close()
    c = Client(s.port)
    c.request("/health", version="1.0")
    ok("HTTP/1.0 closes", c.answer()[0] == 200 and c.closed())
    c = Client(s.port)
    c.send(b"POST /echo" + HOST + b"Content-Length: 5\r\nExpect: 100-continue\r\n\r\n")
    first = c.file.readline() + c.file.readline()
    c.send(b"hello")
    ok("100 Continue", first == b"HTTP/1.1 100 Continue\r\n\r\n" and c.answer()[2] == b"hello", first)
    big = os.urandom(1 << 20) * 40
    ok("a body of 40 MB", s.ask("/echo", method="POST", body=big)[2] == big)
    s.stop("requests")


def refusals():
    s = Server(body=1000)
    post = b"POST /echo" + HOST
    for name, raw, want in (
        ("no request line", b"GARBAGE\r\n\r\n", 400),
        ("no Host", b"GET /health HTTP/1.1\r\n\r\n", 400),
        ("an unknown version", b"GET / HTTP/3.0\r\nHost: x\r\n\r\n", 400),
        ("a head over 4096 bytes", b"GET /" + HOST + b"A: " + b"a" * 5000 + b"\r\n\r\n", 431),
        ("a body over the limit", post + b"Content-Length: 1001\r\n\r\n", 413),
        ("a chunk over the limit", post + b"Transfer-Encoding: chunked\r\n\r\n3e9\r\n" + b"a" * 1001 + b"\r\n0\r\n\r\n", 413),
        ("a bad chunk size", post + b"Transfer-Encoding: chunked\r\n\r\nzz\r\n", 400),
        ("Content-Length with Transfer-Encoding", post + b"Content-Length: 3\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n", 400),
        ("two different lengths", post + b"Content-Length: 3\r\nContent-Length: 4\r\n\r\nabcd", 400),
        ("the same length twice", post + b"Content-Length: 3\r\nContent-Length: 3\r\n\r\nabc", 400),
    ):
        c = Client(s.port)
        c.send(raw)
        status = c.answer()[0]
        ok(f"{name}: {want}, then closed", status == want and c.closed(), status)
        c.close()
    ok("a body of exactly the limit", len(s.ask("/echo", method="POST", body=b"a" * 1000)[2]) == 1000)
    s.stop("refusals")

    s = Server()
    c = Client(s.port)
    c.send(post + b"X-Api-Key: bad\r\nContent-Length: 500000000\r\nExpect: 100-continue\r\n\r\n")
    ok("a bad token is refused before the body", c.answer()[0] == 401 and c.closed())
    bad = []
    for _ in range(10):
        c = Client(s.port)
        try:
            c.send(post + b"X-Api-Key: bad\r\nContent-Length: 3000000\r\n\r\n")
            for _ in range(12):
                c.send(b"x" * 100000)
                time.sleep(0.002)
        except OSError as e:
            bad.append(type(e).__name__)
            continue
        data, end = c.rest()
        if b" 401 " not in data[:20] or end != "closed":
            bad.append((data[:20], end))
    ok("a refusal does not reset a client that is still sending", not bad, bad)
    s.stop("early refusals")

    # The tokens `once` and `less` lose their rights after their first check. The server asks for
    # the body only after that.
    for token, path, name in (("once", "/echo", "is revoked"), ("less", "/own", "loses its rights")):
        s = Server()
        c = Client(s.port)
        c.send(f"POST {path}".encode() + HOST + f"X-Api-Key: {token}\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\n".encode())
        asked = c.file.readline() + c.file.readline()
        c.send(b"write" + HEALTH)
        status = c.answer()[0]
        ok(f"a token that {name} while the body arrives is refused", b" 100 " in asked and status == 401, (asked, status))
        ok("and the connection goes on", c.answer()[0] == 200)
        s.stop("late refusal")
    s = Server()
    ok("a body that is there at once needs one check", s.ask("/own", method="POST", body=b"write", extra="X-Api-Key: less\r\n")[0] == 200)
    s.stop("one check")


def unknown_callers():
    s = Server(body=1 << 20, unknown=1000)
    for path, name in (("/health", "an inline route"), ("/open", "a public route")):
        for size, want in ((1000, 200), (1001, 401), (500000, 401)):
            c = Client(s.port)
            # One of the refused bodies is there at once, the other never comes.
            c.send(f"GET {path}".encode() + HOST + b"Content-Length: %d\r\n\r\n" % size + b"a" * (size if size < 2000 else 0))
            status, _, body = c.answer()
            right = want == 200 or body == b'{"error":"Authentication required","success":false}' and c.closed()
            ok(f"{name}, {size} bytes without a token: {want}", status == want and right, (status, body))
            c.close()
        for size, want in ((1000, 200), (1001, 413)):
            c = Client(s.port)
            c.send(f"GET {path}".encode() + HOST + b"Transfer-Encoding: chunked\r\n\r\n%x\r\n" % size + b"a" * size + b"\r\n0\r\n\r\n")
            status = c.answer()[0]
            ok(f"{name}, a chunk of {size} bytes without a token: {want}", status == want, status)
            c.close()
    c = Client(s.port)
    big = b"a" * 500000
    ok("a caller with a token may send more", c.ask("/echo", method="POST", body=big, extra="X-Api-Key: good\r\n")[2] == big)
    lines = [x for x in s.lines if "without a valid credential" in x]
    ok("bodies refused for their length get one line a minute", len(lines) == 1 and lines[0].endswith("method=GET path=/health content_length=1001 limit=1000"), s.lines)
    ok("the limit ends with the request", c.ask("/health", body=b"a" * 1000)[0] == 200 and c.ask("/echo", method="POST", body=big, extra="X-Api-Key: good\r\n")[2] == big)
    s.stop("unknown callers")

    # The other way to be refused: a token that is wrong, on a route that needs one.
    s = Server(body=1 << 20, unknown=1000)
    for size, want in ((2000000, 413), (500000, 401), (500000, 401), (900, 401)):
        c = Client(s.port)
        c.send(b"POST /echo" + HOST + b"X-Api-Key: bad\r\nContent-Length: %d\r\n\r\n" % size)
        ok(f"a wrong token and {size} bytes that have not come: {want}", c.answer()[0] == want and c.closed())
    ok("the short one has a line of its own", s.saw("path=/echo status=401"), s.lines)
    lines = [x for x in s.lines if "status=401" in x or "without a valid" in x]
    ok("and the long ones have one together", len(lines) == 2 and lines[0].endswith("method=POST path=/echo content_length=500000 limit=1000"), lines)
    s.stop("wrong tokens")

    # Clients that send a request and are gone before the server looks: none may run without an address.
    s = Server()
    for _ in range(300):
        c = Client(s.port, shake=False)
        c.send(b"GET /open" + HOST + b"X-Api-Key: bad\r\n\r\n")
        c.socket.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        c.file.close()
        c.socket.close()
    s.ask("/open", extra="X-Api-Key: bad\r\n")
    ok("a request of a client that is gone has its address or does not run", s.saw("ip=127.0.0.1") and not any(x.endswith("ip=") for x in s.lines), [x for x in s.lines if x.endswith("ip=")][:3])
    s.stop("clients that are gone")


def public_routes():
    """A limit for the bodies that callers without a token send to public routes only."""
    s = Server(body=1 << 20, public=1000)
    for path, method in [("/health", "GET"), ("/echo", "POST")]:
        for size, want in [(1000, 200), (1001, 401)]:
            got = s.ask(path, method=method, body=b"a" * size)
            ok(f"{path} with {size} bytes", got[0] == want, got)
    c = Client(s.port)
    c.send(b"POST /echo" + HOST + b"Transfer-Encoding: chunked\r\n\r\n3e9\r\n" + b"a" * 1001 + b"\r\n0\r\n\r\n")
    ok("a chunked body that grows past it", c.answer()[0] == 413)
    c.close()
    ok("a token lifts it", s.ask("/echo", method="POST", body=b"a" * 500000, extra="X-Api-Key: good\r\n")[0] == 200)
    ok("the log names the limit", s.saw("refused before its body was read (the limit of public routes)") and s.saw("limit=1000"))
    c = Client(s.port)
    c.send(b"GET /health" + HOST + b"Transfer-Encoding: chunked\r\n\r\n3e9\r\n" + b"a" * 1001 + b"\r\n0\r\n\r\n")
    ok("also for a route that the loop answers", c.answer()[0] == 413)
    c.close()
    ok("a route with a token is not limited", s.ask("/own", method="POST", body=b"a" * 500000, extra="X-Api-Key: good\r\n")[0] == 200)
    ok("and refuses a wrong one", s.ask("/own", method="POST", body=b"a" * 5000, extra="X-Api-Key: bad\r\n")[0] == 401)
    s.stop("public routes")
    s = Server(body=5000, public=65536)
    ok("no limit above that of all bodies", s.ask("/echo", method="POST", body=b"a" * 5000)[0] == 200)
    s.stop("public routes with a small limit for all")
    s = Server(body=1 << 20, public=1000, unknown=5000)
    ok("a configured limit wins", [s.ask("/echo", method="POST", body=b"a" * n)[0] for n in (5000, 5001)] == [200, 401])
    s.stop("public routes with a configured limit")


def counts():
    """What Go Arc counts as a request, a failure and a check of a token."""
    s = Server(body=1 << 20, unknown=1000)
    big = b"a" * 500000

    def send(raw):
        c = Client(s.port)
        c.send(raw)
        status = c.answer()[0]
        c.close()
        return status

    answers = [
        s.ask("/health")[0], s.ask("/wait/20")[0], s.ask("/health", method="HEAD", head_only=True)[0], s.ask("/nope")[0], s.ask("/health", method="POST", body=b"")[0],
        # Its token is checked before the body and after it, but it counts once.
        s.ask("/echo", method="POST", body=big, extra="X-Api-Key: good\r\n")[0],
        s.ask("/own", method="POST", body=b"", extra="X-Api-Key: bad\r\n")[0],
    ]
    # The server refuses these before any handler.
    answers += [
        send(b"GARBAGE\r\n\r\n"),
        send(b"GET /health" + HOST + b"Content-Length: 1001\r\n\r\n"),
        send(b"POST /echo" + HOST + b"X-Api-Key: bad\r\nContent-Length: 500000\r\n\r\n"),
        send(b"POST /echo" + HOST + b"Content-Length: 2000000\r\nX-Api-Key: good\r\n\r\n"),
    ]
    ok("the requests to count", answers == [200, 200, 200, 404, 405, 200, 401, 400, 401, 401, 413], answers)
    got = json.loads(s.ask("/counts")[2])
    http, auth = got["http"], got["auth"]
    ok("requests, successes with 404 and 405, and errors", [http[k] for k in ("requests_total", "requests_success", "requests_error", "latency_count")] == [7, 6, 1, 7], http)
    ok("the latency", http["latency_sum_us"] >= 20000, http)
    ok("checks of a token and failures", [auth[k] for k in ("requests_total", "failures_total")] == [4, 3], auth)
    # Five lines, 200 ms apart. A stream is counted just after its last byte.
    c = Client(s.port)
    c.request("/drip/5", extra="Connection: close\r\n")
    ok("a stream", b"4\n" in c.rest()[0])
    time.sleep(0.5)
    later = json.loads(s.ask("/counts")[2])["http"]
    ok("a stream counts until it begins", later["requests_total"] == 9 and later["latency_sum_us"] - http["latency_sum_us"] < 500000, later)
    ok("an answer is not in its own numbers, but in the next", json.loads(s.ask("/counts")[2])["http"]["requests_total"] == 10)
    s.stop("counts")


def browsers():
    """CORS and compressed bodies: answered before the token, neither counted nor logged."""
    s = Server(body=1 << 20, unknown=1000)
    page = b"Origin: http://a\r\n"
    asks = page + b"Access-Control-Request-Method: POST\r\n"
    zipped = b"Content-Encoding: gzip\r\n"

    def on(c, raw):
        c.send(raw)
        status, headers, body = c.answer()[:3]
        return status, headers.get("Access-Control-Allow-Origin"), headers.get("Vary", "")[-6:], "X-Frame-Options" in headers, body[:30]

    c = Client(s.port)
    ok("a preflight is answered for any path", on(c, b"OPTIONS /nope" + HOST + asks + b"\r\n") == (204, "*", "Origin", False, b""))
    ok("the next request on the connection has no CORS", on(c, b"GET /health" + HOST + b"\r\n")[:4] == (200, None, "", True))
    ok("an answer that a page may read", on(c, b"GET /health" + HOST + page + b"\r\n")[:4] == (200, "*", "", True))
    ok("OPTIONS that names no method", on(c, b"OPTIONS /health" + HOST + page + b"\r\n")[:4] == (405, None, "Origin", True))
    d = Client(s.port)
    d.send(b"GET /drip/2" + HOST + page + b"Connection: close\r\n\r\n")
    ok("a stream", b"Access-Control-Allow-Origin: *\r\n" in d.rest()[0])
    d.close()
    late = b"POST /own" + HOST + zipped + b"Content-Length: 5\r\n\r\n"
    c.send(late)
    time.sleep(0.2)
    ok("415 without a token, after a body that comes late", on(c, b"12345")[0::4] == (415, b'{"error":"Content-Encoding is '))
    ok("and the connection goes on", on(c, b"GET /health" + HOST + b"\r\n")[0] == 200)
    ok("a write takes a compressed body", on(c, b"POST /WRITE/" + HOST + zipped + b"Content-Length: 0\r\n\r\n")[0] == 404)
    c.close()
    long = b"POST /echo" + HOST + zipped + b"Content-Length: 5000\r\n"
    c = Client(s.port)
    ok("a long body needs a token first", on(c, long + page + b"X-Api-Key: bad\r\n\r\n")[:2] == (401, "*"))
    c.close()
    c = Client(s.port)
    ok("with a token it is read and refused", on(c, long + b"X-Api-Key: good\r\n\r\n" + b"a" * 5000)[0] == 415)
    c.close()
    time.sleep(0.5)
    http = json.loads(s.ask("/counts")[2])["http"]
    # /health three times, OPTIONS, the stream and /WRITE/.
    ok("preflights and 415 are not counted", http["requests_total"] == 6 and http["requests_error"] == 0, http)
    s.stop("browsers")

    # Without a limit for unknown callers, which is the default, a long body must not be read either.
    s = Server(body=1 << 28)
    before = s.memory_mb()
    for name, head, want in [("415", b"POST /echo" + HOST + zipped, 415), ("a preflight", b"OPTIONS /echo" + HOST + asks, 204)]:
        for kind, length in [("long", b"Content-Length: 200000000\r\n"), ("chunked", b"Transfer-Encoding: chunked\r\n"), ("expected", b"Content-Length: 200000000\r\nExpect: 100-continue\r\n")]:
            c = Client(s.port, seconds=5)
            c.send(head + length + b"\r\n")
            status, headers = c.answer()[:2]
            ok(f"{name} at once, {kind} body", status == want and headers.get("Connection") == "close", (status, headers))
            c.close()
    c = Client(s.port, seconds=5)
    try:
        c.send(b"POST /echo" + HOST + zipped + b"Content-Length: 200000000\r\n\r\n")
        for _ in range(100):
            c.send(b"a" * 1000000)
    except OSError:
        pass
    ok("a long body is not kept", s.memory_mb() - before < 50, s.memory_mb() - before)
    c.close()
    ok("64 KiB is still read", on(Client(s.port), b"POST /echo" + HOST + zipped + b"Content-Length: 65536\r\n\r\n" + b"a" * 65536)[0] == 415)
    s.stop("browsers without a limit")


def threads():
    # Only Linux counts threads, and root is exempt.
    if sys.platform != "linux" or os.getuid() == 0:
        return
    command = [BINARY, "127.0.0.1", "8", "3000", "3000", "3000", "3000", "1000", "10", "0"]
    # Eight workers, the writer of the log and the main thread need ten.
    for most in (1, 4, 9):
        p = subprocess.Popen(["prlimit", f"--nproc={most}", *command], stderr=subprocess.PIPE, text=True)
        try:
            text = p.communicate(timeout=20)[1]
        except subprocess.TimeoutExpired:
            p.kill()
            text = "it did not stop"
        ok(f"with at most {most} threads the server does not start", p.returncode == 1 and "worker threads" in text, (p.returncode, text))


def times():
    s = Server(read=2000, write=2000, idle=3000)
    took = {}

    def until_closed(name, first, answers=0):
        c = Client(s.port)
        c.send(first)
        for _ in range(answers):
            c.answer()
        start = time.time()
        data, _ = c.rest()
        took[name] = (time.time() - start, data[:12])

    def drip():
        c = Client(s.port)
        start = time.time()
        try:
            c.send(b"GET /health HTTP/1.1\r\n")
            for i in range(20):
                c.send(b"X-%d: a\r\n" % i)
                time.sleep(0.3)
        except OSError:
            pass
        took["drip"] = (time.time() - start, b"")

    slow = Client(s.port, seconds=3)
    slow.request("/big/64")
    waiting = together(
        lambda: until_closed("nothing", b""), lambda: until_closed("half a head", b"GET /he"),
        lambda: until_closed("half a body", b"POST /echo" + HOST + b"Content-Length: 100\r\n\r\nabc"),
        lambda: until_closed("idle", HEALTH, 1), drip)
    time.sleep(0.3)
    ok("stalled clients do not delay others", s.latency(100)[1] < 0.5)
    join(waiting)
    for name in ("nothing", "half a head", "half a body"):
        seconds, data = took[name]
        ok(f"{name}: 408 after the read time", 1.8 < seconds < 3.5 and data == b"HTTP/1.1 408", took[name])
    ok("a quiet connection is closed without a word after the idle time", 2.8 < took["idle"][0] < 4.5 and not took["idle"][1], took["idle"])
    ok("bytes that drip in do not extend the read time", took["drip"][0] < 5.5, took["drip"])
    received = len(slow.rest()[0])
    ok("a client that stops reading is cut off", received < 64 << 20, received)
    s.stop("times")


def workers():
    s = Server(workers=8)
    start, done = time.time(), []
    waiting = together(*[lambda: (s.ask("/wait/1500"), done.append(time.time() - start))] * 17)
    time.sleep(0.3)
    slowest = s.latency(200)[1]
    ok("/health answers while every worker is busy", slowest < 0.5, slowest)
    join(waiting)
    ok("17 requests on 8 workers take three rounds", len(done) == 17 and 4.4 < max(done) < 6.5, max(done))
    wrong = []

    def many():
        c = Client(s.port)
        for i in range(200):
            body = b"%d" % i * 10
            if c.ask("/echo", method="POST", body=body)[2] != body:
                wrong.append(i)

    join(together(*[many] * 30))
    ok("6000 bodies on 30 connections", not wrong, wrong[:5])
    s.stop("workers")


def later():
    """Requests that another task answers, long after their worker went on with something else."""
    s = Server(workers=2)

    def post(path, **more):
        c = Client(s.port)
        c.request(path, "POST", b"x" * 1000, **more)
        return c

    for how, want in [("before", (200, b"before")), ("200", (200, b"later")), ("never", (500, b'{"error":"Internal Server Error"}'))]:
        for version in ["1.1", "1.0"]:
            c = post(f"/later/{how}", version=version)
            status, _, body = c.answer()
            ok(f"/later/{how} over HTTP/{version}", (status, body) == want, (status, body))
            c.close()
    got = json.loads(s.ask("/counts")[2])["http"]
    ok("they count as requests, but not for the latency", [got[k] for k in ("requests_total", "requests_error", "latency_count")] == [6, 2, 0], got)
    ok("the observer has the answer and the whole time, but no body", s.saw("observed 200 after 2") and s.saw("observed 500 after") and not any("observed" in x and not x.endswith("with 0 bytes") for x in s.lines), s.lines)
    c = post("/later/300")
    c.request("/open")
    ok("a request that was sent early waits for its turn", [c.answer()[2], c.answer()[2]] == [b"later", b"open"])
    ok("the connection goes on", c.ask("/later/50", method="POST", body=b"")[2] == b"later")
    c.close()
    # Far more of them than workers.
    start = time.time()
    many = [post("/later/2500") for _ in range(200)]
    ok("other requests are answered meanwhile", [s.ask(p)[0] for p in ["/health", "/open", "/wait/1"]] == [200] * 3 and time.time() - start < 2.4, time.time() - start)
    for c in many[:50]:
        c.close()
    ok("150 of 200 answers, the others left", [c.answer()[2] for c in many[50:]] == [b"later"] * 150)
    [c.close() for c in many[50:]]
    ok("all workers still work", all(s.ask("/open")[0] == 200 for _ in range(5)))
    # The stop has the time of its requests, and not the one of these waits.
    many = [post("/later/60000") for _ in range(1000)]
    ok("1000 wait", s.ask("/open")[0] == 200)
    start = time.time()
    s.begin_stop()
    got = [c.answer()[2] for c in many]
    ok("a stop answers them all", got == [b"stopping"] * 1000, {x: got.count(x) for x in set(got)})
    s.stop("requests that are answered later")
    ok("and soon", time.time() - start < 8, time.time() - start)
    [c.close() for c in many]


def room():
    """Large bodies are only read while there is room for them, here 4 MB, and wait 4 seconds for it."""
    mb = 1 << 20
    s = Server(workers=4, read=8000)

    def post(ms, size, sent=None, extra="", path="/hold"):
        """A request with a body of `size`, of which only `sent` bytes go out."""
        c = Client(s.port)
        c.send(f"POST {path}/{ms} HTTP/1.1\r\nHost: x\r\nContent-Length: {size}\r\n{extra}\r\n".encode())
        c.sender = threading.Thread(target=push, args=(c, size if sent is None else sent), daemon=True)
        c.sender.start()
        return c

    def push(c, count):
        try:
            c.send(b"x" * count)
        except OSError:
            pass

    def took(c):
        start = time.time()
        if TLS:
            # Python's TLS sockets are not made for two threads at once. What is refused is thrown away, so this ends.
            c.sender.join(15)
        got = c.answer()
        c.close()
        return got[0], got[2], time.time() - start

    def free(name):
        """All of the room is there again: 4 MB come in beside nothing."""
        got = took(post(0, 4 * mb))
        ok(f"{name}: the room is free again", got[:2] == (200, b"%d" % (4 * mb)) and got[2] < 3, got)

    start = time.time()
    got = [took(c) for c in [post(600, 2 * mb) for _ in range(4)]]
    ok("two at once, four in two turns", [g[0] for g in got] == [200] * 4 and time.time() - start > 1.1, (got, time.time() - start))
    first = post(1000, mb * 3 // 2)
    time.sleep(0.2)
    got = took(post(0, 9 * mb))
    ok("one above all of the room goes alone", got[:2] == (200, b"%d" % (9 * mb)) and got[2] > 0.6, got)
    took(first)
    # 2 MB would fit beside the first, but 4 MB were there before them.
    first = post(1000, 2 * mb)
    time.sleep(0.2)
    large = post(800, 4 * mb)
    time.sleep(0.2)
    got = took(post(0, 2 * mb))
    ok("first come, first served", got[0] == 200 and got[2] > 1.2, got)
    ok("the two before it", [took(c)[0] for c in (first, large)] == [200] * 2)
    start = time.time()
    first = post(2500, 3 * mb)
    time.sleep(0.2)
    small = [took(post(0, n)) for n in (10, mb)]
    ok("small ones do not wait", [g[0] for g in small] == [200] * 2 and time.time() - start < 2.4, small)
    took(first)
    # The wait has an end, and the answer reaches a client that still sends.
    first = post(5500, 4 * mb)
    time.sleep(0.2)
    second = post(0, 3 * mb)
    got = took(second)
    ok("no room in time", got[:2] == (503, b"no room") and 3.5 < got[2] < 5.2, got)
    ok("and is counted in the log", s.saw("Large uploads refused: others kept the room for them for too long refused=1"), s.lines)
    ok("the one that had it", took(first)[0] == 200)
    free("after a refusal")
    # Who may not use the route neither waits nor gets a place.
    first = post(3000, 4 * mb)
    time.sleep(0.2)
    got = [took(post(0, 2 * mb, 0, extra, "/held")) for extra in ("", "X-Api-Key: bad\r\n", "X-Api-Key: weak\r\n")]
    ok("refused before the line", [g[0] for g in got] == [401, 401, 403] and max(g[2] for g in got) < 1.5, got)
    took(first)
    c = post(0, 4 * mb, mb, "", "/held")
    ok("and without a place", took(post(0, 4 * mb, None, "X-Api-Key: good\r\n", "/held"))[0] == 200 and took(c)[0] == 401)
    # Nothing else waits for them, and workers stay free.
    first = post(1200, 4 * mb)
    time.sleep(0.2)
    waiting = [post(0, 2 * mb) for _ in range(40)]
    time.sleep(0.2)
    ok("other requests meanwhile", [s.ask(p)[0] for p in ("/health", "/open", "/wait/1")] == [200] * 3 and s.latency(20)[1] < 0.5)
    for c in waiting[::2]:
        c.close()
    ok("those that stayed have their answers", [took(c)[0] for c in waiting[1::2]] == [200] * 20)
    took(first)
    free("half of them left")
    # `100 Continue` comes with the place, not before.
    first = post(900, 4 * mb)
    time.sleep(0.2)
    c = post(0, 2 * mb, 0, "Expect: 100-continue\r\n")
    ok("no 100 Continue without room", not select.select([c.socket], [], [], 0.3)[0])
    line = c.file.readline()
    c.file.readline()
    c.send(b"x" * 2 * mb)
    ok("it comes with the place", line.startswith(b"HTTP/1.1 100") and took(c)[0] == 200, line)
    took(first)
    # Without a length it takes all of the room, until its size is known.
    def chunked(ms, size, end=True):
        c = Client(s.port)
        c.send(f"POST /hold/{ms} HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n".encode())
        def go():
            try:
                for _ in range(size // 65536):
                    c.send(b"10000\r\n" + b"x" * 65536 + b"\r\n")
                if end:
                    c.send(b"0\r\n\r\n")
            except OSError:
                pass
        c.sender = threading.Thread(target=go, daemon=True)
        c.sender.start()
        return c
    start = time.time()
    got = [took(c) for c in [chunked(600, 2 * mb), chunked(600, 2 * mb)]]
    ok("two without a length go one after the other", [g[:2] for g in got] == [(200, b"%d" % (2 * mb))] * 2 and time.time() - start > 1.1, (got, time.time() - start))
    first = chunked(3000, 2 * mb)
    time.sleep(0.5)
    got = took(post(0, 2 * mb))
    ok("one that is complete holds only its size", got[0] == 200 and got[2] < 2, got)
    took(first)
    free("after chunks")
    # Every way out while the body arrives.
    c = post(0, 4 * mb, mb)
    time.sleep(0.3)
    c.close()
    free("a client that leaves in the middle")
    c = chunked(0, 2 * mb, end=False)
    time.sleep(0.3)
    c.close()
    free("one that leaves between chunks")
    c = post(0, 4 * mb, 2 * mb)
    time.sleep(0.3)
    start = time.time()
    second = post(0, 2 * mb)
    got = took(second)
    ok("a silent client loses its place to one that waits", got[0] == 200 and 0.5 < got[2] < 3 and took(c)[0] == 408, got)
    c = post(0, 4 * mb, 2 * mb)
    time.sleep(1.2)
    c.send(b"x" * 2 * mb)
    ok("and keeps it when nobody waits", took(c)[0] == 200)
    c = post(0, 4 * mb, 2 * mb)
    got = took(c)
    ok("the time for a whole request still counts", got[0] == 408 and 6 < got[2] < 11, got)
    free("after 408")
    # A wait is not the client's time.
    whole, s = s, Server(read=2000, wait=8000, silent=30000)
    first = post(3000, 4 * mb)
    time.sleep(0.2)
    c = post(0, 2 * mb, mb)
    time.sleep(3.3)
    c.send(b"x" * mb)
    ok("the wait is added to the time for the body", took(c)[0] == 200)
    took(first)
    s.stop("a wait above the read time")
    # Nobody who waits is there for as long as the client has been silent, but the place goes all the same.
    s = Server(read=0, idle=5000, wait=600, silent=1500)
    c = post(0, 4 * mb, mb)
    time.sleep(0.3)
    got = []
    while not got or got[-1] == 503 and len(got) < 12:
        got.append(took(post(0, 2 * mb))[0])
    ok("a silent client loses its place to those that ask again and again", got[0] == 503 and got[-1] == 200 and took(c)[0] == 408, got)
    s.stop("no read time")
    s = Server(wait=0)
    first = post(1500, 4 * mb)
    time.sleep(0.2)
    got = took(post(0, 2 * mb))
    ok("a wait without an end", got[0] == 200 and got[2] > 0.8, got)
    took(first)
    s.stop("no limit for the wait")
    # Half of the room in pieces of 1 MB is 2.
    s = Server(wait=8000)
    first = post(2500, 4 * mb)
    time.sleep(0.2)
    begun = [chunked(0, 2 * mb) for _ in range(4)]
    got = [took(c)[0] for c in begun]
    ok("only a few wait with the beginning of their body", sorted(got) == [200, 200, 503, 503], got)
    took(first)
    first = post(2000, 4 * mb)
    time.sleep(0.2)
    c = chunked(0, 2 * mb)
    time.sleep(0.5)
    s.begin_stop()
    ok("a stop answers one of them too", took(c)[0] == 503 and took(first)[0] == 200)
    s.stop("a stop while a body has begun")
    s = whole
    # The quarter of 8 connections is 2.
    few = Server(connections=8, read=8000)
    s, whole = few, s
    first = post(3000, 4 * mb)
    time.sleep(0.2)
    line = [post(0, 2 * mb) for _ in range(2)]
    time.sleep(0.2)
    got = took(post(0, 2 * mb))
    ok("the line is full", got[0] == 503 and got[2] < 2, got)
    ok("those in it are not disturbed", [took(c)[0] for c in line + [first]] == [200] * 3)
    few.stop("a short line")
    s = whole
    # A stop answers those that wait at once.
    first = post(3000, 4 * mb)
    time.sleep(0.2)
    waiting = [post(0, 2 * mb) for _ in range(10)]
    time.sleep(0.2)
    start = time.time()
    s.begin_stop()
    got = [took(c) for c in waiting]
    ok("a stop answers those that wait", [g[0] for g in got] == [503] * 10 and time.time() - start < 2, got)
    ok("and lets the one with a place end", took(first)[0] == 200)
    s.stop("room for large bodies")


def chunks(c):
    """The next chunked answer: headers, chunks with their arrival times, trailers. The trailers are None when it breaks off."""
    headers, start = [], time.time()
    while (line := c.file.readline().strip()):
        headers.append(line)
    parts = []
    while (line := c.next_line()):
        size = int(line, 16)
        if size == 0:
            trailers = []
            while (line := c.file.readline().strip()):
                trailers.append(line)
            return headers, parts, trailers
        parts.append((c.file.read(size), time.time() - start))
        c.file.readline()
    return headers, parts, None


def streams():
    s = Server(write=1500, stop=4000)
    c = Client(s.port)
    c.request("/stream/3")
    c.request("/echo", method="POST", body=b"next")
    headers, parts, trailers = chunks(c)
    ok("a stream arrives whole", sum(len(p) for p, _ in parts) == 3 << 20)
    ok("with the trailers that were announced", b"Trailer: Megabytes, Unused" in headers and trailers == [b"Megabytes: 3"], trailers)
    ok("the next request waits for its end", c.answer()[2] == b"next")
    c.request("/stream/0")
    ok("an empty stream", chunks(c)[1:] == ([], [b"Megabytes: 0"]))
    c.request("/drip/4")
    _, parts, _ = chunks(c)
    ok("each flush arrives at once", len(parts) >= 4 and parts[0][1] < 0.3 and parts[-1][1] > 0.5, parts)
    status, headers, _ = c.ask("/stream/2", method="HEAD", head_only=True)
    ok("HEAD of a stream has no body", status == 200 and c.ask("/health")[0] == 200)
    c.request("/large/2")
    _, parts, _ = chunks(c)
    ok("a large write arrives in order and in pieces", b"".join(p for p, _ in parts) == b"".join(b"%07x\n" % i for i in range(1 << 18)) and max(len(p) for p, _ in parts) <= 65536)
    c.request("/burst/2000")
    _, parts, _ = chunks(c)
    ok("many small pieces do not wait for the end", b"".join(p for p, _ in parts).count(b"\n") == 2000 and parts[-1][1] < 1.4, parts[-1][1])
    c.close()
    c = Client(s.port)
    c.request("/stream/2", version="1.0")
    head, _, body = c.rest()[0].partition(b"\r\n\r\n")
    ok("HTTP/1.0 gets no chunks", len(body) == 2 << 20 and b"chunked" not in head and b"Connection: close" in head, len(body))
    c = Client(s.port)
    c.request("/abort")
    ok("an aborted stream has no last chunk", c.rest()[0].endswith(b"\r\n\r\n4\r\nsome\r\n"))
    c = Client(s.port)
    c.request("/drip/40")
    c.socket.recv(100)
    c.close()
    ok("a lost client ends the handler", s.saw("drip lost its client"))

    for _ in range(8):
        c = Client(s.port)
        c.ask("/stream/1000000", method="HEAD", head_only=True)
        c.close()
    c = Client(s.port, seconds=3)
    ok("HEAD of a long stream does not keep its worker", c.ask("/none")[0] == 204)

    # The headers come at once, but the next request waits for the handler.
    for method, path in (("HEAD", "/stubborn/200"), ("GET", "/stubborn/204"), ("GET", "/stubborn/304")):
        c = Client(s.port)
        start = time.time()
        status = c.ask(path, method=method, head_only=True)[0]
        first = time.time() - start
        s.lines.clear()
        after = c.ask("/none")[0]
        ok(f"{method} {path}: headers first, then its handler, then the next request", first < 0.3 and after == 204 and time.time() - start > 0.38 and s.saw("stubborn was cancelled"), (status, first, after))

    # The handler's end may be noticed before the start of its stream.
    def heads():
        c = Client(s.port, seconds=5)
        for _ in range(3000):
            if c.ask("/stream/0", method="HEAD", head_only=True)[0] != 200:
                return
        answered.append(c)

    answered = []
    join(together(*[heads] * 16))
    ok("many short HEAD streams are all answered", len(answered) == 16, len(answered))

    stalled = []
    for _ in range(8):
        c = Client(s.port)
        c.socket.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)
        c.request("/stream/200" if len(stalled) < 7 else "/large/32")
        stalled.append(c)
    time.sleep(0.5)
    slowest, memory = s.latency(20)[1], s.memory_mb()
    ok("clients that stop reading hold up nobody and no memory", slowest < 0.5 and memory < 100, (slowest, memory))
    c = Client(s.port)
    ok("after the write time their workers are free again", c.ask("/none")[0] == 204 and s.saw("stream lost"))

    until = time.time() + 2

    def drain():
        c = Client(s.port)
        c.request("/stream/100000")
        while time.time() < until:
            c.socket.recv(1 << 20)
        c.close()

    draining = together(*[drain] * 4)
    time.sleep(0.3)
    middle = s.latency(100)[0]
    join(draining)
    ok("fast streams do not delay others", middle < 0.15, middle)

    c = Client(s.port)
    c.request("/drip/5")
    c.file.readline()
    s.begin_stop()
    ok("a stream ends normally while the server stops", chunks(c)[2] == [])
    s.stop("streams")

    s = Server(stop=2500)
    c = Client(s.port)
    c.request("/drip/100")
    c.file.readline()
    s.begin_stop()
    ok("a stream that does not end is cut off", chunks(c)[2] is None)
    s.stop("endless stream")


def log_lines():
    s = Server(body=1000, read=700, connections=6, workers=2, stop=1000)
    plain = b"Content-Length: 0\r\n\r\n"
    late = b"POST /own" + HOST + b"X-Api-Key: less\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\n"
    # The lines of Go Arc for the same requests, without the times.
    cases = [
        ("no route", b"GET /nope?q=1" + HOST + b"X-Api-Key: a\r\n\r\n", "error server: Request error error=Cannot GET /nope status=404 method=GET path=/nope"),
        ("a token in the path", b"GET /x/" + b"k" * 40 + b"?p=1" + HOST + b"X-Api-Key: " + b"k" * 40 + b"\r\n\r\n", "error server: Request error error=Cannot GET /x/[redacted] status=404 method=GET path=/x/[redacted]"),
        ("wrong method", b"POST /open" + HOST + b"X-Api-Key: a\r\n" + plain, "error server: Request error error=Method Not Allowed status=405 method=POST path=/open"),
        ("too large", b"POST /echo" + HOST + b"Content-Length: 5000\r\n\r\n", "error server: Request error error=Request Entity Too Large status=413 method=POST path=/echo"),
        ("bad header", b"GET /x HTTP/1.1\r\nHost x\r\n\r\n", "error server: Request error error=error when reading request headers status=400 method=GET path=/"),
        ("half a request", b"GET /hea", "error server: Request error error=Request Timeout status=408 method=GET path=/"),
        ("no token", b"POST /own" + HOST + plain, "warn server: HTTP request error method=POST path=/own status=401 duration_ms="),
        ("bad token", b"GET /open?x=1" + HOST + b"X-Api-Key: bad\r\n\r\n", "warn server: HTTP request error method=GET path=/open status=401 duration_ms="),
        ("late refusal", late, "warn server: HTTP request error method=POST path=/own status=401 duration_ms="),
    ]
    head = b"GET /hea"
    body = b"POST /echo" + HOST + b"Content-Length: 10\r\n\r\nabc"
    chunk = b"POST /echo" + HOST + b"Transfer-Encoding: chunked\r\n\r\n5\r\nab"
    broken = "error server: Request error error=%s status=400 method=%s path=%s"
    cases += [
        ("broken off in the head", head, broken % ("error when reading request headers", "GET", "/")),
        ("broken off in the body", body, broken % ("unexpected EOF", "POST", "/echo")),
        ("broken off in a chunk", chunk, broken % ("unexpected EOF", "POST", "/echo")),
    ]
    for name, data, line in cases:
        s.lines.clear()
        c = Client(s.port)
        c.send(data)
        if data is late:
            c.file.readline(), c.file.readline()
            c.send(b"write")
        if name.startswith("broken"):
            c.end_sending()
        status = c.answer()[0]
        ok(f"answer: {name}", str(status) in line, status)
        c.close()
        ok(f"log: {name}", s.saw("log " + line) and len([x for x in s.lines if x.startswith("log ")]) == 1, s.lines)
    s.lines.clear()
    s.ask("/open")
    ok("no line for a good answer", not s.lines, s.lines)
    for name, data in (("nothing", b""), ("an empty line", b"\r\n")):
        c = Client(s.port)
        c.send(data)
        c.end_sending()
        ok(f"a connection that ends after {name} is only closed", c.closed() and not s.lines, s.lines)
    c = Client(s.port)
    ok("a silent connection is only counted", c.answer()[0] == 408 and s.saw("without sending a request") and s.saw("timed_out=1") and not s.saw("Request error", 0.1), s.lines)
    c.close()
    time.sleep(0.2)
    held = [Client(s.port) for _ in range(6)]
    [c.ask("/health") for c in held]
    ok("and so is one above the limit", turned_away(s.port))
    held[0].request("/wait/60000")
    time.sleep(0.2)
    s.stop("log lines", 1)
    ok("the end with a running handler is in the log", s.saw("log error server: Shutdown time is over"), s.lines)

    s = Server(connections=2)
    held = [Client(s.port) for _ in range(2)]
    [c.ask("/health") for c in held]
    for _ in range(3):
        turned_away(s.port)
    s.stop("counts at the end")
    ok("connections above the limit are counted", sum(int(x.rsplit("=", 1)[1]) for x in s.lines if "refused=" in x) == 3, s.lines)

    # Nobody reads the log: its pipe is full after some hundred lines.
    s = Server(silent_log=True)
    for _ in range(3000):
        Client(s.port).send(b"GET /x HTTP/1.1\r\nHost x\r\n\r\n")
    ok("a log that nobody reads does not stop the connections", s.ask("/health")[0] == 200)
    start = time.time()
    s.stop("a log that nobody reads")
    ok("and does not hold up the end", time.time() - start < 3, time.time() - start)
    # A reader that takes each line slowly, with thousands of them waiting: half of them come from
    # the workers, half from the connections.
    s = Server(silent_log=True, workers=2)
    for _ in range(1500):
        s.ask("/own", method="POST", body=b"")
        Client(s.port).send(b"GET /x HTTP/1.1\r\nHost x\r\n\r\n")

    def slowly():
        while os.read(s.process.stdout.fileno(), 512):
            time.sleep(0.4)

    threading.Thread(target=slowly, daemon=True).start()
    start = time.time()
    s.stop("a log that is read slowly")
    ok("nor does a slow reader", time.time() - start < 3, time.time() - start)
    # Standard error shares the full pipe, and a handler never ends.
    reads, writes = os.pipe()
    args = ["127.0.0.1", 2, 3000, 3000, 3000, 1500, 1000, 100, 0, 0, 0, 0, *([CERTIFICATES] if TLS else [])]
    p = subprocess.Popen([BINARY, *map(str, args)], stdout=writes, stderr=writes)
    port = int(os.read(reads, 100).split()[1])
    c = Client(port)
    c.request("/wait/60000")
    for _ in range(3000):
        Client(port).send(b"GET /x HTTP/1.1\r\nHost x\r\n\r\n")
    start = time.time()
    p.send_signal(signal.SIGTERM)
    try:
        code = p.wait(20)
    except subprocess.TimeoutExpired:
        p.kill()
        code = "it hung"
    ok("the forced end works with a log that nobody reads", code == 1 and time.time() - start < 7, (code, time.time() - start))
    os.close(reads)
    os.close(writes)


def fairness():
    s = Server()
    until = time.time() + 2.5

    broken = []

    def flood(request):
        # One thread, because two may not use one TLS connection at the same time.
        c = Client(s.port)
        c.socket.setblocking(False)
        wait = (BlockingIOError, ssl.SSLWantReadError, ssl.SSLWantWriteError)
        data, at = request * 4000, 0
        try:
            while time.time() < until:
                idle = True
                try:
                    at = (at + c.socket.send(data[at:at + 16384])) % len(data)
                    idle = False
                except wait:
                    pass
                try:
                    if not c.socket.recv(1 << 20):
                        raise EOFError
                    idle = False
                except wait:
                    pass
                if idle:
                    select.select([c.socket], [], [], 0.01)
        except (OSError, EOFError) as e:
            broken.append(repr(e))
        c.close()

    flooding = together(*[lambda: flood(HEALTH)] * 2, *[lambda: flood(HEALTH.replace(b"/health", b"/none"))] * 2)
    time.sleep(0.3)
    middle = s.latency(100)[0]
    memory = s.memory_mb()
    join(flooding)
    ok("clients that pipeline without pause do not delay others", middle < 0.15, middle)
    ok("their requests do not pile up in memory", memory < 150, memory)
    ok("and their connections hold", not broken, broken)

    lost = []
    for request in (HEALTH, HEALTH.replace(b"/health", b"/none")):
        for count in (10, 24, 60, 400, 2000):
            c = Client(s.port)
            answers = c.swap(request * count).count(b"HTTP/1.1 20")
            # Go Arc cancels the request that runs when the client closes its side; it is still answered.
            if answers != count:
                lost.append((request[:11], count, answers))
    ok("requests sent before the client closed its side are all answered", not lost, lost)
    lost = 0
    for _ in range(40):
        c = Client(s.port)
        c.send(b"GET /big/3" + HOST + b"\r\nPOST /echo" + HOST + b"Content-Length: 5\r\n\r\nwrite")
        c.end_sending()
        data, _ = c.rest()
        lost += not data.endswith(b"\r\n\r\nwrite")
    ok("the same behind a large answer", lost == 0, lost)
    c = Client(s.port)
    try:
        c.send(b"GET /health" + HOST + b"Connection: close\r\n\r\n" + HEALTH * 10)
        for _ in range(10):
            time.sleep(0.02)
            c.send(HEALTH * 10)
        data, end = c.rest()
    except OSError as e:
        data, end = b"", type(e).__name__
    ok("requests after Connection: close do not reset the answer", data.count(b" 200 OK") == 1 and end == "closed", (data[:20], end))
    s.stop("fairness")

    s = Server(idle=60000)
    before = s.memory_mb()
    held = [Client(s.port) for _ in range(300)]
    for c in held:
        c.ask("/echo", method="POST", body=b"a" * 300000)
        c.ask("/big/1")
    used = s.memory_mb() - before
    ok("a quiet connection keeps no buffers", used < 45, used)
    s.stop("quiet connections")


def shutdown():
    s = Server(stop=6000)
    idle, fresh, running, endless = (Client(s.port) for _ in range(4))
    idle.ask("/health")
    running.request("/wait/1000")
    endless.request("/cancel")
    time.sleep(0.3)
    s.begin_stop()
    time.sleep(0.3)
    try:
        Client(s.port)
        ok("no new connections while stopping", False)
    except OSError:
        ok("no new connections while stopping", True)
    ok("an idle connection is closed at once", idle.closed())
    ok("a new request on an open connection sees that the server stops", fresh.ask("/health")[0] == 503)
    ok("and that has a line too", s.saw("log error server: HTTP request error method=GET path=/health status=503"), s.lines)
    status, headers, body = running.answer()
    ok("a running request ends normally", (status, body, headers.get("Connection")) == (200, b"waited", "close"))
    ok("then the others are cancelled", endless.answer()[0] == 499 and s.saw("cancelled: stopping"))
    s.stop("shutdown")

    # The cancel comes after 2.4 s and the cut-off after 3.2 s.
    s = Server(stop=4000, read=9000)
    holding, late = Client(s.port), Client(s.port)
    holding.request("/wait/3600")
    late.send(HEALTH.replace(b"/health", b"/cancel")[:-2])
    time.sleep(0.2)
    s.begin_stop()
    time.sleep(2.7)
    late.send(b"\r\n")
    ok("a request that comes after the cancel gets 503", late.answer()[0] == 503)
    ok("and a line in the log", s.saw("log error server: HTTP request error method=GET path=/cancel status=503"), s.lines)
    s.stop("late request")

    # One client stays, one leaves, and one leaves before its request gets a worker.
    s = Server(stop=2000, workers=2)
    stays, leaves, queued = (Client(s.port) for _ in range(3))
    stays.request("/alone")
    leaves.request("/alone")
    time.sleep(0.2)
    queued.request("/alone")
    time.sleep(0.2)
    leaves.close()
    queued.close()
    time.sleep(0.2)
    s.begin_stop()
    ok("a handler without a client ends when the server stops", stays.answer()[0] == 200 and s.saw("alone ended, its client had left"))
    s.stop("handlers without clients")
    began = sum("alone began" in x for x in s.lines)
    ok("a request that waits for a worker then does not start any more", began == 2, began)

    s = Server(stop=2000)
    Client(s.port).request("/wait/60000")
    time.sleep(0.2)
    s.stop("a handler that never ends", 1)

    s = Server()
    c = Client(s.port)
    c.request("/cancel")
    time.sleep(0.2)
    c.close()
    ok("a closed connection cancels its request", s.saw("cancelled: client gone"))
    s.stop("SIGINT", sig=signal.SIGINT)


def limits():
    s = Server(connections=3)
    clients = [Client(s.port) for _ in range(3)]
    time.sleep(0.1)
    ok("one connection too many is refused", turned_away(s.port))
    clients[0].close()
    time.sleep(0.2)
    ok("then there is room again", s.ask("/health")[0] == 200)
    s.stop("limits")

    # The child gets the low limit, not this process.
    before = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (60, before[1]))
    try:
        s = Server()
    finally:
        resource.setrlimit(resource.RLIMIT_NOFILE, before)
    clients = [Client(s.port, shake=False) for _ in range(70)]
    time.sleep(0.5)
    used = s.cpu_seconds()
    time.sleep(2)
    used = s.cpu_seconds() - used
    ok("without free descriptors the loop stays quiet", used < 0.5, used)
    for c in clients:
        c.close()
    time.sleep(0.5)
    ok("and recovers", s.ask("/health")[0] == 200)
    s.stop("descriptors")


class Records:
    """A TLS client that decides itself which bytes go to the server, and when."""

    def __init__(self, port, by=0):
        self.socket = socket.create_connection(("127.0.0.1", port), 5)
        self.socket.settimeout(10)
        self.raw, self.out = ssl.MemoryBIO(), ssl.MemoryBIO()
        self.tls = TLS.wrap_bio(self.raw, self.out)
        while True:
            try:
                self.tls.do_handshake()
                break
            except ssl.SSLWantReadError:
                self.push(by)
                self.pull()
        self.push(by)

    def push(self, by=0):
        """Sends what is encrypted, in pieces of `by` bytes."""
        data = self.out.read()
        for i in range(0, len(data), by or len(data) or 1):
            self.socket.sendall(data[i:i + (by or len(data))])
            if by:
                time.sleep(0.0005)

    def pull(self):
        data = self.socket.recv(1 << 16)
        self.raw.write(data) if data else self.raw.write_eof()

    def write(self, *pieces):
        """Each piece becomes a record of its own; nothing is sent yet."""
        for p in pieces:
            self.tls.write(p)

    def say_goodbye(self):
        try:
            self.tls.unwrap()
        except ssl.SSLError:
            pass

    def rest(self):
        """What the server still sends, and how the connection ends."""
        data = b""
        while True:
            try:
                part = self.tls.read(1 << 16)
                if not part:
                    return data, "closed"
                data += part
            except ssl.SSLWantReadError:
                self.pull()
            except ssl.SSLZeroReturnError:
                return data, "closed"
            except ssl.SSLError as e:
                return data, type(e).__name__


def tls_only():
    if not TLS:
        return
    s = Server(read=1200, idle=1500)
    last = b" HTTP/1.1\r\nHost: x\r\nConnection: close\r\n"

    def raw(data):
        c = Client(s.port, shake=False)
        c.send(data)
        start = time.time()
        return c.rest()[0], time.time() - start

    data, took = raw(HEALTH)
    ok("plain HTTP gets no answer in plain text", b"HTTP" not in data and took < 1, data)
    ok("bytes that are no handshake end the connection", raw(b"\x16\x03\x01\x00\x05hello")[1] < 1)
    data, took = raw(b"\x16\x03\x01\x02\x00\x01")
    ok("half a handshake is closed after the read time, without a 408", data == b"" and 0.8 < took < 3, (data, took))
    ok("so is a silent connection, and it is counted", raw(b"")[0] == b"" and s.saw("without sending a request"))

    c = Client(s.port)
    _, headers, _ = c.ask("/health")
    ok("the answer asks for HTTPS only", headers.get("Strict-Transport-Security") == "max-age=31536000; includeSubDomains")
    start = time.time()
    ok("a quiet connection ends in order after the idle time", c.closed() and time.time() - start > 1)
    c = Client(s.port)
    time.sleep(0.9)
    c.send(b"GET /hea")
    status, headers, _ = c.answer()
    ok("the read time begins again after the handshake", status == 408 and "Strict-Transport-Security" not in headers, status)

    def meets(name=None, **settings):
        context = ssl.create_default_context(cafile=CERTIFICATES + "/cert.pem")
        context.check_hostname = False
        for key, value in settings.items():
            if key == "alpn":
                context.set_alpn_protocols(value)
            else:
                setattr(context, key, value)
        try:
            with socket.create_connection(("127.0.0.1", s.port), 5) as plain, context.wrap_socket(plain, server_hostname=name) as c:
                c.sendall(b"GET /health" + last + b"\r\n")
                return c.version(), c.selected_alpn_protocol(), c.recv(100)[:15]
        except OSError as e:
            return getattr(e, "reason", type(e).__name__)

    good = ("TLSv1.3", None, b"HTTP/1.1 200 OK")
    ok("a client that offers HTTP/2 gets HTTP/1.1", meets(alpn=["h2", "http/1.1"]) == good)
    ok("a client that offers only HTTP/2 too, as in Go Arc", meets(alpn=["h2"]) == good)
    ok("any server name gets the certificate", meets("other.test") == good == meets("localhost"))
    ok("a client with TLS 1.2 is told why", meets(maximum_version=ssl.TLSVersion.TLSv1_2) == "TLSV1_ALERT_PROTOCOL_VERSION", meets(maximum_version=ssl.TLSVersion.TLSv1_2))

    post = b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 6\r\n"
    c = Records(s.port, by=5)
    c.write(b"GET /health" + last + b"\r\n")
    c.push(5)
    ok("five bytes at a time", b" 200 OK" in c.rest()[0])
    c = Records(s.port)
    c.write(post + b"\r\n", b"abc", b"def", post + b"X-Api-Key: good\r\n\r\n", b"gh", b"ijkl", b"GET /health" + last + b"\r\n")
    c.push()
    data, end = c.rest()
    ok("many records in one piece", data.count(b" 200 OK") == 3 and b"abcdef" in data and b"ghijkl" in data and end == "closed", (data, end))
    c = Records(s.port)
    c.write(*[HEALTH] * 300, b"GET /health" + last + b"\r\n")
    c.push()
    data, end = c.rest()
    ok("three hundred requests in records of their own", (data.count(b" 200 OK"), end) == (301, "closed"), (data.count(b" 200 OK"), end))
    c = Records(s.port)
    c.write(post + b"X-Api-Key: good\r\nExpect: 100-continue\r\n\r\n")
    c.push()
    time.sleep(0.2)
    c.write(b"abcdef", b"GET /health" + last + b"\r\n")
    c.push()
    data = c.rest()[0]
    ok("100 Continue", data.startswith(b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK") and b"abcdef" in data, data)
    c = Records(s.port)
    c.write(HEALTH, HEALTH)
    c.say_goodbye()
    c.push()
    data, end = c.rest()
    ok("requests before the client's goodbye are answered", (data.count(b" 200 OK"), end) == (2, "closed"), (data, end))
    c = Records(s.port)
    c.write(b"GET /cancel" + HOST + b"\r\n")
    c.push()
    time.sleep(0.3)
    c.say_goodbye()
    c.push()
    ok("a goodbye during a request cancels it", s.saw("cancelled: client gone"))
    c = Records(s.port)
    c.write(b"GET /wait/300" + HOST + b"\r\n")
    c.push()
    time.sleep(0.1)
    c.write(HEALTH[:9])
    c.push()
    time.sleep(0.1)
    c.write(HEALTH[9:])
    c.push()
    time.sleep(0.4)
    c.write(b"GET /health" + last + b"\r\n")
    c.push()
    ok("a request that arrives while another runs", c.rest()[0].count(b" 200 OK") == 3)
    c = Records(s.port)
    c.write(HEALTH)
    data = bytearray(c.out.read())
    data[-1] ^= 1
    c.socket.sendall(data)
    data, end = c.rest()
    ok("a changed record ends the connection and is not read", (data, end) == (b"", "SSLError"), (data, end))
    c = Records(s.port)
    c.socket.sendall(b"GET / HTTP/1.1\r\n")
    start = time.time()
    data, end = c.rest()
    ok("plain text after the handshake is refused at once", (data, end) == (b"", "SSLError") and time.time() - start < 0.6, (data, end, time.time() - start))
    c = Client(s.port)
    c.request("/abort")
    ok("an answer that breaks off has no orderly end", c.rest()[1] == "SSLEOFError")
    before = s.memory_mb()
    c = Records(s.port)
    c.write(b"GET /abort" + HOST + b"\r\n" + b"x")
    c.write(*[b"x" * 16384] * 2000)
    try:
        c.push()
    except OSError:
        pass
    grown = s.memory_mb() - before
    ok("what follows a broken answer does not pile up", grown < 15, grown)
    c = Client(s.port)
    c.request("/drip/1", version="1.0")
    ok("a whole one over HTTP/1.0 has", c.rest()[1] == "closed")

    p = subprocess.Popen(["openssl", "s_client", "-connect", f"127.0.0.1:{s.port}", "-crlf"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    time.sleep(0.4)
    for text in (b"K\n", b"GET /health HTTP/1.1\nHost: x\n\n", b"k\n", b"GET /health HTTP/1.1\nHost: x\nConnection: close\n\n"):
        p.stdin.write(text)
        p.stdin.flush()
        time.sleep(0.2)
    ok("the client may change the keys", p.communicate(timeout=10)[0].count(b" 200 OK") == 2)

    stop = time.time() + 2

    def shaking():
        while time.time() < stop:
            Client(s.port).close()

    c = Client(s.port)
    busy = together(*[shaking] * 8)
    times = []
    while time.time() < stop:
        start = time.time()
        c.ask("/health")
        times.append(time.time() - start)
        time.sleep(0.01)
    join(busy)
    times.sort()
    ok("clients that connect without pause do not delay others", times[len(times) // 2] < 0.15, times[len(times) // 2])
    s.stop("tls")


def nobody_at(address, port):
    if address == "::1" and not HAS_IPV6:
        return True
    try:
        with socket.socket(socket.AF_INET6 if address == "::1" else socket.AF_INET) as s:
            s.bind((address, port))
        return True
    except OSError:
        return False


def addresses():
    for host, wanted in (("", "46"), ("::", "46"), ("[::1]", "6"), ("127.0.0.1", "4"), ("0.0.0.0", "4"), ("localhost", "4")):
        if not HAS_IPV6:
            wanted = wanted.replace("6", "")
        # A server of another part can have the same port on the other address, and would answer there.
        for left in range(4, -1, -1):
            s = Server(host=host)
            if not left or all(name in wanted or nobody_at(address, s.port) for name, address in (("4", "127.0.0.1"), ("6", "::1"))):
                break
            s.process.terminate()
            s.process.wait(10)
        got = ""
        for name, address in (("4", "127.0.0.1"), ("6", "::1")):
            try:
                Client(s.port, address).close()
                got += name
            except OSError:
                pass
        ok(f"listens on {host or 'every address'}", got == wanted, got)
        for name, address in (("4", "127.0.0.1"), ("6", "::1")):
            if name in got:
                c = Client(s.port, address)
                # A client may write what it wants into these headers.
                peers = [c.ask("/peer", extra=f"X-Forwarded-For: 192.0.2.{i}\r\nX-Real-IP: 192.0.2.9\r\nForwarded: for=192.0.2.9\r\n")[2] for i in range(3)]
                c.ask("/open", extra="X-Api-Key: bad\r\n")
                c.close()
                ok(f"every request on {host or 'every address'} has its client's address {address}", peers == [address.encode()] * 3, peers)
                ok("and so has its line in the log", s.saw(f"ip={address}"), s.lines)
        s.process.terminate()
        s.process.wait(10)


def client_tls():
    """Makes a certificate for this run, and a client that trusts it alone."""
    cert, key = CERTIFICATES + "/cert.pem", CERTIFICATES + "/key.pem"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert, "-days", "2", "-subj", "/CN=localhost",
                    "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1", "-addext", "basicConstraints=critical,CA:FALSE"], check=True, capture_output=True)
    context = ssl.create_default_context(cafile=cert)
    context.check_hostname = False
    return context


def has_ipv6():
    try:
        with socket.socket(socket.AF_INET6) as s:
            s.bind(("::1", 0))
        return True
    except OSError:
        return False


def tls_bodies():
    """Bodies in small records, whole and cut off. A handler may never get a part of one as if it were all."""
    if not TLS:
        return
    head = b"POST /echo HTTP/1.1\r\nHost: x\r\nX-Api-Key: good\r\nContent-Length: 20000\r\nConnection: close\r\n\r\n"
    body = b"0123456789" * 2000

    def send(s, count, end=""):
        """The status, whether the body came back whole, and all there is to say about it."""
        c = Records(s.port)
        start = time.time()
        c.write(head, *[body[i:i + 1] for i in range(count)])
        if end == "goodbye":
            c.say_goodbye()
        made = time.time() - start
        c.push()
        if end == "closed side":
            c.socket.shutdown(socket.SHUT_WR)
        data, how = c.rest()
        about = f"{len(data)} bytes, {data[:40]!r}, end: {how}, records made in {made:.2f} s, answered after {time.time() - start:.2f} s, log: {s.lines[-3:]}"
        return data[9:12], data.endswith(b"\r\n\r\n" + body), about

    # Making the records takes this client seconds when the other parts keep it busy, so the time to read is long.
    s = Server(read=60000, idle=60000)
    status, whole, about = send(s, 20000)
    ok("a body with one byte in each record", status == b"200" and whole, about)
    for end in ["goodbye", "closed side"]:
        for count in [0, 10000, 19999]:
            status, _, about = send(s, count, end)
            ok(f"{count} of 20000 bytes and then a {end}: 400", status == b"400", about)
    s.stop("bodies over TLS")
    s = Server(read=700)
    c = Records(s.port)
    c.write(head, body[1:])
    c.push()
    data, how = c.rest()
    ok("a body that is one byte short when the time is over: 408", data[9:12] == b"408", (data[:60], how, s.lines[-3:]))
    s.stop("a late body over TLS")


PARTS = [requests, refusals, unknown_callers, public_routes, counts, browsers, threads, times, workers, later, room, streams, log_lines, fairness, shutdown, limits, tls_only, tls_bodies]
BINARY = os.path.abspath(sys.argv[1])
CHOSEN = [a for a in sys.argv[2:] if a != "--tls"]
CERTIFICATES = tempfile.mkdtemp() if "--tls" in sys.argv else ""
TLS = client_tls() if CERTIFICATES else None
HAS_IPV6 = has_ipv6()


def guarded(part):
    try:
        part()
    except Exception as e:
        where = e.__traceback__.tb_next
        ok(part.__name__, False, f"line {where.tb_lineno}: {e!r}")


if __name__ == "__main__":
    chosen = [p for p in PARTS + [addresses] if not CHOSEN or p.__name__ in CHOSEN]
    # `limits` lowers a limit of this process for a moment, so it starts alone.
    if limits in chosen:
        guarded(limits)
        chosen.remove(limits)
    join(together(*[lambda p=p: guarded(p) for p in chosen]))
    print(f"{failures} failed")
    sys.exit(failures != 0)
