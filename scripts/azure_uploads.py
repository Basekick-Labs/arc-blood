#!/usr/bin/env python3
"""Uploads to Azure Blob storage through a line that loses answers and delivers requests late or twice.

    AZURE_STORAGE_ACCOUNT=… AZURE_STORAGE_KEY=… AZURE_STORAGE_ENDPOINT=http://127.0.0.1:10000/devstoreaccount1 \\
        python3 -B scripts/azure_uploads.py target/azure_steps [ROUNDS] [SEED]

Only for an emulator: what is delivered late must still have a valid signature. The program keeps a record of what every
key must hold, and looks after each step, also when everything late has arrived.
"""
import http.client, http.server, os, random, re, subprocess, sys, threading, time, urllib.parse
import azure_probe as az

ROUNDS, SEED = (sys.argv[2] if len(sys.argv) > 2 else "150"), (sys.argv[3] if len(sys.argv) > 3 else "1")
# How often a request arrives late with no answer, arrives but its answer is lost, and arrives twice. Three tries of one
# commit must often fail, because only then nobody knows what happened.
FAULTS = {"commit": (.5, .2, .1), "block": (.15, .15, 0), "delete of a version": (.15, .15, .1), "": (0, 0, 0)}
chance, late, counts = random.Random(int(SEED)), [], {}


def forward(method, path, headers, body):
    c = http.client.HTTPConnection(az.AT.netloc, timeout=30)
    try:
        c.request(method, path, body, headers)
        r = c.getresponse()
        return r.status, r.getheaders(), r.read()
    finally:
        c.close()


def later(what, *request):
    counts[what] = counts.get(what, 0) + 1

    def send():
        s = forward(*request)[0]
        if s < 300: counts[what + " and had an effect"] = counts.get(what + " and had an effect", 0) + 1
    t = threading.Timer(chance.random() * 2.5, send)
    late.append(t)
    t.start()


class Line(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def any(self):
        body = self.rfile.read(int(self.headers.get("content-length") or 0))
        request = (self.command, self.path, dict(self.headers.items()), body)
        what = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(self.path).query)).get("comp", "")
        kind = "commit" if self.command == "PUT" and what == "blocklist" else "block" if self.command == "PUT" and what == "block" else "delete of a version" if self.command == "DELETE" and self.headers.get("if-match") else ""
        (a, b, c), dice = FAULTS[kind], chance.random()
        if os.environ.get("TRACE"): print(f"{time.time() % 1000:.3f} {self.command} {urllib.parse.urlsplit(self.path).path[-12:]} {kind or what} {dice:.2f}", flush=True)
        self.close_connection = True
        if dice < a:
            later(f"late {kind}", *request)
            return
        status, headers, data = forward(*request)
        if dice < a + b:
            counts[f"lost answer to a {kind}"] = counts.get(f"lost answer to a {kind}", 0) + 1
            return
        # A block that comes twice after it was acknowledged is what nothing here can stop.
        if dice < a + b + c: later(f"second {kind}", *request)
        self.send_response(status)
        for k, v in headers:
            if k.lower() not in ("transfer-encoding", "connection", "content-length", "date", "server"): self.send_header(k, v)
        # The answer to HEAD tells the size of the object.
        self.send_header("content-length", next((v for k, v in headers if k.lower() == "content-length"), "0") if self.command == "HEAD" else str(len(data)))
        self.send_header("connection", "close")
        self.end_headers()
        if self.command != "HEAD": self.wfile.write(data)

    do_GET = do_PUT = do_HEAD = do_DELETE = any

    def log_message(self, *a): pass


def uploads():
    line = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Line)
    threading.Thread(target=line.serve_forever, daemon=True).start()
    env = {k: v for k, v in os.environ.items() if k.startswith("AZURE_STORAGE_")}
    env["AZURE_STORAGE_ENDPOINT"] = f"http://127.0.0.1:{line.server_port}{az.AT.path}"
    p = subprocess.Popen([os.path.abspath(sys.argv[1])], env={**env, "CONTAINER": az.BOX, "ROUNDS": ROUNDS, "SEED": SEED}, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    stop = threading.Timer(400, p.kill)
    stop.start()
    lines = []
    for text in p.stdout:
        print(text, end="", flush=True)
        lines.append(text.strip())
    stop.cancel()
    for t in late: t.join()
    listed = az.call("GET", "", {"restype": "container", "comp": "list", "include": "metadata"})[2]
    for k in sorted(counts): print(f"{k}: {counts[k]}")
    print(f"voids left: {len(re.findall(b'(?i)<arcvoid>', listed))}")
    missed = [k for k in ("late commit", "late block", "lost answer to a commit", "lost answer to a block") if not counts.get(k)]
    if missed: print(f"the line never did this: {missed}")
    return p.wait() != 0 or not lines or lines[-1] != "wrong: 0" or bool(missed)


if __name__ == "__main__":
    if az.AT.scheme != "http": sys.exit("only for an emulator")
    sys.exit(az.own_container(uploads))
