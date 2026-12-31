#!/usr/bin/env python3
"""Uploads to Azure Blob storage through a line that loses answers and delivers requests late or twice.

    AZURE_STORAGE_ACCOUNT=… AZURE_STORAGE_KEY=… AZURE_STORAGE_ENDPOINT=http://127.0.0.1:10000/devstoreaccount1 \\
        python3 -B scripts/azure_uploads.py target/azure_steps [ROUNDS] [SEED]

Only for an emulator: what is delivered late must still have a valid signature. The program keeps a record of what every
key must hold, and looks after each step, also when everything late has arrived.
"""
import http.client, http.server, os, random, re, subprocess, sys, threading, time, urllib.parse
import azure_probe as az
from azure_steps import must

ROUNDS, SEED = (sys.argv[2] if len(sys.argv) > 2 else "150"), (sys.argv[3] if len(sys.argv) > 3 else "1")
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
    t = threading.Timer(chance.random() ** 2 * 3, send)
    late.append(t)
    t.start()


class Line(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def any(self):
        body = self.rfile.read(int(self.headers.get("content-length") or 0))
        request = (self.command, self.path, dict(self.headers.items()), body)
        what = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(self.path).query)).get("comp", "")
        kind = "commit" if self.command == "PUT" and what == "blocklist" else "block" if self.command == "PUT" and what == "block" else "delete of a version" if self.command == "DELETE" and self.headers.get("if-match") else ""
        dice = chance.random() if kind else 1
        self.close_connection = True
        if dice < .15:
            later(f"late {kind}", *request)
            return
        status, headers, data = forward(*request)
        if dice < .3:
            counts[f"lost answer to a {kind}"] = counts.get(f"lost answer to a {kind}", 0) + 1
            return
        # A block that comes twice after it was acknowledged is what nothing here can stop.
        if dice < .4 and kind != "block": later(f"second {kind}", *request)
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


def main():
    if az.AT.scheme != "http": sys.exit("only for an emulator")
    line = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Line)
    threading.Thread(target=line.serve_forever, daemon=True).start()
    must(az.call("PUT", "", {"restype": "container"}), 201)
    try:
        env = {k: v for k, v in os.environ.items() if k.startswith("AZURE_STORAGE_")}
        env["AZURE_STORAGE_ENDPOINT"] = f"http://127.0.0.1:{line.server_port}{az.AT.path}"
        r = subprocess.run([os.path.abspath(sys.argv[1])], env={**env, "CONTAINER": az.BOX, "ROUNDS": ROUNDS, "SEED": SEED}, capture_output=True, text=True, timeout=400)
        for t in late: t.join()
        listed = az.call("GET", "", {"restype": "container", "comp": "list", "include": "metadata"})[2]
    finally:
        print(f"container deleted: {az.code(az.call('DELETE', '', {'restype': 'container'}))}")
    print(r.stdout + r.stderr, end="")
    for k in sorted(counts): print(f"{k}: {counts[k]}")
    voids = len(re.findall(b"(?i)<arcvoid>", listed))
    print(f"voids left: {voids}")
    lines = r.stdout.splitlines()
    return r.returncode != 0 or not lines or lines[-1] != "wrong: 0"


if __name__ == "__main__":
    sys.exit(main())
