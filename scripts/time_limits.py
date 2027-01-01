"""Does the HTTP library of Blood end a request in time, with no second task? One line for each case; it fails when one is late."""
import os, re, socket, subprocess, sys, threading, time
BIN = os.path.abspath(sys.argv[1]); bad = []
def serve(act, backlog=128):
    s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    if act == 'no read': s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    s.bind(('127.0.0.1', 0)); s.listen(backlog); held = []
    def drip(c, first):
        try:
            c.settimeout(60); got = b''
            while b'\r\n\r\n' not in got: got += c.recv(65536)
            left = int(re.search(rb'content-length: (\d+)', got.lower()).group(1)) - len(got.split(b'\r\n\r\n', 1)[1])
            while left > 0: left -= len(c.recv(1 << 20))
            c.sendall(first)
            for _ in range(200): time.sleep(.2); c.sendall(b'x')
        except OSError: pass
    def run():
        while True:
            c, _ = s.accept(); held.append(c)
            if act == 'no answer': threading.Thread(target=drip_none, args=(c,), daemon=True).start()
            if act == 'head drips': threading.Thread(target=drip, args=(c, b'HTTP/1.1 200 OK\r\nx-a: '), daemon=True).start()
            if act == 'body drips': threading.Thread(target=drip, args=(c, b'HTTP/1.1 200 OK\r\ncontent-length: 5000\r\n\r\n'), daemon=True).start()
    def drip_none(c):
        try:
            while c.recv(1 << 20): pass
        except OSError: pass
    if act != 'no accept': threading.Thread(target=run, daemon=True).start()
    else:
        # The queue of connections is full, so the next one gets no answer.
        for _ in range(8):
            x = socket.socket(); x.setblocking(False); x.connect_ex(s.getsockname()); held.append(x)
        held.append(s)
    return s.getsockname()[1]
L = dict(CONNECT=1500, HEADERS=3000, TOTAL=8000, IDLE=1000)
def case(name, url, expect, size=0, slack=700, **more):
    for kept in '0', '1':
        for n in (1, 40) if name != 'no accept' else (1,):
            e = {**os.environ, **{k: str(v) for k, v in {**L, **more}.items()}, 'URL': url, 'SIZE': str(size), 'KEPT': kept, 'COUNT': str(n)}
            p = subprocess.Popen([BIN], env=e, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True); most = 0; start = time.time(); late = False
            while p.poll() is None:
                try: most = max(most, int(re.search(r'Threads:\s+(\d+)', open('/proc/%d/status' % p.pid).read()).group(1)))
                except (OSError, AttributeError): pass
                if time.time() - start > 90: p.kill(); late = True
                time.sleep(.02)
            lines = p.stdout.read().splitlines(); ms = sorted(int(x.split()[0]) for x in lines if x[:1].isdigit())
            ok = not late and len(ms) == n and (expect is None or (ms[0] >= expect - 100 and ms[-1] <= expect + slack + (1500 if n > 1 else 0)))
            if not ok: bad.append((name, kept, n))
            print('%-4s %-34s %-9s %2d at once: wanted %s ms, took %s to %s ms, %d threads; %s' % ('ok' if ok else 'BAD', name, 'kept' if kept == '1' else 'own', n, expect, ms and ms[0], ms and ms[-1], most, (lines or ['nothing'])[0][:150]), flush=True)
http = lambda act: 'http://127.0.0.1:%d/x' % serve(act, 1 if act == 'no accept' else 128)
if sys.argv[2:] != ['names']:
    case('no accept', http('no accept'), 1500)
    case('no accept, total 700', http('no accept'), 700, TOTAL=700)
    case('TLS: silent', http('silent').replace('http:', 'https:'), 1500)
    case('TLS: silent, total 700', http('silent').replace('http:', 'https:'), 700, TOTAL=700)
    case('body not read', http('no read'), 3000, 30_000_000, 1500)
    case('body not read, total 1200', http('no read'), 1200, 30_000_000, 1500, TOTAL=1200)
    case('no answer', http('no answer'), 3000, 4_400_000, 1500)
    case('no answer, total 1200', http('no answer'), 1200, 4_400_000, 1500, TOTAL=1200)
    case('head drips', http('head drips'), 3000, 1000)
    case('head drips, total 1200', http('head drips'), 1200, 1000, TOTAL=1200)
    case('body drips, total 2500', http('body drips'), 2500, 1000, TOTAL=2500)
else:
    # Only measured: the library has no limit for it.
    case('name without an answer', 'http://store.example.test/x', None)
    case('the same in with_timeout(1 s)', 'http://store.example.test/x', None, AROUND=1000)
    bad.clear()
print('late or wrong:', bad or 'none'); sys.exit(bool(bad))
