#!/usr/bin/env python3
"""Heavy writes beside a Parquet import, with memory given back every 10 s or every 1 s. A measurement, not to be merged.

    DUCKDB=target/duckdb-cli python3 scripts/relief_writes.py OUT.json"""
import http.client, json, os, random, re, shutil, socket, struct, subprocess, sys, tempfile, threading, time
OUT, DUCKDB = sys.argv[1], os.path.realpath(os.environ['DUCKDB']); SECONDS, WRITERS, ROWS = 60, 6, 5000
root = tempfile.mkdtemp(prefix='relief-'); results = []
subprocess.run([DUCKDB, '-c', "COPY (SELECT 1700000000000000 + i * 100 AS time, " + ', '.join(f'random() AS c{k}' for k in range(20)) + f" FROM range(2000000) r(i)) TO '{root}/n.parquet' (FORMAT parquet)"], check=True)
IMPORT = b'--E\r\nContent-Disposition: form-data; name="file"; filename="x"\r\n\r\n' + open(root + '/n.parquet', 'rb').read() + b'\r\n--E--\r\n'

def text(s): b = s.encode(); assert len(b) < 32; return bytes([0xa0 | len(b)]) + b
def array(items): return b'\xdd' + struct.pack('>I', len(items)) + b''.join(items)
now = int(time.time()); rnd = random.Random(1); hosts = ['host-%03d' % rnd.randrange(200) for _ in range(ROWS)]; values = [rnd.random() for _ in range(ROWS)]; numbers = [rnd.randrange(1 << 40) for _ in range(ROWS)]
mp = b'\x82' + text('m') + text('flood') + text('columns') + b'\x84' + text('time') + array([b'\xcf' + struct.pack('>Q', now * 1000 + i) for i in range(ROWS)]) + text('host') + array([text(h) for h in hosts]) \
    + text('v') + array([b'\xcb' + struct.pack('>d', v) for v in values]) + text('n') + array([b'\xcf' + struct.pack('>Q', n) for n in numbers])
lp = '\n'.join('flood,host=%s v=%r,n=%di %d' % (h, v, n, now * 1_000_000_000 + i) for i, (h, v, n) in enumerate(zip(hosts, values, numbers))).encode()
open(root + '/mp', 'wb').write(mp); open(root + '/lp', 'wb').write(lp)

# In a process of its own, so that the clients don't wait for each other.
WRITER = '''
import http.client, json, sys, time
port, end, path, body = int(sys.argv[1]), float(sys.argv[2]), sys.argv[3], open(sys.argv[4], "rb").read(); c = http.client.HTTPConnection("127.0.0.1", port, timeout=60); took = []; bad = {}
while time.time() < end:
    a = time.perf_counter()
    try: c.request("POST", path, body, {"x-arc-database": "w", "content-type": "application/octet-stream"}); r = c.getresponse(); r.read(); s = r.status
    except Exception as e: c.close(); s = type(e).__name__
    if s == 204 or s == 200: took.append((time.perf_counter() - a) * 1000)
    else: bad[str(s)] = bad.get(str(s), 0) + 1; time.sleep(0.02)
print(json.dumps([took, bad]))
'''
def ask(port, method, path, body=None, headers={}):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=300)
    try: c.request(method, path, body, headers); a = c.getresponse(); return a.status, a.read()
    except (OSError, http.client.HTTPException) as e: return 0, repr(e).encode()
    finally: c.close()
def rss(pid): return next(int(l.split()[1]) >> 10 for l in open(f'/proc/{pid}/status') if l.startswith('VmRSS'))

def measure(binary, kind, imports):
    with socket.socket() as s: s.bind(('127.0.0.1', 0)); port = s.getsockname()[1]
    d = tempfile.mkdtemp(dir=root); env = {k: v for k, v in os.environ.items() if not k.startswith('ARC_')}
    env.update(HOME=d, ARC_TELEMETRY_ENABLED='false', ARC_SERVER_HOST='127.0.0.1', ARC_SERVER_PORT=str(port), ARC_AUTH_ENABLED='false', ARC_LOG_LEVEL='debug')
    log = open(d + '/log', 'wb'); server = subprocess.Popen([os.path.realpath('target/' + binary)], cwd=d, env=env, stdout=log, stderr=subprocess.STDOUT); writers = []
    try:
        end = time.time() + 60
        while ask(port, 'GET', '/ready')[0] != 200: assert server.poll() is None and time.time() < end, open(d + '/log').read()[-2000:]; time.sleep(0.1)
        until = time.time() + SECONDS; done = []; peak = [0]; path = '/api/v1/write/msgpack' if kind == 'mp' else '/api/v1/write/line-protocol'
        def load():
            while time.time() < until: done.append(ask(port, 'POST', '/api/v1/import/parquet?measurement=numbers', IMPORT, {'content-type': 'multipart/form-data; boundary=E', 'x-arc-database': 'd'})[0])
        def watch():
            while time.time() < until: peak[0] = max(peak[0], rss(server.pid)); time.sleep(0.05)
        writers = [subprocess.Popen([sys.executable, '-c', WRITER, str(port), str(until), path, f'{root}/{kind}'], stdout=subprocess.PIPE, text=True) for _ in range(WRITERS)]
        threads = [threading.Thread(target=watch)] + [threading.Thread(target=load)] * bool(imports); [t.start() for t in threads]
        said = [json.loads(w.communicate(timeout=SECONDS + 120)[0]) for w in writers]; [t.join() for t in threads]
        took = sorted(x for t, _ in said for x in t); bad = {}
        for _, b in said:
            for k, n in b.items(): bad[k] = bad.get(k, 0) + n
        at_end = rss(server.pid); time.sleep(20); alive = server.poll() is None; later = rss(server.pid) if alive else None
    finally:
        for w in writers:
            if w.poll() is None: w.kill()
        server.terminate()
        try: server.wait(60)
        except subprocess.TimeoutExpired: server.kill(); server.wait()
    trims = sorted(int(x) / 1000 for l in open(d + '/log', errors='replace') if 'given back after imports' in l for x in re.findall(r'duration_us"?[:=] ?"?(\d+)', l))
    at = lambda v, q: round(v[min(len(v) - 1, int(len(v) * q))], 1) if v else None
    r = dict(binary=binary, kind=kind, imports=imports, rows_per_s=round(len(took) * ROWS / SECONDS), p50=at(took, .5), p99=at(took, .99), p999=at(took, .999), longest=at(took, 1), over_200_ms=sum(x > 200 for x in took), refused=bad,
             imports_done={str(s): done.count(s) for s in set(done)}, peak_mb=peak[0], at_end_mb=at_end, after_20_s_mb=later, trims=len(trims), trim_p50_ms=at(trims, .5), trim_longest_ms=at(trims, 1), alive=alive)
    results.append(r); json.dump(results, open(OUT, 'w'), indent=1); print('RELIEF', json.dumps(r), flush=True); shutil.rmtree(d, ignore_errors=True)
try:
    for kind in ('mp', 'lp'):
        # In changing order, with writes alone at the start and the end.
        for binary, imports in (('arc-10s', False), ('arc-10s', True), ('arc-1s', True), ('arc-1s', True), ('arc-10s', True), ('arc-10s', True), ('arc-1s', True), ('arc-10s', False)):
            try: measure(binary, kind, imports)
            except Exception as e: print('FAILED', binary, kind, imports, repr(e)[:500], flush=True)
finally: shutil.rmtree(root, ignore_errors=True)
assert len(results) == 16 and all(r['alive'] for r in results)
