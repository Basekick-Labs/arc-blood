#!/usr/bin/env python3
"""How much memory imports at the same time take beside queries, on Linux with glibc.

    DUCKDB=target/duckdb-cli python3 import_slots.py target/arc OUT.json [GB,GB...] [SLOTS,SLOTS...]

For each memory size and each number of imports at once the server runs in a control group of that size. Clients send Parquet and CSV
files for a while, more than may write at once, and others ask queries that fill what DuckDB may take. Measured every 50 ms: memory of the
control group without the page cache, the server, and its readers. It needs sudo, systemd-run and control groups of version 2."""
import http.client, json, os, shutil, socket, statistics, subprocess, sys, tempfile, threading, time
BIN, OUT, DUCKDB = os.path.realpath(sys.argv[1]), sys.argv[2], os.path.realpath(os.environ['DUCKDB'])
SIZES = [int(x) for x in (sys.argv[3] if len(sys.argv) > 3 else '4,8,14').split(',')]
SLOTS = [int(x) for x in (sys.argv[4] if len(sys.argv) > 4 else '1,2,4').split(',')]
QUERIES = [x == '1' for x in (sys.argv[5] if len(sys.argv) > 5 else '1').split(',')]
SECONDS = 60
root = tempfile.mkdtemp(prefix='import-slots-'); results = []
FILES = {
    # As in docs/spec/arc_import.md: 300,000 rows with 300 columns of text.
    'wide.parquet': "SELECT 1700000000000000 + i * 1000 AS time, " + ', '.join(f"'v' || ((i * {k + 7}) % 1000) AS c{k}" for k in range(300)) + " FROM range(300000) r(i)",
    'numbers.parquet': "SELECT 1700000000000000 + i * 100 AS time, " + ', '.join(f'random() AS c{k}' for k in range(20)) + " FROM range(2000000) r(i)",
    'text.csv': "SELECT 1700000000 + i // 1000 AS time, md5(i::VARCHAR) AS a, md5((i * 7)::VARCHAR) AS b, random() AS v FROM range(3000000) r(i)",
}
for name, sql in FILES.items():
    how = 'FORMAT parquet' if name.endswith('parquet') else 'FORMAT csv, HEADER'
    subprocess.run([DUCKDB, '-c', f"COPY ({sql}) TO '{root}/{name}' ({how})"], check=True)
BODIES = {n: b'--E\r\nContent-Disposition: form-data; name="file"; filename="x"\r\n\r\n' + open(f'{root}/{n}', 'rb').read() + b'\r\n--E--\r\n' for n in FILES}

def ask(port, method, path, body=None, headers={}, wait=300):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=wait)
    try: c.request(method, path, body, headers); a = c.getresponse(); return a.status, a.read()
    except (OSError, http.client.HTTPException) as e: return 0, repr(e).encode()
    finally: c.close()

def rss(pid):
    try: return next(int(l.split()[1]) * 1024 for l in open(f'/proc/{pid}/status') if l.startswith('VmRSS'))
    except (OSError, StopIteration): return 0

# In a process of its own: a small write and a small query every 20 ms, and how long each takes. Milliseconds.
SMALL = '''
import http.client, json, sys, time
port, seconds = int(sys.argv[1]), float(sys.argv[2]); time.sleep(3); end = time.time() + seconds; took = {"write": [], "query": []}; bad = {}
cs = {k: http.client.HTTPConnection("127.0.0.1", port, timeout=60) for k in took}
while time.time() < end:
    for k, path, body, h in (("write", "/api/v1/write/line-protocol", "small,h=a v=1i", {"x-arc-database": "small"}), ("query", "/api/v1/query", json.dumps({"sql": "SELECT 1"}), {"content-type": "application/json"})):
        a = time.perf_counter()
        try: cs[k].request("POST", path, body, h); r = cs[k].getresponse(); r.read(); s = r.status
        except Exception as e: cs[k].close(); s = type(e).__name__
        took[k].append((time.perf_counter() - a) * 1000)
        if s not in (200, 204): bad[f"{k} {s}"] = bad.get(f"{k} {s}", 0) + 1
    time.sleep(0.02)
out = {}
for k, v in took.items(): v.sort(); out[k] = {"n": len(v), "p50": round(v[len(v) // 2], 2), "p99": round(v[len(v) * 99 // 100], 1), "p999": round(v[len(v) * 999 // 1000], 1), "max": round(v[-1], 1), "over_50": sum(x > 50 for x in v)}
print(json.dumps({**out, "bad": bad}))
'''

def round(gb, slots, queries):
    with socket.socket() as s: s.bind(('127.0.0.1', 0)); port = s.getsockname()[1]
    d = tempfile.mkdtemp(dir=root); unit = f'import-slots-{len(results)}-{gb}-{slots}-{int(queries)}.scope'
    env = {**{k: v for k, v in os.environ.items() if not k.startswith('ARC_')}, 'HOME': d, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(port), 'ARC_AUTH_ENABLED': 'false', 'ARC_LOG_LEVEL': 'debug',
           **({'ARC_INGEST_IMPORT_WRITE_CONCURRENCY': str(slots)} if slots > 0 else {}), 'ARC_INGEST_IMPORT_QUEUE_TIMEOUT_MS': '240000'}
    log = open(d + '/log', 'wb')
    starter = subprocess.Popen(['sudo', '-E', 'systemd-run', '--scope', '-q', f'--unit={unit}', '-p', f'MemoryMax={gb}G', '-p', 'MemorySwapMax=0', '--uid', str(os.getuid()), 'env', *([f'MALLOC_MMAP_THRESHOLD_={LIMIT}'] if LIMIT else []), BIN], cwd=d, env=env, stdout=log, stderr=subprocess.STDOUT)
    end = time.time() + 60
    while ask(port, 'GET', '/ready')[0] != 200: assert starter.poll() is None and time.time() < end, open(d + '/log').read()[-2000:]; time.sleep(0.1)
    group = '/sys/fs/cgroup' + subprocess.run(['systemctl', 'show', unit, '-p', 'ControlGroup', '--value'], capture_output=True, text=True).stdout.strip()
    pids = lambda: [int(p) for p in open(group + '/cgroup.procs').read().split()]
    server = next(p for p in pids() if 'read-parquet' not in open(f'/proc/{p}/cmdline').read())
    peak = {'anon': 0, 'server': 0, 'readers': 0, 'readers_at_once': 0}; answers = {}; times = []; stop = threading.Event()
    def watch():
        while not stop.is_set():
            try:
                anon = next(int(l.split()[1]) for l in open(group + '/memory.stat') if l.startswith('anon '))
                others = [rss(p) for p in pids() if p != server]
            except OSError: break
            for k, v in (('anon', anon), ('server', rss(server)), ('readers', sum(others)), ('readers_at_once', len(others))): peak[k] = max(peak[k], v)
            if not line or time.time() - line[-1][0] > 1: line.append((time.time(), rss(server) >> 20, len(others), len(times)))
            time.sleep(0.05)
    line = []
    def count(what, status): answers[f'{what} {status}'] = answers.get(f'{what} {status}', 0) + 1
    assert ('MALLOC_MMAP_THRESHOLD_=' in open(f'/proc/{server}/environ').read()) == bool(LIMIT)
    def anon():
        try: return next(int(l.split()[1]) >> 10 for l in open(f'/proc/{server}/smaps_rollup') if l.startswith('Anonymous:'))
        except OSError: return None
    until = time.time() + SECONDS
    def load(n):
        names = MIX
        while time.time() < until:
            name = names[n % 3]; n += 1; began = time.time()
            path = ('parquet?' if name.endswith('parquet') else 'csv?time_format=epoch_s&') + 'measurement=' + name.replace('.', '_')
            status, _ = ask(port, 'POST', '/api/v1/import/' + path, BODIES[name], {'content-type': 'multipart/form-data; boundary=E', 'x-arc-database': 'd'}); count('import', status); times.append(time.time() - began)
            if not status: time.sleep(1)
    def query():
        while time.time() < until:
            # A sort and a grouping of everything: DuckDB takes what it may, or puts it on the disk.
            count('query', ask(port, 'POST', '/api/v1/query', json.dumps({'sql': 'SELECT count(*) FROM (SELECT a, b, count(*) AS n, max(v) FROM d.text_csv GROUP BY a, b ORDER BY a DESC)'}), {'content-type': 'application/json'})[0]); time.sleep(0.2)
    ask(port, 'POST', '/api/v1/import/csv?time_format=epoch_s&measurement=text_csv', BODIES['text.csv'], {'content-type': 'multipart/form-data; boundary=E', 'x-arc-database': 'd'})
    threads = [threading.Thread(target=load, args=(n,)) for n in range(CLIENTS)] + [threading.Thread(target=query) for _ in range(2 if queries else 0)]
    print('after the first import', rss(server) >> 20, 'MB'); time.sleep(4); print('4 s later', rss(server) >> 20, 'MB')
    small = subprocess.Popen([sys.executable, '-c', SMALL, str(port), str(SECONDS - 6)], stdout=subprocess.PIPE, text=True)
    w = threading.Thread(target=watch); w.start(); [t.start() for t in threads]; [t.join() for t in threads]
    print(' small', small.communicate(timeout=120)[0].strip()); after = []
    for wait in (1, 4, 20): time.sleep(wait); after.append(anon())
    print(' after 1, 5, 25 s', json.dumps(after))
    events = dict(l.split() for l in open(group + '/memory.events')) if os.path.exists(group) else {'gone': '1'}
    stop.set(); w.join(); alive = os.path.exists(f'/proc/{server}')
    subprocess.run(['sudo', 'systemctl', 'stop', unit]); starter.wait(60)
    import re
    took = sorted(int(m) for l in open(d + '/log', errors='replace') if 'given back after imports' in l for m in re.findall(r'duration_us"?[:=] ?"?(\d+)', l))
    print(' given back', len(took), 'times, ms: median', took[len(took) // 2] / 1000 if took else None, 'longest', took[-1] / 1000 if took else None)
    told = [l[:400] for l in open(d + '/log', errors='replace') if 'Memory for DuckDB' in l or 'Heaps of the C library' in l]
    r = {'gb': gb, 'slots': slots, 'queries': queries, 'alive': alive, 'oom_kills': events.get('oom_kill'), 'peak_gib': {k: v if k == 'readers_at_once' else __import__('builtins').round(v / 2**30, 2) for k, v in peak.items()},
         'answers': answers, 'imports': len(times), 'import_median_s': __import__('builtins').round(statistics.median(times), 1) if times else None, 'start': told}
    print(' timeline s:MB:readers:answers', ' '.join(f'{a - line[0][0]:.0f}:{b}:{c}:{e}' for a, b, c, e in line[:75]))
    shutil.rmtree(d, ignore_errors=True); results.append(r); json.dump(results, open(OUT, 'w'), indent=1); print(json.dumps({k: v for k, v in r.items() if k != 'start'}), flush=True)

def turns(name, gb, clients, queries, bins):
    global BIN, CLIENTS
    for turn in range(2):
        for b in bins:
            BIN, CLIENTS = os.path.realpath('target/' + b), clients
            print(f'{name}:', b, clients, 'clients', end=' ')
            try: round(gb, 1, queries)
            except Exception as e: print('FAILED', repr(e)[:300], flush=True)

WAYS = [('arc-room', 0), ('arc-1s', 0), ('arc-room', 131072)]
try:
    for kind, clients in (('numbers.parquet', 5), ('text.csv', 3), ('numbers.parquet', 10), ('numbers.parquet', 1)):
        MIX = [kind] * 3
        for turn in range(2):
            for name, LIMIT in WAYS[::-1 if turn else 1]:
                BIN = os.path.realpath('target/' + name); CLIENTS = clients; print(f'{kind} {name} {LIMIT}:', clients, 'clients', end=' ')
                try: round(8, 1, False)
                except Exception as e: print('FAILED', repr(e)[:400], flush=True)
    print({n: f'{len(b) >> 20} MB' for n, b in BODIES.items()})
finally: shutil.rmtree(root, ignore_errors=True)
