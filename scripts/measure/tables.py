"""Writes with many tables in each request, the log on: rates, answer times, memory, and each sync by what it was for.
tables.py seconds name=binary ... ; TABLES=1,20,200 CLIENTS=8 NOFLUSH=1 MIXED=1 BIG=1500000. Writes one line for each run into tables.jsonl."""
import collections, http.client, json, os, re, shutil, signal, socket, statistics, subprocess, sys, tempfile, threading, time
H = os.path.dirname(os.path.abspath(__file__)); SECONDS = float(sys.argv[1]); CLIENTS, LINES = int(os.environ.get("CLIENTS", 8)), 5000
MIXED = bool(os.environ.get('MIXED'))  # only client 0 sends these tables, all others one: its own, far from those of client 0
CORES = os.cpu_count(); BASE = max(8, min(64, 2 * CORES))
NOFLUSH = bool(os.environ.get('NOFLUSH'))
BIG = int(os.environ.get('BIG', 0))  # lines in each request of client 0, when MIXED
def probe(port, tables, log):
    body = ''.join('m%d,host=h%d usage=%d.5,idle=%di %d\n' % (i % tables, i % 100, i % 97, i, 1_690_000_000_000_000_000 + i) for i in range(BIG)).encode()
    before, top, over = folder(log), [0], threading.Event()
    def look():
        while not over.is_set(): top[0] = max(top[0], folder(log)); time.sleep(.02)
    w = threading.Thread(target=look); w.start()
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=300); t = time.time()
    c.request('POST', '/api/v1/write/line-protocol', body, {'x-arc-database': 'b', 'Content-Type': 'text/plain'}); r = c.getresponse(); r.read(); took = time.time() - t
    over.set(); w.join(); c.close(); assert r.status == 204, r.status
    time.sleep(8)  # its flush
    return dict(body_mb=round(len(body) / 1e6, 1), log_mib=round((top[0] - before) / 2**20, 1), alone_ms=round(took * 1e3, 1))
def folder(p):
    n = 0
    for r, _, fs in os.walk(p):
        for f in fs:
            try: n += os.path.getsize(r + '/' + f)
            except OSError: pass
    return n
def run(name, b, wal, tables, times):
    d = tempfile.mkdtemp(prefix='flush-', dir=H); real = os.path.realpath(d); out = d + '/syncs'
    with socket.socket() as s: s.bind(('127.0.0.1', 0)); port = s.getsockname()[1]
    env = {'PATH': '/usr/bin:/bin', 'HOME': d, ('DYLD_INSERT_LIBRARIES' if sys.platform == 'darwin' else 'LD_PRELOAD'): H + ('/spy_d.dylib' if sys.platform == 'darwin' else '/spy.so'), 'SPY_OUT': out, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_AUTH_ENABLED': 'false', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(port), 'ARC_STORAGE_LOCAL_PATH': d + '/data', 'ARC_AUTH_DB_PATH': d + '/arc.db',
           'ARC_DATABASE_TEMP_DIRECTORY': d + '/tmp', 'ARC_BACKUP_LOCAL_PATH': d + '/backups', 'ARC_WAL_ENABLED': wal, 'ARC_WAL_DIRECTORY': d + '/wal', 'ARC_COMPACTION_ENABLED': 'false', 'ARC_INGEST_FLUSH_WORKERS': str(BASE * times),
           # NOFLUSH=1: nothing is flushed before the end, so every sync of the log until then is one of a request
           **({'ARC_INGEST_MAX_BUFFER_SIZE': '1000000000', 'ARC_INGEST_MAX_BUFFER_AGE_MS': '3600000'} if NOFLUSH else {})}
    p = subprocess.Popen([b], cwd=d, env=env, stdout=open(d + '/log', 'wb'), stderr=subprocess.STDOUT)
    try:
        for _ in range(400):
            try:
                c = http.client.HTTPConnection('127.0.0.1', port, timeout=5); c.request('GET', '/ready'); r = c.getresponse(); r.read(); c.close()
                if r.status == 200: break
            except OSError: pass
            assert p.poll() is None, open(d + '/log').read()[-800:]
            time.sleep(.05)
        else: raise SystemExit('not ready')
        sent, codes, lock, ready, end = [0], collections.Counter(), threading.Lock(), threading.Barrier(CLIENTS + 1), 0
        large_mb, peak, done = None, [0], threading.Event()
        def memory():
            while not done.wait(.05):
                now = subprocess.run(['ps', '-o', 'rss=', '-p', str(p.pid)], capture_output=True, text=True).stdout.strip()
                if now: peak[0] = max(peak[0], int(now))
        m = threading.Thread(target=memory, daemon=True); m.start()
        waits = collections.defaultdict(list)
        def client(k):
            mine, first = (1, 1000 + k) if MIXED and k else (tables, 0)
            lines, kinds_of = (BIG, 2) if BIG and MIXED and not k else (LINES, 40)
            c = http.client.HTTPConnection('127.0.0.1', port, timeout=120); n = 0
            bodies = [''.join('m%d,host=h%d usage=%d.5,idle=%di %d\n' % (first + (k * 7 + j * 31 + i) % mine, i % 100, i % 97, i, 1_700_000_000_000_000_000 + (k * 40 + j) * 10**6 + i) for i in range(lines)).encode() for j in range(kinds_of)]
            ready.wait()
            while time.time() < end:
                t1 = time.time()
                try: c.request('POST', '/api/v1/write/line-protocol', bodies[n % kinds_of], {'x-arc-database': 'b', 'Content-Type': 'text/plain'}); r = c.getresponse(); r.read()
                except OSError: c.close(); c = http.client.HTTPConnection('127.0.0.1', port, timeout=120); codes['cut'] += 1; continue
                n += 1
                with lock: codes[r.status] += 1; waits[mine].append((time.time() - t1) * 1e3); sent[0] += lines if r.status == 204 else 0
                if r.status != 204: time.sleep(.05)
        ts = [threading.Thread(target=client, args=(k,)) for k in range(CLIENTS)]; [t.start() for t in ts]
        # Nobody sends before all bodies are made, and the size of a large one in the log is seen alone
        if BIG and MIXED: large_mb = probe(port, tables, d + '/wal')
        end = time.time() + SECONDS; ready.wait(); t0 = time.time(); [t.join() for t in ts]; took = time.time() - t0
        early = sum('/wal' in l for l in open(out)) if os.path.exists(out) else 0
        done.set(); m.join()
        p.send_signal(signal.SIGTERM); p.wait(120)
    finally:
        if p.poll() is None: p.kill(); p.wait()
    kinds = collections.defaultdict(list)
    for l in open(out).read().splitlines() if os.path.exists(out) else []:
        ms, _, what, path = l.split(' ', 3); path = path.replace(real, '')
        kinds['log' if path.startswith('/wal') else 'file' if re.search(r'\.(tmp|parquet)$', path) else 'directory' if path.startswith('/data') else 'other'].append(float(ms))
    log = open(d + '/log', errors='replace').read(); parts = collections.Counter()
    for l in log.splitlines():
        if '"flush parts"' in l: parts.update({k: v for k, v in json.loads(l).items() if isinstance(v, int)}); parts['flushes'] += 1
    files = sum(f.endswith('.parquet') for _, _, fs in os.walk(d + '/data') for f in fs)
    used = re.search(r'"used":(\d+)', log) if 'flush_workers adjusted' in log else None
    res = dict(server=name, log=wal == 'true', tables=tables, clients=CLIENTS, requests=codes[204], mixed=MIXED, large=large_mb, peak_rss_mb=round(peak[0] / 1024), answer_ms={str(k): dict(n=len(v), median=round(statistics.median(v), 1), p99=round(sorted(v)[min(len(v) - 1, int(len(v) * .99))], 1), max=round(max(v), 1)) for k, v in sorted(waits.items())}, noflush=NOFLUSH, log_syncs_before_stop=early, log_syncs_per_request=round(len(kinds['log']) / max(codes[204], 1), 2), workers=BASE * times, workers_used=int(used[1]) if used else BASE * times, rows=sent[0], rows_per_s=round(sent[0] / took), codes={str(k): v for k, v in codes.items()}, files=files, files_per_million=round(files / max(sent[0], 1) * 1e6, 1),
               share={k[:-3]: round(100 * parts[k] / parts['total_ns'], 1) for k in ('encode_ns', 'note_ns', 'put_ns', 'mark_ns', 'schema_ns')} if parts['total_ns'] else None, ms_per_flush=round(parts['total_ns'] / parts['flushes'] / 1e6, 1) if parts['flushes'] else None, flushes=parts['flushes'],
               syncs={k: dict(n=len(v), median_ms=round(statistics.median(v), 2), sum_s=round(sum(v) / 1e3, 2)) for k, v in sorted(kinds.items())})
    with open(H + '/tables.jsonl', 'a') as f: f.write(json.dumps(res) + '\n')
    print(json.dumps(res), flush=True); shutil.rmtree(d)
servers = [a.split('=', 1) for a in sys.argv[2:]]
# the log on, and these tables in each request
CASES, TRIAL = [('true', int(n), 1) for n in os.environ.get('TABLES', '1,20,200').split(',')], False
for turn in range(int(os.environ.get('ROUNDS', 3))):
    for w, t, x in CASES:
        for name, b in servers if turn % 2 == 0 else servers[::-1]: run(name, b, w, t, x)
