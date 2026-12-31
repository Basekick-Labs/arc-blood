#!/usr/bin/env python3
"""Kills the server while clients write, starts it again, and looks for every row in the files.

    python3 scripts/kill_server.py target/arc durable 10 1     # rounds, seed
    python3 scripts/kill_server.py target/arc queued 10 1
    python3 scripts/kill_server.py target/arc off 2 1          # without the log rows have to be missing

Each round has three lives with writes that end with SIGKILL, some of them shortly after SIGTERM. After each
come up to three starts that are killed too, during the recovery or right after it, and at last a life that
ends in order. Four connections write line protocol and MessagePack, one or three measurements at a time with
rows of three hours, and one imports CSV files. DUCKDB names the DuckDB CLI that reads the files. A failure
prints the seed, the round and the moments of its kills, and leaves the files. The same seed gives the same
requests and moments, but not the same timing in the server.

durable: each acknowledged row is there once. queued: no row is there twice, and what is missing are the last
requests of each connection, answered less than a second before a kill. A flush writes a file for each hour
and may be ahead of the log, so there a request answered in the last moments can lack whole hours, or be missing while a later one is there. In both, a request without an answer is there once or not at all,
and never in part of a measurement and hour. Every row has its measurement, hour, time and values. The server
never ends by itself. A kill does not lose what the system holds in memory, so this says
nothing about a power loss.

With FULL=1, and TMPDIR on a small file system of its own, that is filled up and freed again all the time. Then
acknowledged rows have to be there after one to three more starts (`durable`). Doubled rows, and gaps with `queued`, are
only counted. Each round ends with free space and a write that has to succeed.

With S3=1 the files are in SeaweedFS (scripts/fetch-seaweedfs.sh), behind a proxy that loses one answer in ten
after the store has done what was asked, and one request in twenty before. The rules are the same.

With COMPACT=1 compaction runs all the time while the clients write, and is killed with the server: in
every second life while a job is open. Meanwhile a client counts: every query has to succeed, except when the store
lost its answers, and none may see a row
twice, or fewer rows than the one before. At the end everything is compacted once more, and the rules for the rows are
the same. No compaction may drop a row that repeats, because that would hide one that recovery stored twice.
"""
import atexit, collections, glob, http.client, json, os, random, shutil, signal, socket, struct, subprocess, sys, tempfile, threading, time

BIN, MODE, ROUNDS, SEED = os.path.abspath(sys.argv[1]), sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
assert MODE in ('durable', 'queued', 'off'), MODE
DUCKDB = os.path.abspath(os.environ.get('DUCKDB', 'target/duckdb-cli'))
CONNECTIONS, IMPORTS, KILLS = 4, 1, 3
FULL, S3, COMPACT = (bool(os.environ.get(x)) for x in ('FULL', 'S3', 'COMPACT'))
# Answers with status 500 that a full disk may cause: a part was written, or the last flush failed.
PARTWAY = b'write stopped part-way', b'import stopped after writing', b'failed to flush imported data'
# `queued`: an acknowledged row that is missing was answered at most so many seconds before the kill.
LAST_MOMENT = 1.0
# And one that is there without some of its hours, or that is missing while a later one is there, at most so
# many. An older one means that a flush forgot something.
PART_MOMENT = 0.25
if FULL: assert shutil.disk_usage(tempfile.gettempdir()).total < 1 << 30, 'FULL=1 fills the file system of TMPDIR: use a small one'
assert not (FULL and (S3 or COMPACT)), 'FULL=1 goes with nothing else'
rnd = random.Random(SEED)
now, live, lost = {}, None, []

def explain(kind, error, trace):
    sys.__excepthook__(kind, error, trace)
    print('FAILED mode=%s seed=%d %s' % (MODE, SEED, ' '.join('%s=%s' % i for i in now.items())), file=sys.stderr)
    for i, x in enumerate(lost): print('life %d: %d answered writes lack rows; the oldest, by the time from the answer to the kill: %s' % (i, len(x), ', '.join('%.1f ms (%d of %d rows, from %d)' % (1000 * age, there, n, first) for age, first, n, there in sorted(x, reverse=True)[:5])), file=sys.stderr)
    try: said = open(str(now.get('files')) + '/log', errors='replace').read().splitlines()
    except OSError: return
    bad = [x for x in said if '"level":"info"' not in x]
    print('the server logged %d warnings and errors, the last of them:' % len(bad), *bad[-30:], 'and at the end:', *said[-30:], sep='\n', file=sys.stderr)
sys.excepthook = explain
def stopped(*_): raise RuntimeError('stopped by SIGTERM')
signal.signal(signal.SIGTERM, stopped)
atexit.register(lambda: live and live.poll() is None and live.kill())

class Proxy:
    """Between the server and the store. Its port is in the signed requests, and SeaweedFS takes what they say."""
    def __init__(self, port):
        self.to, self.faults, self.lost, self.lost_writes, self.dropped = port, False, 0, 0, 0
        self.rnd, self.socket = random.Random(SEED), socket.create_server(('127.0.0.1', 0), backlog=100)
        self.port = self.socket.getsockname()[1]
        threading.Thread(target=self.run, daemon=True).start()
    def run(self):
        while True: threading.Thread(target=self.serve, args=(self.socket.accept()[0],), daemon=True).start()
    def serve(self, client):
        try:
            with client:
                data = b''
                while b'\r\n\r\n' not in data:
                    more = client.recv(65536)
                    if not more: return
                    data += more
                head, body = data.split(b'\r\n\r\n', 1)
                fields = dict(x.lower().split(b':', 1) for x in head.split(b'\r\n')[1:])
                while len(body) < int(fields.get(b'content-length', 0)):
                    more = client.recv(1 << 20)
                    if not more: return
                    body += more
                chance = self.rnd.random() if self.faults else 1
                if chance < 0.05: self.dropped += 1; return
                lines = [x for x in head.split(b'\r\n') if not x.lower().startswith(b'connection:')]
                with socket.create_connection(('127.0.0.1', self.to), timeout=60) as store:
                    store.sendall(b'\r\n'.join(lines + [b'Connection: close', b'', b'']) + body)
                    answer = b''.join(iter(lambda: store.recv(1 << 20), b''))
                if chance < 0.15:
                    self.lost += 1; self.lost_writes += head[:4] in (b'PUT ', b'POST')
                    return
                client.sendall(answer)
        except OSError: pass

if S3:
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'conformance'))
    import s3
    def free_port():
        with socket.socket() as x: x.bind(('127.0.0.1', 0)); return x.getsockname()[1]
    store = s3.Store(free_port); proxy = Proxy(store.port)
    assert store.call('PUT', '/kill')[0] in (200, 409)

def keys(d):
    """The names of all files of the server."""
    if not S3: return [os.path.relpath(x, d + '/data') for x in glob.glob(d + '/data/**/*', recursive=True) if os.path.isfile(x)]
    bucket, prefix = s3.Bucket.__new__(s3.Bucket), os.path.basename(d) + '/'
    bucket.store, bucket.name, bucket.prefix = store, 'kill', prefix[:-1]
    return [k.removeprefix(prefix) for k in bucket.list() if k.startswith(prefix)]

def open_jobs(d):
    if S3: return [k for k in keys(d) if k.startswith('_compaction_state/') and k.endswith('.json')]
    # Not all keys: a job can be over before they are read.
    return [f for _, _, files in os.walk(d + '/data/_compaction_state') for f in files if f.endswith('.json')]

def fetch(d):
    """Puts the files of the store where they are without one."""
    shutil.rmtree(d + '/data', ignore_errors=True)
    for key in keys(d):
        path = os.path.join(d, 'data', key); os.makedirs(os.path.dirname(path), exist_ok=True)
        status, body = store.call('GET', '/kill/%s/%s' % (os.path.basename(d), key))[:2]; assert status == 200, (key, status)
        with open(path, 'wb') as f: f.write(body)

def free(d):
    if os.path.exists(d + '/ballast'): os.remove(d + '/ballast')

def fill(d):
    """Takes all the space that is left."""
    with open(d + '/ballast', 'ab', buffering=0) as f:
        for size in (1 << 20, 4096, 512):
            try:
                while f.write(bytes(size)) == size: pass
            except OSError: pass

def trouble(d, seed, end):
    r = random.Random(seed)
    while not end.wait(r.random() * 0.4):
        fill(d); total['filled'] += 1
        if end.wait(r.random() * 0.6): return
        free(d)

def pack(x):
    """MessagePack, as far as the writes here need it."""
    if isinstance(x, int): return b'\xd3' + struct.pack('>q', x)
    if isinstance(x, str): b = x.encode(); return b'\xd9' + bytes([len(b)]) + b
    if isinstance(x, list): return b'\xdc' + struct.pack('>H', len(x)) + b''.join(map(pack, x))
    return bytes([0x80 | len(x)]) + b''.join(pack(k) + pack(v) for k, v in x.items())

def at(i):
    """The time of a row in microseconds: three hours, so that a flush can end between two files."""
    # With compaction from 00:13 on, so that the three hours are in one day.
    first = 1_699_920_800_000_000 + i // 10_000_000 % 5 * 86_400_000_000 if COMPACT else 1_700_000_000_000_000
    return first + i % 3 * 3_600_000_000 + i

def ids_of(ids, hour): return [i for i in ids if i % 3 == hour]

def request(conn, first, r):
    """Path, headers and body of a write with the rows first, first + 1, ..., and its parts in the order in
    which the server takes them, each a measurement and
    ids: all of a measurement, or an hour of a CSV file."""
    if conn >= CONNECTIONS:
        ids = list(range(first, first + r.choice([10, 1000, 8000])))
        m = 'm%d' % r.randrange(4)
        rows = ''.join('%d,%d,csv%d\n' % (at(i), i, conn) for i in ids)
        body = '--xx\r\nContent-Disposition: form-data; name="file"; filename="a.csv"\r\n\r\ntime,id,c\n%s\r\n--xx--\r\n' % rows
        return '/api/v1/import/csv?db=d&measurement=%s&time_format=epoch_us' % m, {'Content-Type': 'multipart/form-data; boundary=xx'}, body.encode(), [(m, ids_of(ids, h)) for h in (0, 1, 2)]
    parts, names = [], sorted(r.sample(['m0', 'm1', 'm2', 'm3'], r.choice([1, 1, 3])))
    for _ in names: parts.append(list(range(first, first + r.choice([1, 3, 40])))); first = parts[-1][-1] + 1
    if r.random() < 0.5:
        # Without a tag, because compaction drops rows that repeat in files with tags: a doubled one would not show.
        body = '\n'.join(('%s c="%d",id=%di %d' if COMPACT else '%s,c=%d id=%di %d') % (m, conn, i, at(i) * 1000) for m, ids in zip(names, parts) for i in ids).encode()
        return '/write?db=d', {}, body, list(zip(names, parts))
    items = [{'m': m, 'columns': {'time': [at(i) for i in ids], 'id': ids, 'c': [str(conn)] * len(ids)}} for m, ids in zip(names, parts)]
    body = pack({'batch': items} if len(items) > 1 else items[0])
    return '/api/v1/write/msgpack', {'x-arc-database': 'd', 'Content-Type': 'application/msgpack'}, body, list(zip(names, parts))

def write(port, conn, life, seed, log, begun):
    """Writes one request after another until the server is gone. `log`: parts, time of the answer."""
    r = random.Random(seed)
    first = (life * (CONNECTIONS + IMPORTS) + conn) * 10_000_000
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=30)
    while True:
        path, headers, body, parts = request(conn, first, r)
        entry = [parts, None]
        log.append(entry); first += sum(len(ids) for _, ids in parts)
        try:
            c.request('POST', path, body, headers)
            a = c.getresponse(); text = a.read()
        except (OSError, http.client.HTTPException): return
        if a.status in (200, 204): entry[1] = time.monotonic(); taken[path.split('?')[0]] += 1; begun.set()
        elif FULL and (a.status == 503 or a.status == 500 and any(x in text for x in PARTWAY)):
            refused[a.status, text[:90]] += 1
            if a.status == 503: no.add(parts[0][1][0])
            time.sleep(0.01)
        # The store lost the answers to all tries of an upload. The rows may be there.
        elif S3 and a.status == 500 and any(x in text for x in PARTWAY): refused[a.status, text[:90]] += 1
        elif a.status != 503: entry.append((a.status, text)); return
        time.sleep(r.choice([0, 0, 0.002]))

def ask(port, path, body=None):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=100)
    c.request('GET' if body is None else 'POST', path, body or None, {'Content-Type': 'application/json'})
    a = c.getresponse(); return a.status, json.loads(a.read())

def compact(port, seed, end):
    """One cycle after another until the server is gone."""
    r = random.Random(seed)
    while not end.is_set():
        try: status, a = ask(port, '/api/v1/compaction/trigger?wait=20s&tier=' + r.choice(['hourly', 'hourly', 'daily']), '')
        except (OSError, http.client.HTTPException, ValueError): return
        cycles[status, a.get('status') or a.get('error', '')[:60]] += 1
        time.sleep(r.random() * 0.05)

def count(port, end, stopping, wrong):
    """Every query has to succeed until the server is told to end."""
    before = {}
    while not end.is_set():
        for m in ('m0', 'm1', 'm2', 'm3'):
            try: status, a = ask(port, '/api/v1/query', json.dumps({'sql': 'SELECT count(*), count(DISTINCT id) FROM d.' + m}))
            except (OSError, http.client.HTTPException, ValueError) as e:
                if not stopping.is_set(): wrong.append(('a query got no answer', m, repr(e)))
                return
            if stopping.is_set() and status != 200: return
            # A measurement without a file yet.
            if status == 200 and not a.get('data') and not a.get('error') and m not in before: reads['no table'] += 1; continue
            # The store lost the answers to all tries of a read. A file that is not there is another error.
            if S3 and status == 503 and 'Server returned nothing' in str(a.get('error')): reads['no answer from the store'] += 1; continue
            if status != 200 or not a.get('data'): wrong.append(('a query failed', m, status, str(a)[:300])); return
            n, ids = a['data'][0]; reads['ok'] += 1
            if n != ids or n < before.get(m, 0): wrong.append(('a query saw rows twice or lost some', m, n, ids, 'before', before.get(m)))
            before[m] = n

def start(d, port, settings, kill_after=None, may_fail=False):
    """Starts the server and waits until it is ready, or kills it after so many seconds. True when it was not ready then."""
    global live
    env = dict(os.environ, ARC_TELEMETRY_ENABLED='false', ARC_AUTH_ENABLED='false', ARC_SERVER_HOST='127.0.0.1', ARC_SERVER_PORT=str(port),
        ARC_STORAGE_LOCAL_PATH=d + '/data', ARC_AUTH_DB_PATH=d + '/arc.db', ARC_WAL_DIRECTORY=d + '/wal',
        ARC_COMPACTION_ENABLED=str(COMPACT).lower(), ARC_COMPACTION_TEMP_DIRECTORY=d + '/jobs', ARC_COMPACTION_HOURLY_SCHEDULE='0 0 30 2 *', ARC_COMPACTION_DAILY_SCHEDULE='0 0 30 2 *', ARC_COMPACTION_HOURLY_MIN_FILES='2', ARC_COMPACTION_DAILY_MIN_FILES='2', ARC_WAL_ENABLED=str(MODE != 'off').lower(), **settings)
    if MODE != 'off': env['ARC_WAL_ACK_MODE'] = MODE
    if S3:
        env.update(ARC_STORAGE_BACKEND='s3', ARC_STORAGE_S3_BUCKET='kill', ARC_STORAGE_S3_PREFIX=os.path.basename(d), ARC_STORAGE_S3_ENDPOINT='http://127.0.0.1:%d' % proxy.port,
            ARC_STORAGE_S3_PATH_STYLE='true', ARC_STORAGE_S3_ACCESS_KEY=s3.KEY, ARC_STORAGE_S3_SECRET_KEY=s3.SECRET, ARC_WAL_RECOVERY_INTERVAL_SECONDS='1')
        # A start gives up when the store does not answer three times.
        proxy.faults = kill_after is not None
    live = subprocess.Popen([BIN], cwd=d, env=env, stdout=open(d + '/log', 'ab'), stderr=subprocess.STDOUT)
    began = time.monotonic(); end = began + 60
    while True:
        if kill_after is not None and time.monotonic() - began >= kill_after: live.kill(); live.wait(); return True
        if may_fail and live.poll() is not None:
            # On S3 only for this reason, and not for a trap.
            last = open(d + '/log').read()[-3000:]
            assert not S3 or live.returncode == 1 and any(x in last for x in ('Cannot use the bucket', 'Startup write check failed', 'The storage does not let Arc list and end')), last
            total['failed_starts'] += 1; return True
        assert live.poll() is None, ('ended by itself', live.returncode, open(d + '/log').read()[-2000:])
        assert time.monotonic() < end, 'not ready in 60 s'
        try:
            # During the recovery the port is open, but nobody answers.
            patience = 5 if kill_after is None else max(0.001, began + kill_after - time.monotonic())
            c = http.client.HTTPConnection('127.0.0.1', port, timeout=patience); c.request('GET', '/ready')
            if c.getresponse().status == 200:
                if kill_after is None: return False
                # It was faster: the log is replayed, the rows may be in the buffer or half stored.
                live.kill(); live.wait(); return False
        except (OSError, http.client.HTTPException): pass
        time.sleep(0.01)

def stored(d):
    """How often each id is in the files, and its measurement, time and column c. The hour in the path has to be that of the time."""
    sql = """SELECT id, count(*), min(m), max(m), min(t), max(t), min(c), max(c), bool_and(hour) FROM (
        SELECT id, c, epoch_us(time) AS t, split_part(p, '/', 1) AS m, starts_with(p, m || strftime(time, '/%Y/%m/%d/%H/')) OR starts_with(p, m || strftime(time, '/%Y/%m/%d/')) AND p LIKE '%_daily.parquet' AS hour FROM (
            SELECT id, c, time, filename[len('{0}/data/d/') + 1:] AS p FROM read_parquet('{0}/data/d/**/*.parquet', union_by_name = true, filename = true))) GROUP BY id""".replace('{0}', d)
    out = subprocess.run([DUCKDB, '-csv', '-noheader', '-c', sql], capture_output=True, text=True, timeout=120, env=dict(os.environ, TZ='UTC'))
    if 'No files found' in out.stderr: return {}
    assert out.returncode == 0, out.stderr
    found = {}
    for line in out.stdout.splitlines():
        i, n, m, m2, t, t2, c, c2, hour = line.split(',')
        assert m == m2 and t == t2 and c == c2 and hour == 'true', ('a row is there with other values or in the wrong place', line)
        found[int(i)] = int(n), m, int(t), c
    return found

total = dict(requests=0, rows=0, missing=0, unanswered_stored=0, killed_starts=0, killed_before_ready=0, killed_ends=0, filled=0, failed_starts=0, twice=0, refused_stored=0, kills_amid_jobs=0)
refused, no, taken = collections.Counter(), set(), collections.Counter()
cycles, reads, jobs = collections.Counter(), collections.Counter(), 0
longest, slowest, most, seen, parted, oldest_part = 0.0, 0.0, 0, collections.Counter(), 0, 0.0
for number in range(ROUNDS):
    d = tempfile.mkdtemp(prefix='kill-server-')
    s = socket.socket(); s.bind(('127.0.0.1', 0)); port = s.getsockname()[1]; s.close()
    settings = dict(ARC_INGEST_MAX_BUFFER_SIZE=str(rnd.choice([5, 300, 50000])), ARC_INGEST_MAX_BUFFER_AGE_MS=str(rnd.choice([20, 200, 5000])))
    now = dict(round=number + 1, files=d, kills=[], **settings)
    lives = []
    for life in range(KILLS):
        if FULL: free(d)
        start(d, port, settings)
        logs, begun = [[] for _ in range(CONNECTIONS + IMPORTS)], threading.Event()
        threads = [threading.Thread(target=write, args=(port, c, life, rnd.random(), logs[c], begun), daemon=True) for c in range(CONNECTIONS + IMPORTS)]
        for t in threads: t.start()
        assert begun.wait(30), 'nothing acknowledged in 30 s'
        # An import takes longer than a write. In a short run every kill could come before the first answer to one.
        until = time.monotonic() + 60
        while not taken['/api/v1/import/csv'] and live.poll() is None:
            assert time.monotonic() < until, 'no import acknowledged in 60 s'
            time.sleep(0.01)
        if S3: proxy.faults = True
        quiet = threading.Event()
        filler = threading.Thread(target=trouble, args=(d, rnd.random(), quiet), daemon=True)
        if FULL: filler.start()
        if COMPACT:
            seen_wrong, stopping = [], threading.Event()
            others = [threading.Thread(target=compact, args=(port, rnd.random(), quiet), daemon=True), threading.Thread(target=count, args=(port, quiet, stopping, seen_wrong), daemon=True)]
            for t in others: t.start()
        wait = rnd.choice([0.01, 0.1, 0.5, 2 if FULL else 0.5]) * (0.5 + rnd.random())
        if COMPACT: wait += rnd.choice([0, 1, 3]) * rnd.random()
        now['kills'].append('%.3fs' % wait)
        time.sleep(wait)
        if COMPACT and life % 2:
            # Chance alone seldom hits a job on a slow machine.
            until = time.monotonic() + 20
            while not open_jobs(d) and time.monotonic() < until: time.sleep(0.002)
            time.sleep(rnd.choice([0, 0, 0.1]) * rnd.random())
        if COMPACT: stopping.set()
        if rnd.random() < 0.35 and not (COMPACT and life % 2):
            # In the middle of an end in order.
            live.send_signal(signal.SIGTERM); wait = rnd.choice([0.03, 0.3]) * rnd.random(); now['kills'].append('end+%.3fs' % wait)
            time.sleep(wait); total['killed_ends'] += live.poll() is None
        ended = live.poll()
        live.kill(); killed = time.monotonic(); live.wait()
        assert ended is None or ended == 0 and now['kills'][-1].startswith('end'), ('ended by itself', ended, open(d + '/log', errors='replace').read()[-2000:])
        for t in threads: t.join(40); assert not t.is_alive()
        if COMPACT:
            quiet.set()
            for t in others: t.join(100); assert not t.is_alive()
            assert not seen_wrong, seen_wrong[:3]
            total['kills_amid_jobs'] += bool(open_jobs(d))
        wrong = [e for log in logs for e in log if len(e) > 2]
        assert not wrong, wrong[:2]
        lives.append((logs, killed))
        # Up to three starts that are killed as well, most of them during the recovery.
        for _ in range(rnd.choice([0, 1, 1, 3])):
            wait = 0.02 + rnd.random() * rnd.choice([0.1, 0.4]); now['kills'].append('start+%.3fs' % wait)
            total['killed_starts'] += 1; total['killed_before_ready'] += start(d, port, settings, wait, FULL or S3)
        quiet.set()
        if FULL: filler.join()
    if FULL: free(d)
    start(d, port, settings)
    if FULL:
        # Full once more, without a kill: afterwards the same process has to take writes again.
        logs = [[]]; threading.Thread(target=write, args=(port, 0, KILLS, 1, logs[0], threading.Event()), daemon=True).start()
        fill(d); time.sleep(1); free(d); freed = time.monotonic()
        while not any(e[1] and e[1] > freed for e in list(logs[0])):
            assert time.monotonic() < freed + 60, 'no write succeeds although there is space again'
            time.sleep(0.05)
        slowest = max(slowest, time.monotonic() - freed)
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=120); c.request('POST', '/api/v1/write/line-protocol/flush')
    a = c.getresponse(); assert a.status == 200, a.read()
    if COMPACT:
        for tier in ('hourly', 'daily'):
            until = time.monotonic() + 240
            while True:
                status, a = ask(port, '/api/v1/compaction/trigger?wait=90s&tier=' + tier, '')
                while a.get('status') == 'running' and time.monotonic() < until: status, a = ask(port, '/api/v1/compaction/cycles/%s?boot_id=%s' % (a['cycle_id'], a['boot_id'])); time.sleep(0.2)
                if 'the server has just started' not in str(a.get('error')) or time.monotonic() > until: break
                time.sleep(0.2)
            assert (status, a.get('status')) == (200, 'completed'), (status, a)
        # What a killed server left: the server looks every five seconds, and queries leave the old files out until then.
        end = time.monotonic() + 60
        while left := open_jobs(d): assert time.monotonic() < end, ('jobs stay open', left); time.sleep(0.2)
        jobs += sum(k.endswith(('_daily.parquet', '_compacted.parquet')) for k in keys(d))
    live.send_signal(signal.SIGTERM); code = live.wait(90); assert code == 0 or FULL, code
    if FULL:
        # Rows whose flush failed are in the log until the next start.
        time.sleep(0.2); lives.append((logs, time.monotonic()))
        # It stops right after its start. When a flush of replayed rows still writes its checkpoint then, the
        # recovery leaves the file of the log to the maintenance, or to the start after this one.
        for again in range(3):
            start(d, port, settings); starts = again + 1
            live.send_signal(signal.SIGTERM); code = live.wait(90); assert code == 0, code
            if not any(f.endswith('.wal') for f in os.listdir(d + '/wal')): break
        most = max(most, starts)
        left, disk = [f for f in os.listdir(d + '/wal') if f.endswith('.wal')], os.statvfs(d)
        assert not left, ('files of the log are left', left, 'free bytes', disk.f_bavail * disk.f_frsize, open(d + '/log', errors='replace').read()[-5000:])
    if COMPACT:
        merged = [json.loads(x) for x in open(d + '/log', errors='replace') if '"Compacted files"' in x and x.startswith('{') and x.endswith('}\n')]
        assert merged and not any(x['repeated_rows'] for x in merged), ('compaction dropped rows that were there twice', [x for x in merged if x['repeated_rows']][:3])
    if S3: fetch(d)
    rows = stored(d)
    twice = [i for i, x in rows.items() if x[0] > 1]
    total['twice'] += len(twice)
    assert not twice or FULL, ('rows are there more than once', len(twice), sorted(twice)[:5])
    known = 0
    # What the queue of the log held at each kill, as far as its rows are in no file.
    lost[:] = [[(killed - e[1], ids[0], len(ids), sum(i in rows for i in ids)) for log in logs for e in log if e[1] for m, ids in e[0] if not all(i in rows for i in ids)] for logs, killed in lives]
    if MODE == 'queued' and not FULL:
        for age, first, n, there in (x for life in lost for x in life if x[3]):
            parted, oldest_part = parted + 1, max(oldest_part, age)
            assert age <= PART_MOMENT, ('a request that was answered %.1f ms before the kill is there in part' % (1000 * age), first, n, there)
    for logs, killed in lives:
        for log in logs:
            gone, parts = None, [(part, e[1]) for e in log for part in e[0]]
            # A kill between two files of a flush, or of two flushes, while the entry still waits in the queue of the log.
            if MODE == 'queued': parts = [((m, x), answered) for (m, ids), answered in parts for x in (ids_of(ids, h) for h in (0, 1, 2)) if x]
            for (m, ids), answered in parts:
                first, n = ids[0], len(ids)
                conn = first // 10_000_000 % (CONNECTIONS + IMPORTS)
                c = 'csv%d' % conn if conn >= CONNECTIONS else str(conn)
                there = 0
                for i in ids:
                    if i in rows: there += 1; assert rows[i][1:] == (m, at(i), c), ('a row came back changed', i, rows[i], (m, at(i), c))
                known += there
                if FULL and answered is None: total['refused_stored' if first in no else 'unanswered_stored'] += there; continue
                assert MODE == 'off' or FULL and MODE == 'queued' or there in (0, n), ('a measurement or hour of a request is there in part', first, n, there)
                if answered is None: total['unanswered_stored'] += there; continue
                total['requests'] += 1; total['rows'] += n
                total['missing'] += n - there
                if there:
                    assert gone is None or MODE == 'off' or MODE == 'queued' and (FULL or killed - gone[1] <= PART_MOMENT), ('a later request is there, an earlier one is not', gone[0], first, 'answered %.1f ms before the kill' % (1000 * (killed - gone[1])))
                    continue
                if gone is None: gone = first, answered; longest = max(longest, killed - answered)
    assert known == len(rows), 'rows that nobody wrote'
    assert MODE != 'durable' or total['missing'] == 0, ('acknowledged rows are missing', total)
    for line in open(d + '/log', errors='replace'):
        if 'WAL recovery ended' in line:
            try: seen.update({k: v for k, v in json.loads(line).items() if isinstance(v, int)})
            except ValueError: assert FULL, line  # Cut off, because the disk was full.
    if number == ROUNDS - 1 and rows:
        # This script has to notice a row that is there twice.
        some = sorted(glob.glob(d + '/data/d/**/*.parquet', recursive=True))[0]
        shutil.copy(some, os.path.join(os.path.dirname(some), 'copy-' + os.path.basename(some)))
        assert any(x[0] > 1 for x in stored(d).values()), 'this test does not see doubled rows'
    shutil.rmtree(d)
assert total['rows'] > ROUNDS * KILLS, total
if MODE == 'off': assert total['missing'] > 0, 'this test does not see lost rows'
assert MODE != 'queued' or FULL or longest < LAST_MOMENT, ('a row is missing that was answered %.3f s before the kill' % longest)
assert len(taken) == 3, ('not every kind of write was acknowledged', dict(taken))
assert not FULL or MODE != 'durable' or any(status == 503 for status, _ in refused), 'no write was refused, so the disk was never full'
print('ok', MODE, ROUNDS, 'rounds', total, 'oldest missing answer %.3f s before its kill' % longest)
if MODE == 'queued' and not FULL: print('in part: %d requests, the oldest answered %.1f ms before its kill' % (parted, 1000 * oldest_part))
print('acknowledged', dict(taken), 'recoveries', dict(seen))
if S3: print('the proxy lost %d answers, %d of them to writes, and %d requests' % (proxy.lost, proxy.lost_writes, proxy.dropped)); assert proxy.lost_writes > 0
if COMPACT: print('compacted files at the ends', jobs, 'cycles', dict(cycles), 'reads', dict(reads)); assert jobs > ROUNDS and reads['ok'] > 0 and total['kills_amid_jobs'] > 0
if FULL: print('writes again after %.2f s; most starts until the log was empty: %d; refusals' % (slowest, most), refused.most_common(12))
