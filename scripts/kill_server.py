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
requests of each connection before a kill. In both, a request without an answer is there once or not at all,
and never in part of a measurement and hour. A kill does not lose what the system holds in memory, so this says
nothing about a power loss.

With FULL=1, and TMPDIR on a small file system of its own, that is filled up and freed again all the time. Then
acknowledged rows have to be there after one more start (`durable`). Doubled rows, and gaps with `queued`, are
only counted. Each round ends with free space and a write that has to succeed.
"""
import atexit, collections, glob, http.client, json, os, random, shutil, signal, socket, struct, subprocess, sys, tempfile, threading, time

BIN, MODE, ROUNDS, SEED = os.path.abspath(sys.argv[1]), sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
assert MODE in ('durable', 'queued', 'off'), MODE
DUCKDB = os.path.abspath(os.environ.get('DUCKDB', 'target/duckdb-cli'))
CONNECTIONS, IMPORTS, KILLS = 4, 1, 3
FULL = bool(os.environ.get('FULL'))
rnd = random.Random(SEED)
now, live = {}, None

def explain(kind, error, trace):
    sys.__excepthook__(kind, error, trace)
    print('FAILED mode=%s seed=%d %s' % (MODE, SEED, ' '.join('%s=%s' % i for i in now.items())), file=sys.stderr)
sys.excepthook = explain
atexit.register(lambda: live and live.poll() is None and live.kill())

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
    return 1_700_000_000_000_000 + i % 3 * 3_600_000_000 + i

def ids_of(ids, hour): return [i for i in ids if i % 3 == hour]

def request(conn, first, r):
    """Path, headers and body of a write with the rows first, first + 1, ..., and its parts in the order in
    which the server takes them, each a list of ids: a measurement, or an hour of a CSV file."""
    if conn >= CONNECTIONS:
        ids = list(range(first, first + r.choice([10, 1000, 8000])))
        rows = ''.join('%d,%d,csv%d\n' % (at(i), i, conn) for i in ids)
        body = '--xx\r\nContent-Disposition: form-data; name="file"; filename="a.csv"\r\n\r\ntime,id,c\n%s\r\n--xx--\r\n' % rows
        return '/api/v1/import/csv?db=d&measurement=m%d&time_format=epoch_us' % r.randrange(4), {'Content-Type': 'multipart/form-data; boundary=xx'}, body.encode(), [ids_of(ids, h) for h in (0, 1, 2)]
    parts, names = [], sorted(r.sample(['m0', 'm1', 'm2', 'm3'], r.choice([1, 1, 3])))
    for _ in names: parts.append(list(range(first, first + r.choice([1, 3, 40])))); first = parts[-1][-1] + 1
    if r.random() < 0.5:
        body = '\n'.join('%s,c=%d id=%di %d' % (m, conn, i, at(i) * 1000) for m, ids in zip(names, parts) for i in ids).encode()
        return '/write?db=d', {}, body, parts
    items = [{'m': m, 'columns': {'time': [at(i) for i in ids], 'id': ids, 'c': [str(conn)] * len(ids)}} for m, ids in zip(names, parts)]
    body = pack({'batch': items} if len(items) > 1 else items[0])
    return '/api/v1/write/msgpack', {'x-arc-database': 'd', 'Content-Type': 'application/msgpack'}, body, parts

def write(port, conn, life, seed, log, begun):
    """Writes one request after another until the server is gone. `log`: parts, time of the answer."""
    r = random.Random(seed)
    first = (life * (CONNECTIONS + IMPORTS) + conn) * 10_000_000
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=30)
    while True:
        path, headers, body, parts = request(conn, first, r)
        entry = [parts, None]
        log.append(entry); first += sum(map(len, parts))
        try:
            c.request('POST', path, body, headers)
            a = c.getresponse(); text = a.read()
        except (OSError, http.client.HTTPException): return
        if a.status in (200, 204): entry[1] = time.monotonic(); begun.set()
        elif FULL: refused[a.status, text[:90]] += 1; no.add(entry[0][0][0]) if a.status == 503 else None; time.sleep(0.01)
        elif a.status != 503: entry.append((a.status, text)); return
        time.sleep(r.choice([0, 0, 0.002]))

def start(d, port, settings, kill_after=None, may_fail=False):
    """Starts the server and waits until it is ready, or kills it after so many seconds. True when it was not ready then."""
    global live
    env = dict(os.environ, ARC_TELEMETRY_ENABLED='false', ARC_AUTH_ENABLED='false', ARC_SERVER_HOST='127.0.0.1', ARC_SERVER_PORT=str(port),
        ARC_STORAGE_LOCAL_PATH=d + '/data', ARC_AUTH_DB_PATH=d + '/arc.db', ARC_WAL_DIRECTORY=d + '/wal',
        ARC_COMPACTION_ENABLED='false', ARC_WAL_ENABLED=str(MODE != 'off').lower(), **settings)
    if MODE != 'off': env['ARC_WAL_ACK_MODE'] = MODE
    live = subprocess.Popen([BIN], cwd=d, env=env, stdout=open(d + '/log', 'ab'), stderr=subprocess.STDOUT)
    began = time.monotonic(); end = began + 60
    while True:
        if kill_after is not None and time.monotonic() - began >= kill_after: live.kill(); live.wait(); return True
        if may_fail and live.poll() is not None: total['failed_starts'] += 1; return True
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
    """How often each id is in the files."""
    sql = "SELECT id, count(*) AS n FROM read_parquet('%s/data/d/*/*/*/*/*/*.parquet', union_by_name = true) GROUP BY id" % d
    out = subprocess.run([DUCKDB, '-json', '-c', sql], capture_output=True, text=True, timeout=120)
    if 'No files found' in out.stderr: return {}
    assert out.returncode == 0, out.stderr
    return {x['id']: x['n'] for x in json.loads(out.stdout or '[]')}

total = dict(requests=0, rows=0, missing=0, unanswered_stored=0, killed_starts=0, killed_before_ready=0, killed_ends=0, filled=0, failed_starts=0, twice=0, refused_stored=0)
refused, no = collections.Counter(), set()
longest, slowest, seen = 0.0, 0.0, collections.Counter()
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
        quiet = threading.Event()
        filler = threading.Thread(target=trouble, args=(d, rnd.random(), quiet), daemon=True)
        if FULL: filler.start()
        wait = rnd.choice([0.01, 0.1, 0.5, 2 if FULL else 0.5]) * (0.5 + rnd.random())
        now['kills'].append('%.3fs' % wait)
        time.sleep(wait)
        if rnd.random() < 0.35:
            # In the middle of an end in order.
            live.send_signal(signal.SIGTERM); wait = rnd.choice([0.03, 0.3]) * rnd.random(); now['kills'].append('end+%.3fs' % wait)
            time.sleep(wait); total['killed_ends'] += live.poll() is None
        live.kill(); killed = time.monotonic(); live.wait()
        for t in threads: t.join(40); assert not t.is_alive()
        wrong = [e for log in logs for e in log if len(e) > 2]
        assert not wrong, wrong[:2]
        lives.append((logs, killed))
        # Up to three starts that are killed as well, most of them during the recovery.
        for _ in range(rnd.choice([0, 1, 1, 3])):
            wait = 0.02 + rnd.random() * rnd.choice([0.1, 0.4]); now['kills'].append('start+%.3fs' % wait)
            total['killed_starts'] += 1; total['killed_before_ready'] += start(d, port, settings, wait, FULL)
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
    live.send_signal(signal.SIGTERM); code = live.wait(90); assert code == 0 or FULL, code
    if FULL:
        # Rows whose flush failed are in the log until the next start.
        time.sleep(0.2); lives.append((logs, time.monotonic()))
        start(d, port, settings)
        live.send_signal(signal.SIGTERM); code = live.wait(90); assert code == 0, code
        assert not [f for f in os.listdir(d + '/wal') if f.endswith('.wal')], 'files of the log are left'
    rows = stored(d)
    twice = [i for i, n in rows.items() if n > 1]
    total['twice'] += len(twice)
    assert not twice or FULL, ('rows are there more than once', len(twice), sorted(twice)[:5])
    known = 0
    for logs, killed in lives:
        for log in logs:
            gone = None
            for ids, answered in [(part, e[1]) for e in log for part in e[0]]:
                first, n = ids[0], len(ids)
                there = sum(i in rows for i in ids); known += there
                if FULL and answered is None: total['refused_stored' if first in no else 'unanswered_stored'] += there; continue
                assert MODE == 'off' or FULL and MODE == 'queued' or there in (0, n), ('a measurement or hour of a request is there in part', first, n, there)
                if answered is None: total['unanswered_stored'] += there; continue
                total['requests'] += 1; total['rows'] += n
                total['missing'] += n - there
                if there:
                    assert gone is None or MODE == 'off' or FULL and MODE == 'queued', ('a later request is there, an earlier one is not', gone, first)
                    continue
                if gone is None: gone = first; longest = max(longest, killed - answered)
    assert known == len(rows), 'rows that nobody wrote'
    assert MODE != 'durable' or total['missing'] == 0, ('acknowledged rows are missing', total)
    for line in open(d + '/log', errors='replace'):
        if 'WAL recovery ended' in line: seen.update({k: v for k, v in json.loads(line).items() if isinstance(v, int)})
    if number == ROUNDS - 1 and rows:
        # This script has to notice a row that is there twice.
        some = sorted(glob.glob(d + '/data/d/*/*/*/*/*/*.parquet'))[0]
        shutil.copy(some, some[:-8] + '-copy.parquet')
        assert any(n > 1 for n in stored(d).values()), 'this test does not see doubled rows'
    shutil.rmtree(d)
assert total['rows'] > ROUNDS * KILLS, total
if MODE == 'off': assert total['missing'] > 0, 'this test does not see lost rows'
print('ok', MODE, ROUNDS, 'rounds', total, 'oldest missing answer %.3f s before its kill' % longest)
print('recoveries', dict(seen))
if FULL: print('writes again after %.2f s; refusals' % slowest, refused.most_common(12))
