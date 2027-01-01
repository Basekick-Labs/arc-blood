#!/usr/bin/env python3
"""Runs one server for hours with everything on, and looks for every row, for growth and for log lines that nobody can explain.

    python3 scripts/endurance.py target/arc                                    # a minute, to check this script
    python3 scripts/endurance.py target/arc --minutes 240 --flood 3 --license FILE [--s3] [--out DIR]
    python3 scripts/endurance.py target/moves/arc --cold --minutes 2           # also with moves to cold storage; build_moves_test.py builds this server
    python3 scripts/endurance.py --selftest                                    # only the verdict on growth

At the same time: line protocol, MessagePack, CSV imports and MQTT (mosquitto), half of it with the time of now and half for days
before, a new one every three minutes; compaction of both tiers each minute; retention; two continuous queries; deletes of rows and
of whole databases; backups; queries in three formats; and a token whose queries are limited. The rate is fixed, so that growth means
something. At last all writers go as fast as they can (`--flood` minutes): a 503 is right then, a server that the system kills is not.
Nothing is killed here. The tests that do are kill_server.py and its like.

With `--cold`, finished days move to a second store, every minute, and queries read them there. In rounds, a table, a database and old
rows move, and then a delete, retention and the deletion of the database have to reach them there. At the end each object that a
list names is there, no other one is, and the rows of both stores together are compared. The license for it is made here, for the key of
that build, and allows all that is used.

Retention and continuous queries by their schedules, the limits and the audit log need a license. Without one, the first two are
started by hand, and the others are off. Only the path of the license goes to the server. Its log has that path and what the license
allows, so the log of such a run is not for others; result.json has neither.

The verdict: each acknowledged row is there once, with its time and value, in the files and for queries, also after a restart; what was
deleted is gone, and nothing else is; a continuous query has all rows that were acknowledged before its window ended; the last backup
has all from before it began. Memory, open files, threads and the other directories stop growing (runs of 30 minutes and more). Each
warning and error in the log has an entry in EXPECTED. DUCKDB names the DuckDB CLI that reads the files. `--out` gets samples.csv,
result.json and the log, and memory.txt. A failure keeps all files.

With data on S3, DuckDB keeps data of its files in memory up to `--memory`. A limit that is reached within the first hours (300MB)
shows better what else grows.
"""
import argparse, base64, collections, contextlib, csv, ctypes, datetime, errno, gzip, http.client, json, math, os, random, re, shutil, signal, socket, statistics, struct, subprocess, sys, tempfile, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, '..', 'conformance'))
options = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
options.add_argument('bin', nargs='?'); options.add_argument('--minutes', type=float, default=1); options.add_argument('--flood', type=float, default=0, metavar='MINUTES')
options.add_argument('--rate', type=int, default=0, help='rows in a second; 2000, or 400 in a run of less than 30 minutes'); options.add_argument('--s3', action='store_true'); options.add_argument('--license'); options.add_argument('--cold', action='store_true', help='with moves to cold storage'); options.add_argument('--out')
options.add_argument('--seed', type=int, default=1); options.add_argument('--memory', default='2GB', help='of DuckDB; compaction gets half'); options.add_argument('--compaction-memory', help='another limit for compaction'); options.add_argument('--threads', type=int, default=4)
options.add_argument('--buffered', default='auto', help='ingest.max_buffered_bytes'); options.add_argument('--selftest', action='store_true')
options.add_argument('--least-free', type=int, metavar='GB', help='a disk that is fuller than this ends the run; 20, or 2 in a run of less than 30 minutes')
A = options.parse_args()
LONG, MB, DAY = A.minutes >= 30, 1 << 20, 86_400_000_000
RATE = A.rate or (2000 if LONG else 400)
# A query reads files, and rows get there some seconds after their write was acknowledged. So long a query may not know them.
SEEN = 60 if LONG else 15
LEAST_FREE = (A.least_free or (20 if LONG else 2)) << 30

# ---------------------------------------------------------------- growth

# What may not go on growing: by how much of its value, and by how much in all, before it counts.
BOUNDED = {'memory': (0.15, 100 * MB), 'files_open': (0, 10), 'threads': (0, 10), 'children': (0, 4), 'wal': (0.5, 64 * MB), 'spill': (0.5, 64 * MB), 'jobs': (0.5, 256 * MB), 'arc_db_wal': (0.5, 64 * MB)}

# The files of an hour are merged about two hours after it began, once the newest of them is an hour old. So the load is the same in each hour only from the third one
# on, and a run of three hours and more compares the last hour with the one before it, and is strict. At 2000 rows a second for 35 minutes the
# memory went up and down by 6 MB around its trend, and the open files rose by about 5.
STRICT = {'memory': (0, 60 * MB), 'files_open': (0, 20), 'threads': (0, 10), 'children': (0, 4), 'wal': (0, 32 * MB), 'spill': (0.5, 64 * MB), 'jobs': (0.5, 256 * MB), 'arc_db_wal': (0, 16 * MB)}
def lasts_hours(samples): return samples[-1]['at'] - samples[0]['at'] > 170 * 60
def hours(samples):
    """The last hour and the one before."""
    end = samples[-1]['at']
    return [s for s in samples if end - 7200 < s['at'] <= end - 3600], [s for s in samples if s['at'] > end - 3600]

def growth(samples, names=BOUNDED):
    """What grew too much, as texts. In a short run the last quarter of the samples against the second; the first is for warming up."""
    n, wrong, long = len(samples) // 4, [], lasts_hours(samples)
    (before, after), rules = (hours(samples), STRICT) if long else ((samples[n:2 * n], samples[-n:]), BOUNDED)
    for name in names:
        part, least = rules[name]
        # Memory goes up and down with each compaction. Of the others the highest value counts.
        # In a run of hours one sample decides nothing: 5 in 100 may be higher, which is three minutes of an hour.
        of = statistics.median if name == 'memory' else (lambda x: sorted(x)[-1 - len(x) // 20]) if long else max
        early, late = (of([s[name] for s in x]) for x in (before, after))
        if late - early > max(least, part * early): wrong.append('%s grows: %s %s, %s in the last' % (name, show(early, name), 'in the hour before the last' if long else 'in the second quarter', show(late, name)))
    return wrong

def keeps_pace(samples):
    """The last hour against the one before. What grows with the rows by design may not grow faster than they do, with 30 % of room, and the
    files have to be merged."""
    wrong, (before, after) = [], hours(samples)
    for name in ('arc_db', 'log'):
        early, late = ((x[-1][name] - x[0][name]) / max(1, x[-1]['rows'] - x[0]['rows']) for x in (before, after))
        if late > 1.3 * early + 0.05: wrong.append('%s grows faster than the rows: %.2f bytes a row in the hour before the last, %.2f in the last' % (name, early, late))
    if not A.s3:
        for what, of in (('never less than', min), ('at the end', lambda x: x[-1])):
            early, late = (of([s['data_files'] for s in x]) for x in (before, after))
            if late > 1.25 * early + 1000: wrong.append('compaction does not keep up: %s %d files in the hour before the last, and %d in the last' % (what, early, late)); break
    return wrong

def slope(samples, name):
    """By how much it grows in an hour, by least squares, after the first quarter, or after the first half of a run of hours."""
    xs = [(s['at'] / 3600, s[name]) for s in samples[len(samples) // (2 if lasts_hours(samples) else 4):]]
    mx, my = (sum(x) / len(xs) for x in zip(*xs)); under = sum((x - mx) ** 2 for x, _ in xs)
    return sum((x - mx) * (y - my) for x, y in xs) / under if under else 0.0

def show(x, name): return '%d' % x if name in ('files_open', 'threads', 'children') else '%.1f MB' % (x / MB)

def selftest():
    def made(f): return [{'at': i * 10, 'memory': f(i) * MB} for i in range(1440)]
    for what, grows, f in [('flat', False, lambda i: 800), ('saw teeth', False, lambda i: 700 + i % 60 * 5), ('warming up', False, lambda i: min(900, 300 + i * 3)),
                           ('100 MB an hour', True, lambda i: 400 + i / 3.6), ('one step late', True, lambda i: 600 if i < 900 else 900), ('a little noise', False, lambda i: 800 + i * 7 % 13), ('slower and slower', False, lambda i: 300 + 60 * math.log(i + 1)), ('with each hour of files', False, lambda i: 400 + i % 360 / 2)]:
        assert bool(growth(made(f), ['memory'])) == grows, what
    assert abs(slope(made(lambda i: i / 3.6), 'memory') / MB - 100) < 1
    threads = [{'at': i * 10, 'threads': 40 + (i > 1200) * 12} for i in range(1440)]; assert growth(threads, ['threads'])
    def paced(files, db): return [{'at': i * 10, 'rows': i * 20_000, 'data_files': files(i), 'arc_db': db(i), 'log': i * 6000} for i in range(1440)]
    saw = lambda i: 11_000 + i % 360 * 30
    assert not keeps_pace(paced(saw, lambda i: i * 24_000)) and not A.s3
    assert len(keeps_pace(paced(lambda i: i * 30, lambda i: i * 24_000))) == 1 and len(keeps_pace(paced(saw, lambda i: i * i * 60))) == 1
    print('ok: the verdict on growth')

if A.selftest: selftest(); sys.exit()
if not A.bin: options.error('the server to test is missing')
if A.cold and (A.s3 or A.license): options.error('--cold makes its own license, and the hot files have to be local')

import s3, formats
# It installs its own end for SIGTERM and removes its directory, so it comes after the options.
import mqtt_broker
from mqtt_broker import Broker, free_port, frame
signal.signal(signal.SIGHUP, lambda *_: sys.exit(1))
BIN, DUCKDB = os.path.abspath(A.bin), os.path.abspath(os.environ.get('DUCKDB', 'target/duckdb-cli'))
root = tempfile.mkdtemp(prefix='endurance-'); out = os.path.abspath(A.out) if A.out else root + '/out'; os.makedirs(out, exist_ok=True)
if os.path.exists(out + '/result.json'): sys.exit('%s has the results of another run' % out)
DATA, BACKUPS, JOBS, WAL, SPILL, DB, LOG = (root + '/' + x for x in ('data', 'backups', 'jobs', 'wal', 'spill', 'arc.db', 'log'))
TODAY = int(time.time() // 86400) * DAY
ADMIN = base64.b32encode(os.urandom(30)).decode()
port, live, store, cold = 0, None, None, None
# How long the writers stay with a day before today until they take the one before it.
TURN = 180 if LONG or not A.cold else 15
if A.cold:
    A.license = root + '/license.json'
    day = lambda n: (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=n)).strftime('%Y-%m-%dT%H:%M:%SZ')
    text = json.dumps(dict(version=1, license_key='T', customer_id='test', customer_name='T', tier='enterprise', max_cores=64, max_machines=1, issued_at=day(-1), expires_at=day(30),
        features=['tiering', 'retention_scheduler', 'cq_scheduler', 'query_governance', 'query_management', 'audit_logging'])).encode()
    sign = subprocess.run(['openssl', 'dgst', '-sha256', '-sign', os.path.dirname(BIN) + '/key.pem'], input=text, capture_output=True, check=True).stdout
    with open(A.license, 'w') as f: json.dump(dict(license_file=base64.b64encode(text).decode(), license_signature=base64.b64encode(sign).decode()), f)
began, rnd = time.time(), random.Random(A.seed)
stop, slow_end, end_all, seen_all = (threading.Event() for _ in range(4)); flood_began = float('inf')
trouble, lock, parts, closed, phase = [], threading.Lock(), [], threading.Event(), 'calm'
done, notes, errors, asked = (collections.Counter() for _ in range(4))
latencies = collections.defaultdict(list)
samples, flood_samples = [], []

def count(name, n=1):
    with lock: done[name] += n

def wrong(*what):
    """The first one ends the run, and all are in the result."""
    text = ' '.join(str(x) for x in what)
    # What the server says about its license is not for others.
    if A.license: text = '\n'.join(x for x in text.replace(os.path.abspath(A.license), 'LICENSE').splitlines() if 'icense_' not in x and 'nterprise' not in x)
    with lock: trouble.append(text[:1500])
    print('WRONG', text[:1500], file=sys.stderr, flush=True); end_all.set(); stop.set(); slow_end.set(); seen_all.set()

def part(f, *args):
    """A thread of this test. Whatever it throws is a failure."""
    def run():
        try: f(*args)
        except BaseException as e:
            import traceback
            # What fails because the test has ended says nothing.
            if not closed.is_set(): wrong(f.__name__, repr(e), traceback.format_exc()[-900:])
    t = threading.Thread(target=run, name=f.__name__, daemon=True); t.start(); parts.append(t); return t

def every(seconds, first=None, end=None):
    """Answers once in so many seconds until the calm part is over."""
    end = end or slow_end
    if end.wait(seconds if first is None else first): return
    while True:
        at = time.time(); yield
        if end.wait(max(0.0, at + seconds - time.time())): return

# ---------------------------------------------------------------- the server

def connect(timeout):
    """A connection. Other programs can use up the ports of the machine for a moment; no request has left by then, so it waits."""
    end = time.time() + 120
    while True:
        c = http.client.HTTPConnection('127.0.0.1', port, timeout=timeout)
        try: c.connect(); return c
        except OSError as e:
            if e.errno != errno.EADDRNOTAVAIL or time.time() > end: raise
            count('waits_for_a_port')
            time.sleep(1)

class Client:
    """One connection that is kept."""
    def __init__(self, token=ADMIN): self.token, self.c, self.used = token, None, 0.0
    def raw(self, method, path, body=None, headers=(), timeout=120):
        if self.c is None or time.time() - self.used > 50: self.close(); self.c = connect(timeout)
        try:
            at = time.time(); self.c.request(method, path, body, {'Authorization': 'Bearer ' + self.token, **dict(headers)})
            a = self.c.getresponse(); text = a.read(); self.used = time.time()
        except BaseException: self.close(); raise
        route = re.sub(r'/(drop_|backup-|\d)[^/]*', '/*', path.split('?')[0])
        with lock: latencies[method + ' ' + route, int((at - began) // 600)].append(self.used - at); asked[method, path.split('?')[0]] += 1
        if a.status >= 400:
            with lock: errors[method, path.split('?')[0], a.status] += 1
            # Why, without the numbers, so that one reason is one line.
            if a.status == 503:
                why = '503 from %s %s: %s' % (method, route, re.sub(r'\d+', '#', re.sub(r'^.*"error":"', '', text[:600].decode(errors='replace'), flags=re.S))[:200])
                with lock: notes[why if why in notes or len(notes) < 200 else '503 for other reasons'] += 1
        return a.status, text, a
    def ask(self, method, path, body=None, ok=(200, 201), **more):
        """The answer as JSON. Another status than `ok` is a failure."""
        status, text, a = self.raw(method, path, json.dumps(body).encode() if body is not None else None, {'Content-Type': 'application/json'}, **more)
        try: r = json.loads(text)
        except ValueError: r = {'text': text[:300].decode(errors='replace')}
        assert status in ok, (method, path, body, status, text[:500])
        return (status, r) if len(ok) > 2 else r
    def rows(self, sql):
        """The rows. None when the server says that the files are changing: ask again."""
        status, r = self.ask('POST', '/api/v1/query', {'sql': sql}, ok=(200, 503, 0))
        if status == 503: return None
        assert r.get('success'), (sql, r); return r['data']
    def surely(self, sql, seconds=60):
        end = time.time() + seconds
        while (r := self.rows(sql)) is None: assert time.time() < end, ('no answer for so long', sql); time.sleep(0.5)
        return r
    def close(self):
        if self.c: self.c.close()
        self.c = None

def settings():
    e = {k: v for k, v in os.environ.items() if not k.startswith(('ARC_', 'AWS_'))}
    e.update(HOME=root, ARC_TELEMETRY_ENABLED='false', ARC_SERVER_HOST='127.0.0.1', ARC_SERVER_PORT=str(port), ARC_SERVER_WRITE_TIMEOUT='300', ARC_LOG_FORMAT='json', ARC_AUTH_ENABLED='true', ARC_AUTH_BOOTSTRAP_TOKEN=ADMIN,
        ARC_AUTH_DB_PATH=DB, ARC_RETENTION_DB_PATH=DB, ARC_CONTINUOUS_QUERY_DB_PATH=DB, ARC_STORAGE_LOCAL_PATH=DATA, ARC_BACKUP_LOCAL_PATH=BACKUPS, ARC_DATABASE_TEMP_DIRECTORY=SPILL,
        ARC_DATABASE_MEMORY_LIMIT=A.memory, ARC_DATABASE_THREAD_COUNT=str(A.threads), ARC_COMPACTION_MEMORY_LIMIT=A.compaction_memory or '%dMB' % (int(re.match(r'\d+', A.memory)[0]) * (512 if 'GB' in A.memory else 1) // (1 if 'GB' in A.memory else 2)),
        ARC_COMPACTION_THREADS=str(max(1, A.threads // 2)), ARC_COMPACTION_TEMP_DIRECTORY=JOBS, ARC_COMPACTION_HOURLY_SCHEDULE='* * * * *', ARC_COMPACTION_DAILY_SCHEDULE='* * * * *',
        ARC_COMPACTION_HOURLY_MIN_AGE_HOURS='1', ARC_COMPACTION_DAILY_MIN_AGE_HOURS='1', ARC_COMPACTION_HOURLY_MIN_FILES='2', ARC_COMPACTION_DAILY_MIN_FILES='2', ARC_COMPACTION_DAILY_SKIP_FILE_AGE_CHECK_DAYS='1',
        ARC_WAL_ENABLED='true', ARC_WAL_DIRECTORY=WAL, ARC_WAL_ACK_MODE='durable', ARC_WAL_MAX_SIZE_MB='16', ARC_INGEST_MAX_BUFFERED_BYTES=A.buffered, ARC_INGEST_MAX_BUFFER_AGE_MS='5000' if LONG else '1000',
        ARC_DELETE_ENABLED='true', ARC_RETENTION_ENABLED='true', ARC_SCHEDULER_RETENTION_SCHEDULE='*/2 * * * *' if LONG else '* * * * *', ARC_CONTINUOUS_QUERY_ENABLED='true',
        ARC_MQTT_ENABLED='true', ARC_ENCRYPTION_KEY=base64.b64encode(bytes(range(32))).decode())
    if A.license: e.update(ARC_LICENSE_FILE_PATH=os.path.abspath(A.license), ARC_GOVERNANCE_ENABLED='true', ARC_QUERY_MANAGEMENT_ENABLED='true', ARC_AUDIT_LOG_ENABLED='true', ARC_AUDIT_LOG_INCLUDE_READS='true')
    if cold:
        T = 'ARC_TIERED_STORAGE_'
        e.update({T + 'ENABLED': 'true', T + 'DEFAULT_HOT_MAX_AGE_DAYS': '2', T + 'MIGRATION_SCHEDULE': '* * * * *', T + 'COLD_ENABLED': 'true', T + 'COLD_S3_BUCKET': 'cold', T + 'COLD_S3_PREFIX': 'here', T + 'COLD_S3_USE_SSL': 'false',
            T + 'COLD_S3_ENDPOINT': 'http://127.0.0.1:%d' % cold.port, T + 'COLD_S3_PATH_STYLE': 'true', T + 'COLD_S3_ACCESS_KEY': s3.KEY, T + 'COLD_S3_SECRET_KEY': s3.SECRET})
    if store: e.update(ARC_STORAGE_BACKEND='s3', ARC_STORAGE_S3_BUCKET='endurance', ARC_STORAGE_S3_PREFIX='here', ARC_STORAGE_S3_ENDPOINT='http://127.0.0.1:%d' % store.port, ARC_STORAGE_S3_PATH_STYLE='true', ARC_STORAGE_S3_ACCESS_KEY=s3.KEY, ARC_STORAGE_S3_SECRET_KEY=s3.SECRET)
    return e

def start():
    """Starts the server. How long it took until it was ready."""
    global live, port
    port = free_port(); at = time.time(); live = subprocess.Popen([BIN], cwd=root, env={**settings(), 'MEMORY_PROBE': root, **dict(x.split('=', 1) for x in os.environ.get('SERVER_ENV', '').split())}, stdin=subprocess.DEVNULL, stdout=open(LOG, 'ab'), stderr=subprocess.STDOUT)
    while True:
        assert live.poll() is None, ('the server ended at the start', open(LOG, errors='replace').read()[-1500:])
        assert time.time() < at + 120, 'not ready in 120 s'
        with contextlib.suppress(OSError, http.client.HTTPException):
            c = http.client.HTTPConnection('127.0.0.1', port, timeout=5); c.request('GET', '/ready')
            if c.getresponse().status == 200: assert live.poll() is None, 'another server answers'; return time.time() - at
        time.sleep(0.05)

def finish():
    live.send_signal(signal.SIGTERM); code = live.wait(120); assert code == 0, ('the server ended with', code)

# ---------------------------------------------------------------- rows

# A request is a line here: table, first id, number of rows, time of the first, grp, state, when it was sent and answered. The times of its rows are a
# microsecond apart. state: 1 acknowledged, 0 unknown.
ledger = open(out + '/ledger.csv', 'w', newline=''); rows_out = csv.writer(ledger)
recent, acknowledged = collections.defaultdict(lambda: collections.deque(maxlen=3000)), collections.Counter()
counters = collections.Counter()

# Of each table and day before today: acknowledged rows, the sum of their values, and whether a write got no answer.
by_day = collections.defaultdict(lambda: [0, 0, False])
def value(i): return i * 7919 % 1_000_003
VALUE = 'id * 7919 % 1000003'

def note(table, first, n, t0, grp, state, sent, answered):
    with lock:
        rows_out.writerow((table, first, n, t0, grp, state, '%.6f' % sent, '%.6f' % answered)); acknowledged[table] += n * state
        if table == 'del': in_group[grp] += n * state
        if A.cold and t0 < TODAY:
            d = by_day[table, t0 // DAY]; d[0] += n * state; d[1] += sum(map(value, range(first, first + n))) * state; d[2] |= not state
        recent[table].append((first, n, t0, answered))

def take(table, n):
    with lock: counters[table] += n; return counters[table] - n

clocks, used = collections.Counter(), collections.defaultdict(set)

def now_for(table, n):
    """The time of now for n rows. No other row of the table has one of these times: compaction takes rows with the same tags and time for one."""
    with lock: t0 = max(int(time.time() * 1e6), clocks[table]); clocks[table] = t0 + n; return t0

def when(r, table):
    """The time for a request: None for now, or a second of a day before that nobody has written to for a while."""
    if r.random() < 0.5: return None
    with lock:
        while True:
            second = TODAY // 1_000_000 - (3 + int((time.time() - began) // TURN)) * 86400 + r.randrange(86400)
            if second not in used[table]: used[table].add(second); return second * 1_000_000

def lines(table, first, n, t0, more=''): return '\n'.join('%s id=%di,v=%di%s %d' % (table, i, value(i), more, (t0 + i - first) * 1000) for i in range(first, first + n)).encode()

def pack(x):
    """MessagePack, as far as it is needed here."""
    if isinstance(x, bytes): return x
    if isinstance(x, int): return b'\xd3' + struct.pack('>q', x)
    if isinstance(x, str): b = x.encode(); return b'\xda' + struct.pack('>H', len(b)) + b
    if isinstance(x, list): return b'\xdd' + struct.pack('>I', len(x)) + b''.join(map(pack, x))
    return bytes([0x80 | len(x)]) + b''.join(pack(k) + pack(v) for k, v in x.items())

def line_protocol(table, first, n, t0, zipped=False, database='e', more=''):
    body = lines(table, first, n, t0, more)
    return '/write?db=' + database, {'Content-Encoding': 'gzip'} if zipped else {}, gzip.compress(body, 1) if zipped else body

PAD = 'x' * 400
def columns(table, first, n, t0, pad=False):
    c = {'time': list(range(t0, t0 + n)), 'id': list(range(first, first + n)), 'v': [value(i) for i in range(first, first + n)]}
    if pad: c['pad'] = b'\xdd' + struct.pack('>I', n) + pack(PAD) * n
    else: c['host'] = ['h%d' % (i % 5) for i in range(first, first + n)]
    return '/api/v1/write/msgpack', {'x-arc-database': 'e', 'Content-Type': 'application/msgpack'}, pack({'m': table, 'columns': c} if pad else {'m': table, 'tag_keys': ['host'], 'columns': c})

def table_of_text(table, first, n, t0):
    text = 'time,id,v\n' + ''.join('%d,%d,%d\n' % (t0 + i - first, i, value(i)) for i in range(first, first + n))
    body = '--xx\r\nContent-Disposition: form-data; name="file"; filename="a.csv"\r\n\r\n%s\r\n--xx--\r\n' % text
    return '/api/v1/import/csv?db=e&measurement=%s&time_format=epoch_us' % table, {'Content-Type': 'multipart/form-data; boundary=xx'}, body.encode()

def send(c, make, table, n, t0=None, grp=-1, patient=False, **more):
    """Writes rows until they are acknowledged. A 503 says that nothing was stored, so the same rows come again. Without `t0` the time is that of each try."""
    first, tries = take(table, n), 0
    while True:
        at = t0 if t0 is not None else now_for(table, n)
        path, headers, body = make(table, first, n, at, **more); sent = time.time()
        try: status, text, a = c.raw('POST', path, body, headers)
        except (OSError, http.client.HTTPException) as e: note(table, first, n, at, grp, 0, sent, time.time()); raise AssertionError(('a write got no answer', table, first, repr(e)))
        if status in (200, 204): note(table, first, n, at, grp, 1, sent, time.time()); count('requests_' + table); return first
        if status != 503: note(table, first, n, at, grp, 0, sent, time.time()); raise AssertionError(('a write failed', table, status, text[:400]))
        tries += 1; count('refused_writes' if phase != 'calm' else 'refused_writes_in_the_calm_part'); notes['a write was refused: ' + text[:90].decode(errors='replace')] += 1
        assert patient or tries < 60, ('a write is refused all the time', text[:300])
        # The server asks for more, but this is to keep it full.
        time.sleep(min(float(a.getheader('Retry-After') or 1), 0.2 if patient else 1.0))
        if end_all.is_set(): note(table, first, n, at, grp, 0, sent, time.time()); return first

def write(make, table, each, rows_a_second, **more):
    c, r = Client(), random.Random('%s %s %s' % (A.seed, table, more))
    for _ in every(each, r.random() * each): send(c, make, table, max(1, int(each * rows_a_second * (0.5 + r.random()))), when(r, table), **more)

def write_source():
    """Rows for the continuous queries, each with the time at which it is sent."""
    c = Client()
    for _ in every(0.25, 0): send(c, line_protocol, 'src', 20)

def publish(broker):
    """One MQTT client. A message is an array of rows, and counts when the broker has answered."""
    c, number, r = socket.create_connection(('127.0.0.1', broker.port), 30), 0, random.Random(A.seed)
    c.sendall(frame(0x10, b'\x00\x04MQTT\x04\x02\x00\x00\x00\x03pub')); assert c.recv(4) == b'\x20\x02\x00\x00'
    for _ in every(0.5, 0):
        n = max(1, RATE // 10); first, t0 = take('mqtt', n), when(r, 'mqtt'); t0 = now_for('mqtt', n) if t0 is None else t0; number = number % 65535 + 1; sent = time.time()
        body = b'\xdd' + struct.pack('>I', n) + b''.join(pack({'m': 'mqtt', 't': t0 + i - first, 'fields': {'id': i, 'v': value(i)}}) for i in range(first, first + n))
        c.sendall(frame(0x32, b'\x00\x04rows' + struct.pack('>H', number) + body))
        answer = b''
        while len(answer) < 4: more = c.recv(4 - len(answer)); assert more, 'the broker has gone'; answer += more
        assert answer == b'\x40\x02' + struct.pack('>H', number), answer
        note('mqtt', first, n, t0, -1, 1, sent, time.time()); count('messages')
    c.close()

# ---------------------------------------------------------------- what else goes on

deleted, dropped, backups, removed, in_group = {}, [], [], collections.Counter(), collections.Counter()

def write_and_delete():
    """Groups of rows, one after another. Every second one is deleted once the next has begun."""
    c, length, group, todo, last = Client(), 20 if LONG else 5, 0, [], time.time()
    for _ in every(1, 0):
        if time.time() - last > length: group, last = group + 1, time.time(); todo += [group - 1] * (group % 2)
        send(c, line_protocol, 'del', 20, grp=group, more=',grp=%di' % group)
        if todo and erase(c, todo[0]): todo.pop(0)
    while todo and not end_all.is_set():
        if erase(c, todo[0]): todo.pop(0)
        else: time.sleep(1)

def erase(c, group):
    """One try. Rows of a file that is in use stay for the next."""
    status, r = c.ask('POST', '/api/v1/delete', {'database': 'e', 'measurement': 'del', 'where': 'grp = %d' % group, 'confirm': True}, ok=(200, 207, 503))
    removed[group] += r.get('deleted_count', 0)
    if status == 207: count('files_left_by_deletes', len(r.get('failed_files') or [0]))
    if status != 200: count('deletes_put_off'); return False
    at = time.time(); left = c.surely('SELECT count(*) FROM e.del WHERE grp = %d' % group)[0][0]
    assert left == 0, ('rows are there after their delete', group, left, r)
    assert removed[group] == in_group[group], ('a delete says that it removed another number of rows', group, removed[group], in_group[group])
    deleted[group] = at; count('deletes'); return True

def make_and_drop():
    c, number = Client(), 0
    for _ in every(60 if LONG else 15, 3):
        number += 1; name = 'drop_%d' % number
        for t in ('a', 'b'): path, headers, body = line_protocol(t, 0, 200, int(time.time() * 1e6), database=name); status, text, _ = c.raw('POST', path, body, headers); assert status == 204, (status, text)
        if number % 2: c.ask('POST', '/api/v1/write/line-protocol/flush')
        for _ in range(60):
            status, r = c.ask('DELETE', '/api/v1/databases/%s?confirm=true' % name, ok=(200, 409, 500, 503))
            if status == 200: break
            count('drops_put_off'); time.sleep(1)
        assert status == 200, (name, r); dropped.append(name); count('drops')
        assert name not in json.dumps(c.ask('GET', '/api/v1/databases')), name

def write_old():
    """Rows that retention has to remove, and others in the same table that it has to keep."""
    c = Client()
    for _ in every(5, 0):
        now = int(time.time() * 1e6)
        for table, t0 in (('old', now - 40 * DAY), ('kept', now)): send(c, lambda _, first, n, at: line_protocol('m', first, n, at, database='old', more=',old=%s' % str(table == 'old').lower()), table, 50, t0)

def retain(c, id):
    """By hand, until no file is left for the next run."""
    for _ in range(90):
        status, r = c.ask('POST', '/api/v1/retention/%d/execute' % id, {'confirm': True}, ok=(200, 409, 503))
        if status == 200 and not r.get('skipped_reason'): return
        time.sleep(1)
    raise AssertionError(('retention does not end', r))

def by_hand(policy, queries):
    """What needs a license to run by itself."""
    c = Client()
    for _ in every(10, 5):
        c.ask('POST', '/api/v1/retention/%d/execute' % policy, {'confirm': True}, ok=(200, 409, 503))
        for q in queries:
            if c.ask('POST', '/api/v1/continuous_queries/%d/execute' % q, {}, ok=(200, 400, 409, 503))[0] == 503: count('queries_put_off_by_hand')

def watch_queries(queries):
    """Keeps the windows, because the history shows only the last ones."""
    c = Client()
    for _ in every(20, 5, seen_all): see_windows(c, queries)

windows = {}
def see_windows(c, queries):
    for q in queries:
        for x in c.ask('GET', '/api/v1/continuous_queries/%d/executions?limit=100' % q)['executions']:
            if x['status'] == 'completed': windows[q, x['start_time'], x['end_time']] = x.get('records_written')

# ---------------------------------------------------------------- cold storage

def entries(data):
    """What the lists of a data directory say: for each table its files and the objects to delete."""
    top, out = data + '/_arc_tiering/files', {}
    for d, _, fs in os.walk(top):
        for f in fs:
            if f.endswith('.json'):
                with open(os.path.join(d, f)) as x: out[os.path.relpath(os.path.join(d, f), top)[:-5]] = json.load(x)
    return out

def object_of(table, e): return '%s/%s-%s.parquet' % (table, e['key'][:-len('.parquet')], e['tag'])

def files_of(table):
    """The entries of one table. Its list can go at any time, with its database."""
    try:
        with open('%s/_arc_tiering/files/%s.json' % (DATA, table)) as f: return json.load(f)['files']
    except FileNotFoundError: return []

def moved(table, day):
    """Whether all files of this day are only in the cold store."""
    at = time.strftime('%Y/%m/%d', time.gmtime(day * 86400)); there = [e for e in files_of(table) if e['key'].startswith(at + '/')]
    return bool(there) and all(e['state'] == 'cold' for e in there) and not glob_any('%s/%s/%s/**/*.parquet' % (DATA, table, at))

def push(c):
    """Starts by hand what the schedules do each minute, in a short run."""
    if LONG: return
    c.ask('POST', '/api/v1/compaction/trigger?wait=5s&tier=daily', {}, ok=(200, 202, 409, 503)); c.ask('POST', '/api/v1/tiering/migrate', {}, ok=(200, 409, 503))

def in_rounds():
    """Rows that have to be reached in the cold store: by deletes, by retention and by the deletion of their database. Two files for each day, because one alone is not merged, and only merged files move."""
    # A backup can hold files for minutes.
    c, i, patience = Client(), 0, 600 if LONG else 90
    for _ in every(60 if LONG else 2, 5):
        i += 1; today = TODAY // DAY; name = 'drop_cold_%d' % i; days = {'e/cdel': today - 100 - i, 'oldc/m': today - 40 - i, name + '/t': today - 10}; kept_on = today - 5 - i % 20
        def put(table, where, database, day, more=''):
            for hour in (2, 3): send(c, lambda _, first, n, at: line_protocol(where, first, n, at, database=database, more=more), table, 40, day * DAY + (hour * 3600 + i) * 1_000_000, grp=i)
        # Both halves of a round are in the same file.
        def halves(_, first, n, at): return '/write?db=e', {}, '\n'.join('cdel id=%di,v=%di,grp=%di,half=%di %d' % (x, value(x), i, x % 2, (at + x - first) * 1000) for x in range(first, first + n)).encode()
        for hour in (2, 3): send(c, halves, 'cdel', 40, days['e/cdel'] * DAY + hour * 3_600_000_000, grp=i)
        put('cold_old', 'm', 'oldc', days['oldc/m'], ',old=true'); put('cold_kept', 'm', 'oldc', kept_on, ',old=false'); put('cold_dropped', 't', name, days[name + '/t'])
        until('a flush', lambda: c.ask('POST', '/api/v1/write/line-protocol/flush', ok=(200, 500, 503))[0] == 200, 60)
        end = time.time() + (1500 if LONG else 240)
        while not all(moved(t, d) for t, d in [*days.items(), ('oldc/m', kept_on)]):
            if end_all.is_set(): return
            assert time.time() < end, ('files do not move', {t: [(e['key'], e['state'], e.get('refused')) for e in files_of(t)][-4:] for t in days}); push(c); time.sleep(5 if LONG else 1)
        # A table without any file gives no row at all.
        group = lambda: (c.surely('SELECT count(*), count(DISTINCT id) FROM e.cdel WHERE grp = %d' % i) or [[0, 0]])[0]
        assert group() == [80, 80], ('rows are missing after their move', i, group())
        def erase_cold(where):
            for _ in range(patience):
                status, r = c.ask('POST', '/api/v1/delete', {'database': 'e', 'measurement': 'cdel', 'where': where, 'confirm': True}, ok=(200, 207, 503))
                if status != 503: return status, r
                count('cold_deletes_put_off'); time.sleep(1)
            raise AssertionError('a delete is refused all the time')
        # Half of a file cannot go, and the answer says so.
        status, r = erase_cold('grp = %d AND half = 1' % i); assert status == 207 and r.get('cold_rows_not_deleted') == 40 and not r.get('deleted_count') and group() == [80, 80], (status, r, group())
        status, r = erase_cold('grp = %d' % i); assert status == 200 and r['deleted_count'] == 80 and r.get('cold_deleted_files') and group() == [0, 0], (status, r, group()); count('deletes_in_cold_storage')
        policy = c.ask('POST', '/api/v1/retention', {'name': 'cold %d' % i, 'database': 'oldc', 'retention_days': 30, 'buffer_days': 0, 'is_active': True})['id']
        def over():
            status, r = c.ask('POST', '/api/v1/retention/%d/execute' % policy, {'confirm': True}, ok=(200, 409, 500, 503)); done['rows_by_retention_in_cold_storage'] += r.get('cold_rows_deleted', 0)
            return status == 200 and c.surely('SELECT count(*) FROM oldc.m WHERE old')[0][0] == 0
        until('retention in cold storage', over, patience); c.ask('DELETE', '/api/v1/retention/%d' % policy)
        left = c.surely('SELECT count(*), count(DISTINCT id) FROM oldc.m')[0]; assert left == [80 * i, 80 * i], ('retention took other rows', left, i)
        until('the deletion of a database', lambda: c.ask('DELETE', '/api/v1/databases/%s?confirm=true' % name, ok=(200, 409, 500, 503))[0] == 200, patience)
        assert name not in json.dumps(c.ask('GET', '/api/v1/databases')), name; dropped.append(name); count('cold_rounds')

def read_days(token):
    """Whole days that nobody writes to any more. They move while this asks."""
    c, r = Client(token), random.Random(A.seed)
    for _ in every(3 if LONG else 0.5, 5):
        # A write that took its day long ago can still be on its way.
        over = int((time.time() - began - SEEN - 15) // TURN)
        if over < 1: continue
        table, day = r.choice(['lp', 'mp', 'csv']), TODAY // DAY - 3 - r.randrange(over)
        with lock: n, total, unsure = by_day[table, day]
        if unsure or not n: continue
        sent = time.time(); was = moved('e/' + table, day)
        got = c.rows("SELECT count(*), count(DISTINCT id), CAST(sum(v) AS BIGINT) FROM %s WHERE time >= TIMESTAMP '%s' AND time < TIMESTAMP '%s'" % (TABLES[table], stamp(day * DAY), stamp((day + 1) * DAY)))
        if got is None: put_off('days', sent); continue
        assert got[0] == [n, n, total], ('a day has other rows', table, day, 'in the cold store before' if was else 'not moved before', got[0], [n, n, total])
        count('queries_of_cold_days' if was else 'queries_of_days'); good['days'] = time.time()

def cold_objects():
    b = s3.Bucket.__new__(s3.Bucket); b.store, b.name, b.prefix = cold, 'cold', 'here'
    return {k.removeprefix('here/') for k in b.list()}

def all_moved(c):
    """What can move has moved, and nothing is left to delete. Afterwards the lists and the store say the same."""
    said = collections.deque(maxlen=1)
    def over():
        status, r = c.ask('POST', '/api/v1/tiering/migrate', {}, ok=(200, 409, 503)); lists = entries(DATA).values()
        said.append((status, r)); return status == 200 and not r.get('migrated') and r.get('status') == 'completed' and all(e['state'] == 'cold' and not os.path.exists('%s/%s/%s' % (DATA, t, e['key'])) for t, l in entries(DATA).items() for e in l['files']) and not any(l.get('drop') for l in lists)
    try: until('all moves are over', over, 1800 if LONG else 240)
    except AssertionError as e: raise AssertionError((e.args, said))
    named = {object_of(t, e) for t, l in entries(DATA).items() for e in l['files']}; there = {k for k in cold_objects() if not k.startswith('_arc_tiering/')}
    if named != there: wrong('the lists and the cold store differ: missing', sorted(named - there)[:4], 'not in a list', sorted(there - named)[:4])
    done['files_moved'] = len(named)

def together(data, to):
    """The files of a data directory that count, and the objects that its lists name, in one directory."""
    lists = entries(data); elsewhere = {'%s/%s' % (t, e['key']) for t, l in lists.items() for e in l['files'] if e['state'] != 'copying'}
    for d, ds, fs in os.walk(data):
        if d == data: ds[:] = [x for x in ds if not x.startswith('_')]
        for f in fs:
            key = os.path.relpath(os.path.join(d, f), data)
            if f.endswith('.parquet') and key not in elsewhere: os.makedirs(os.path.dirname('%s/%s' % (to, key)), exist_ok=True); os.link(os.path.join(d, f), '%s/%s' % (to, key))
    for t, l in lists.items():
        for e in l['files']:
            if e['state'] != 'cold': continue
            name = object_of(t, e); status, body, _ = cold.call('GET', '/cold/here/' + name); assert status == 200 and len(body) == e['size'], ('an object that a list names', name, status)
            os.makedirs(os.path.dirname('%s/%s' % (to, name)), exist_ok=True)
            with open('%s/%s' % (to, name), 'wb') as f: f.write(body)
    return to

# By backup, the objects of some tables that counted when it had ended.
cold_then = {}
last_backup = False
def back_up():
    global last_backup
    c = Client()
    # It takes 18 to 35 ms for each file, and a run of hours has ten thousands of them. There has to be time without a backup, too. In the first minutes
    # of an hour compaction has the files that a backup waits for.
    for _ in every(900 if A.minutes >= 180 else 300 if LONG else 20, 420 if A.minutes >= 180 else 60 if LONG else 15):
        at = time.time(); status, r = c.ask('POST', '/api/v1/backup', {}, ok=(202, 503, 0))
        if status != 202: notes['a backup was refused: %s' % r] += 1; continue
        while (s := c.ask('GET', '/api/v1/backup/status'))['status'] == 'running': assert time.time() < at + 3600, s; time.sleep(0.5)
        last_backup = s['status'] == 'completed'
        if not last_backup:
            count('backups_failed'); notes['a backup failed: ' + str(s.get('error'))[:200]] += 1
            assert 'did not end in time' in s.get('error', ''), s
            continue
        backups.append((at, s['backup_id'], s)); count('backups')
        if cold: cold_then[s['backup_id']] = {object_of('e/' + t, e) for t in ('lp', 'mp', 'csv', 'src') for e in files_of('e/' + t) if e['state'] == 'cold'}
        for _, id, _ in backups[:-2]:
            if os.path.exists(BACKUPS + '/' + id): c.close(); c.ask('DELETE', '/api/v1/backup/' + id, timeout=900)

good = {}
def put_off(kind, sent):
    """A query may be refused while files change, but not all the time."""
    count('queries_put_off'); assert time.time() - good.setdefault(kind, sent) < 120, ('no query is answered any more', kind)

TABLES = {'lp': 'e.lp', 'mp': 'e.mp', 'csv': 'e.csv', 'mqtt': 'e.mqtt', 'src': 'e.src'}

def read_recent(token):
    """Rows that were acknowledged before, in each format of an answer."""
    c, r, n = Client(token), random.Random(A.seed), 0
    for _ in every(0.5 if LONG else 1, 2):
        table = r.choice([t for t in TABLES if t != 'mqtt']); n += 1
        with lock: old = [x for x in recent[table] if x[3] < time.time() - SEEN]
        if not old: continue
        first, rows, t0, answered = r.choice(old)
        sql = "SELECT count(*) AS n, count(DISTINCT id) AS ids, CAST(sum(v) AS BIGINT) AS v FROM %s WHERE id >= %d AND id < %d AND time >= TIMESTAMP '%s' AND time < TIMESTAMP '%s'" % (TABLES[table], first, first + rows, stamp(t0), stamp(t0 + rows))
        want = [rows, rows, sum(value(i) for i in range(first, first + rows))]
        kind = ('', '/msgpack', '/arrow')[n % 3]
        sent = time.time(); status, body, a = c.raw('POST', '/api/v1/query' + kind, json.dumps({'sql': sql}).encode(), {'Content-Type': 'application/json'})
        if status == 503: put_off('recent', sent); continue
        assert status == 200, (sql, status, body[:400])
        if kind == '/arrow': got = [int(x) for batch in formats.arrow_stream(body)['batches'] for column in batch['columns'] for x in column]
        elif kind: got = [x[0] for x in formats.mp_spans(body)[0]['data']]
        else: got = json.loads(body)['data'][0]
        assert got == want, ('acknowledged rows are missing or there twice', table, sql, 'got', got, 'want', want, 'acknowledged %.1f s ago' % (time.time() - answered))
        count('queries' + kind.replace('/', '_')); good['recent'] = time.time()

def read_last(token):
    """All rows of the last minutes, which are about as many at any time. The whole tables are counted at the end: to do it all the time would take more and more memory."""
    c, span = Client(token), (300 if LONG else 40) * 1_000_000
    for i, _ in enumerate(every(20 if LONG else 7, 5)):
        table = list(TABLES)[i % len(TABLES)]; sent = time.time(); end = int(sent * 1e6); start = end - span
        with lock: least = sum(n for _, n, t0, answered in recent[table] if answered < sent - SEEN and t0 >= start and t0 + n <= end)
        if (r := c.rows("SELECT count(*), count(DISTINCT id) FROM %s WHERE time >= TIMESTAMP '%s' AND time < TIMESTAMP '%s'" % (TABLES[table], stamp(start), stamp(end)))) is None: put_off('last_minutes', sent); continue
        n, ids = r[0]; assert n == ids and n >= least, ('rows of the last minutes are there twice or missing', table, n, ids, 'at least', least)
        count('last_minutes'); good['last_minutes'] = time.time()

def read_limited(token):
    """Asks more often than it may, for more rows than it may have."""
    c, good = Client(token), collections.deque()
    for _ in every(0.7, 3):
        sent = time.time(); status, r = c.ask('POST', '/api/v1/query', {'sql': 'SELECT id FROM e.src LIMIT 50'}, ok=(200, 429, 503))
        if status == 429: count('queries_over_the_limit'); continue
        if status == 503: continue
        good.append((sent, time.time())); assert len(r['data']) == 10 and r.get('rows_capped'), ('more rows than the limit', len(r['data']), r.get('rows_capped'))
        # The server counts by the second.
        while good[-1][1] - good[0][0] > 58: good.popleft()
        assert len(good) <= 30, ('more queries in a minute than the limit', len(good)); count('queries_within_the_limit')

def stamp(us): return time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime(us // 1_000_000)) + '.%06d' % (us % 1_000_000)

# ---------------------------------------------------------------- samples

def sizes(pid):
    """Memory, open files and threads. On macOS the memory with what is compressed, which `ps` leaves out."""
    if sys.platform != 'darwin':
        s = open('/proc/%d/status' % pid).read(); get = lambda k: int((re.search(k + r':\s*(\d+)', s) or [0, 0])[1])
        return (get('VmRSS') + get('VmSwap')) * 1024, len(os.listdir('/proc/%d/fd' % pid)), get('Threads')
    lib = ctypes.CDLL('/usr/lib/libproc.dylib'); usage, task = (ctypes.c_uint64 * 40)(), (ctypes.c_uint32 * 24)()
    if lib.proc_pid_rusage(pid, 2, usage) or lib.proc_pidinfo(pid, 4, 0, task, 96) != 96: raise ProcessLookupError(pid)
    room = ctypes.create_string_buffer(8 * 20000)
    return usage[9], lib.proc_pidinfo(pid, 1, 0, room, len(room)) // 8, task[21]

def weight(path):
    """Bytes and files below it, without the second names that a backup gives to files while it copies. Files come and go meanwhile."""
    size = files = 0
    for d, dirs, names in os.walk(path):
        if '_backup_links' in dirs: dirs.remove('_backup_links')
        for name in names:
            with contextlib.suppress(OSError): size += os.stat(os.path.join(d, name)).st_size; files += 1
    return size, files

def file_size(path): return os.path.getsize(path) if os.path.exists(path) else 0

def sample(broker):
    fields, taken, f, names = None, 0, open(out + '/samples.csv', 'w', newline=''), {'WAL': WAL, 'spill': SPILL, 'jobs': JOBS, 'backups': BACKUPS}
    c = Client()
    for _ in every(10 if LONG else 2, 1, end_all):
        s = {'at': round(time.time() - began, 1), 'phase': phase, 'rows': sum(acknowledged.values())}
        s['memory'], s['files_open'], s['threads'] = sizes(live.pid)
        children = [int(x.split()[0]) for x in subprocess.run(['ps', '-axo', 'pid=,ppid='], capture_output=True, text=True).stdout.splitlines() if x.split()[1] == str(live.pid)]
        s['children'], s['children_memory'] = len(children), 0
        for pid in children:
            with contextlib.suppress(OSError): s['children_memory'] += sizes(pid)[0]
        for name, path in names.items(): s[name.lower()], s[name.lower() + '_files'] = weight(path)
        s['data'], s['data_files'] = weight(store.dir if store else DATA)
        s['cold'], s['cold_files'] = weight(cold.dir) if cold else (0, 0); s['cold_lists'], _ = weight(DATA + '/_arc_tiering')
        s['arc_db'], s['arc_db_wal'], s['log'] = file_size(DB), file_size(DB + '-wal'), file_size(LOG)
        s['broker_memory'] = sizes(broker.p.pid)[0]; s['store_memory'] = sizes((store or cold).proc.pid)[0] if store or cold else 0
        text = c.raw('GET', '/metrics')[1].decode()
        for name in ('arc_buffer_memory_pressure', 'arc_buffer_bytes_buffered', 'arc_buffer_records_buffered_total', 'arc_buffer_records_written_total'): s[name] = float((re.search('^%s (.*)$' % name, text, re.M) or [0, 0])[1])
        if fields is None: fields = csv.DictWriter(f, list(s)); fields.writeheader()
        fields.writerow(s); f.flush(); (samples if phase == 'calm' else flood_samples).append(s); taken += 1
        if shutil.disk_usage(root).free < LEAST_FREE: wrong('less than %d GB of disk are free' % (LEAST_FREE >> 30))
        if live.poll() is not None: wrong('the server ended by itself with', live.returncode)
        if taken % (30 if LONG else 10) == 0:
            print('%6.1f min  %d rows  %s  %d files open  %d threads  data %s in %d files  %s' % (s['at'] / 60, s['rows'], show(s['memory'], 'memory'), s['files_open'], s['threads'], show(s['data'], ''), s['data_files'], dict(done)), flush=True)

def rss():
    v = dict(re.findall(r'^(Rss|Anonymous|LazyFree):\s+(\d+) kB', open('/proc/%d/smaps_rollup' % live.pid).read(), re.M)); return {k: int(n) // 1024 for k, n in v.items()}

def maps():
    """Anonymous mappings: how many, and the resident MB, by the size of the mapping. And the largest."""
    groups, large = {}, []
    for b in re.split(r'(?m)^(?=[0-9a-f]+-[0-9a-f]+ )', open('/proc/%d/smaps' % live.pid).read())[1:]:
        head = b.split('\n', 1)[0].split(); name = head[5] if len(head) > 5 else ''
        v = {k: int(n) for k, n in re.findall(r'^(Size|Anonymous):\s+(\d+) kB', b, re.M)}
        if not v['Anonymous']: continue
        size = v['Size']; g = name if name.startswith('[') else 'file' if name else next((t for t, n in (('under 1 MB', 1024), ('under 4 MB', 4096), ('under 16 MB', 16384), ('under 64 MB', 65536)) if size < n), '64 MB and more')
        n, r = groups.get(g, (0, 0)); groups[g] = (n + 1, r + v['Anonymous']); large.append((v['Anonymous'] // 1024, size // 1024, head[0][:-4], name))
    return {g: (n, r // 1024) for g, (n, r) in groups.items()}, sorted(large, reverse=True)[:12]

def say(word):
    path = '%s/%d' % (root, live.pid); open(path + '.new', 'w').write(word); os.rename(path + '.new', path + '.ask'); end = time.time() + 60
    while not os.path.exists(path + '.answer'):
        if time.time() > end: return 'no answer'
        time.sleep(0.05)
    text = open(path + '.answer').read(); os.unlink(path + '.answer'); return text

def probe(c, name, trim=False):
    """Only for an experiment: who has the memory. glibc's heaps, DuckDB's allocator, and DuckDB's own account."""
    if sys.platform != 'linux': return
    status, r = c.ask('GET', '/api/v1/debug/duckdb-memory', ok=(200, 500, 504)); before = rss(); said = say('stats'); end = said[said.rfind('</heap>'):]
    n = {t: int(z) for t, z in re.findall(r'<total type="(\w+)" count="\d+" size="(\d+)"', end)}; n.update({'system ' + t: int(z) for t, z in re.findall(r'<system type="(\w+)" size="(\d+)"', end)})
    groups, large = maps()
    pieces = {'under 4 KB': 0, 'under 64 KB': 0, 'under 1 MB': 0, '1 MB and more': 0}
    for to, total in re.findall(r'<(?:size|unsorted) from="\d+" to="(\d+)" total="(\d+)"', said[:said.rfind('</heap>')]):
        pieces[next((k for k, n in (('under 4 KB', 4096), ('under 64 KB', 65536), ('under 1 MB', 1 << 20)) if int(to) < n), '1 MB and more')] += int(total)
    line = dict(pieces={k: v >> 20 for k, v in pieces.items()}, name=name, at=int(time.time() - began), rss=before, heaps=said.count('<heap '), glibc={k: v >> 20 for k, v in n.items()}, duckdb_allocator={k: int(v) for k, v in re.findall(r'^JE (\w+) (-?\d+)', said, re.M)},
        duckdb={t['tag']: t['memory_bytes'] >> 20 for t in r['by_tag'] if t['memory_bytes'] >> 20} if status == 200 else status, mappings=groups, largest=large)
    if trim:
        line['trim'] = say('trim').strip(); line['after malloc_trim'] = rss(); line['purge'] = say('purge').strip(); time.sleep(1); line["after the purge of DuckDB's allocator"] = rss()
    print('PROBE', json.dumps(line), flush=True)
    with open(out + '/memory.txt', 'a') as f: f.write('PROBE ' + json.dumps(line) + '\n')

def look_into_memory():
    """What the memory consists of, for whoever has to find out why it grows: DuckDB's own account, which clients may
    only read from a server that was built for that (`duckdb_memory` in pkg/arc_sql/parsed.blood), and the map of the process from macOS."""
    c = Client()
    for i, _ in enumerate(every(300 if LONG else 30, 300 if LONG else 20)):
        at = int(time.time() - began)
        if i % 2 == 0: probe(c, 'calm')
        status, r = c.ask('POST', '/api/v1/query', {'sql': 'SELECT tag, memory_usage_bytes, temporary_storage_bytes FROM duckdb_memory()'}, ok=(200, 400, 403, 429, 500, 503))
        with open(out + '/memory.txt', 'a') as f:
            f.write('==== after %d s\nDuckDB: %s %s\n' % (at, status, json.dumps(r)[:4000])); f.flush()
            if sys.platform == 'linux':
                with contextlib.suppress(OSError): f.write(open('/proc/%d/smaps_rollup' % live.pid).read())
            # It stops the process for a moment.
            if sys.platform == 'darwin' and i % 6 == 0:
                with contextlib.suppress(subprocess.TimeoutExpired): subprocess.run(['vmmap', '--summary', str(live.pid)], stdout=f, stderr=subprocess.STDOUT, timeout=60)

# ---------------------------------------------------------------- the log

# What a server without a fault says in such a run: the text, how often at most, and why. Without a number it may come as often as it likes.
# The server starts twice.
EXPECTED = [
    ('^Startup tier scan was cancelled because the server is shutting down', lambda: 2 if A.cold else 0, 'the last start of the run is stopped soon'),
    ('^Files in cold storage are not in the backup$', lambda: done['backups'] + done['backups_failed'] if A.cold else 0, 'the check of the backup takes them from the store'),
    ('^tiered_storage.enabled is on, but this port of Arc does not have that feature yet', lambda: 2 if A.cold else 0, 'a normal build moves nothing yet, and this one does'),
    ('^Enterprise license not configured', lambda: 0 if A.license else 2, 'a run without one'),
    ('^Query rejected: rate limit exceeded$', lambda: done['queries_over_the_limit'], 'one client asks too often, and counts its refusals'),
    ('^Query result reached the governance row cap', lambda: done['queries_within_the_limit'], 'the same client asks for too many rows'),
    ('^Scheduled compaction skipped', None, 'the one before is still running; both tiers begin each minute'),
    ('^The rest of this database waits for a later compaction cycle', None, 'its write-ahead log is not done yet'),
    ('^The old files of a finished job stay in storage, because the write-ahead log', None, 'the same, after a job; the end of the run waits for them'),
    ('^Retention leaves old files that are in use for its next run', None, 'compaction has them; the end of the run checks that they go'),
    ('^Retention tick skipped', None, 'the run before is not over'),
    ('^Backup failed$', lambda: done['backups_failed'], 'it did not get its moment in time, and another follows'),
    ('^Cannot delete rows of a file; it is unchanged$', lambda: done['files_left_by_deletes'], 'the answer says so, and the delete comes again'),
    ('^Continuous query (run skipped; the next run covers the window|execution failed)', lambda: done['queries_put_off_by_hand'], 'started by hand, and the answer was a 503'),
    ('^Scheduled CQ put off', None, 'the next run covers the window, and the end of the run checks that it did'),
]

# The server's log shortens it: "connect: 127.0.0.1:56399: Can'...'".
NO_PORT = r"connect: \S+: Can('|not assign|n?\.\.\.)"
STOPPED = 'a compaction cycle that a stop cut off'

# The same, for the part at full speed and what follows.
AT_FULL_SPEED = '^(Ingest buffers are using a large share|Rows waiting to be flushed are near|The queue of the write-ahead log is full|Writes are refused: rows waiting)'

def read_log():
    """Warnings and errors that nobody expects, and how often each expected one came. Each answer with an error that the server logged has to be one that a client here got."""
    strange, seen, answers, first = collections.Counter(), collections.Counter(), collections.Counter(), {}
    for line in open(LOG, errors='replace'):
        # The notice about the first token is for people.
        if not line.strip() or line.startswith('\x1b[96m'): continue
        try: x = json.loads(line)
        except ValueError: strange['no JSON: ' + line.strip()[:300]] += 1; continue
        text = x.get('message', '')
        if text == 'Compacted files' and x.get('repeated_rows'): strange['compaction dropped rows that were there twice: ' + line.strip()[:400]] += 1
        if 'dropped' in text.lower() and 'log' in text.lower(): strange[line.strip()[:300]] += 1
        if x.get('level') not in ('warn', 'error', 'fatal', 'panic'): continue
        if re.search(AT_FULL_SPEED, text) and datetime.datetime.fromisoformat(x['time'].replace('Z', '+00:00')).timestamp() >= flood_began - 1: seen['at full speed: ' + text[:60]] += 1; continue
        # A stop can come in the second in which a cycle begins. The next start, or the check of every row, sees what it left.
        if text == 'Compaction cycle finished' and x.get('status') == 'stopped' and 'the server is shutting down' in x.get('error', ''): seen[STOPPED] += 1; continue
        # At full speed the server and its clients can use up the ports of the machine. A later cycle does the work, and the end of the run needs one that completes.
        if text == 'Compaction cycle finished' and re.search(NO_PORT, x.get('error', '')) and datetime.datetime.fromisoformat(x['time'].replace('Z', '+00:00')).timestamp() >= flood_began: seen[NO_PORT] += 1; continue
        if text == 'HTTP request error': answers[x['method'], x['path'], x['status']] += 1; continue
        for pattern, _, _ in EXPECTED:
            if re.search(pattern, text): seen[pattern] += 1; break
        # One line for each text, with the other fields of its first.
        else: strange[first.setdefault((x['level'], text), '%s: %s %s' % (x['level'], text, {k: str(v)[:160] for k, v in x.items() if k not in ('level', 'time', 'message')}))] += 1
    for pattern, most, _ in EXPECTED:
        if most and seen[pattern] > most(): strange['%d times, and not at most %d: %s' % (seen[pattern], most(), pattern)] += 1
    if seen[STOPPED] > 2: strange['%d cycles were cut off by a stop, and there are two stops' % seen[STOPPED]] += 1
    for key, n in answers.items():
        if n > errors[key]: strange['an answer that no client here got: %s, %d times and not %d' % (key, n, errors[key])] += 1
    return strange, seen

# ---------------------------------------------------------------- the end

def duck(sql, *, one=False):
    a = subprocess.run([DUCKDB, '-json', '-c', "SET TimeZone='UTC'; SET memory_limit='4GB'; SET temp_directory='%s/check'; %s" % (root, sql)], capture_output=True, text=True, timeout=3600)
    assert a.returncode == 0, (a.stderr[:800], sql[:400]); r = json.loads(a.stdout or '[]'); return r[0] if one else r

LEDGER = "(SELECT * FROM read_csv('%s/ledger.csv', header=false, columns={'t':'VARCHAR','first':'BIGINT','n':'BIGINT','t0':'BIGINT','grp':'BIGINT','state':'BIGINT','sent':'DOUBLE','answered':'DOUBLE'}))" % out

def compare(what, files, table, which='true', known='true', columns='id, v', also=None):
    """The rows of the files against the requests: `which` have to be there, and `known` may be. A row that is only in `also` is not missing."""
    if not glob_any(files): return wrong(what, 'has no file')
    r = duck("""CREATE TEMP TABLE have AS SELECT %(columns)s, epoch_us(time) AS t FROM read_parquet('%(files)s', union_by_name=true);
        CREATE TEMP TABLE sent AS SELECT unnest(range(first, first + n)) AS id, t0, first, state, (%(which)s) AS must FROM %(ledger)s WHERE t = '%(table)s' AND (%(known)s);
        CREATE TEMP TABLE found AS SELECT id FROM have %(also)s;
        SELECT (SELECT count(*) FROM have) AS n, (SELECT count(*) FROM sent WHERE must AND state = 1) AS expected, (SELECT count(*) - count(DISTINCT id) FROM have) AS twice,
            (SELECT count(*) FROM sent ANTI JOIN found USING (id) WHERE must AND state = 1) AS missing, (SELECT min(id) FROM sent ANTI JOIN found USING (id) WHERE must AND state = 1) AS first_missing,
            (SELECT count(*) FROM have ANTI JOIN sent USING (id)) AS unknown, (SELECT min(id) FROM have ANTI JOIN sent USING (id)) AS first_unknown,
            (SELECT count(*) FROM have JOIN sent USING (id) WHERE t IS DISTINCT FROM t0 + id - first OR v IS DISTINCT FROM %(value)s) AS changed""" % dict(also="UNION SELECT id FROM read_parquet('%s', union_by_name=true)" % also if also and glob_any(also) else '', columns=columns, files=files, table=table, which=which, known=known, value=VALUE, ledger=LEDGER), one=True)
    checks[what] = r
    if r['twice'] or r['missing'] or r['unknown'] or r['changed']: wrong(what, r)

def glob_any(files):
    import glob
    return any(True for _ in glob.iglob(files, recursive=True))

checks = {}

def check_rows(where):
    """Every row of every table in the files."""
    for table in ('lp', 'mp', 'csv', 'mqtt', 'src'): compare(table, '%s/e/%s/**/*.parquet' % (where, table), table)
    gone = ', '.join(map(str, deleted)) or 'NULL'
    compare('del', where + '/e/del/**/*.parquet', 'del', 'grp NOT IN (%s)' % gone if deleted else 'true', 'grp NOT IN (%s)' % gone if deleted else 'true')
    compare('kept', where + '/old/m/**/*.parquet', 'kept')
    if cold:
        compare('kept in cold storage', where + '/oldc/m/**/*.parquet', 'cold_kept')
        if glob_any(where + '/e/cdel/**/*.parquet'): wrong('a file is there whose rows were all deleted in cold storage')
    if A.flood: compare('flood', where + '/e/flood/**/*.parquet', 'flood')
    assert not [d for d in os.listdir(where) if d.startswith('drop_')], 'a deleted database is there'

def check_queries(where, copied, per_minute):
    """The output has each row that was acknowledged before its window ended. One that was answered later can be left out, and is counted."""
    for name, q in (('copied', copied), ('per_min', per_minute)):
        mine = sorted((a, b) for (x, a, b) in windows if x == q)
        assert mine, 'the query never ran'
        for (_, b), (a, _) in zip(mine, mine[1:]): assert a == b, ('windows with a gap', name, b, a)
        values = ', '.join("(epoch_us(TIMESTAMPTZ '%s'), epoch_us(TIMESTAMPTZ '%s'))" % w for w in mine)
        due = "CREATE TEMP TABLE w(a, b) AS VALUES %s; CREATE TEMP TABLE due AS SELECT id, t, answered, b FROM (SELECT unnest(range(first, first + n)) AS id, t0, first, answered, t0 + id - first AS t FROM %s WHERE t = 'src' AND state = 1) s JOIN w ON s.t >= a AND s.t < b;" % (values, LEDGER)
        files = "read_parquet('%s/e/%s/**/*.parquet', union_by_name=true)" % (where, name)
        if name == 'copied':
            r = duck(due + "CREATE TEMP TABLE have AS SELECT id, v, epoch_us(time) AS t FROM %s; SELECT (SELECT count(*) FROM due) AS due, (SELECT count(*) FROM have) AS n, (SELECT count(*) - count(DISTINCT id) FROM have) AS twice, (SELECT count(*) FROM have ANTI JOIN due USING (id)) AS unknown, (SELECT count(*) FROM have JOIN due USING (id) WHERE have.v IS DISTINCT FROM %s OR have.t IS DISTINCT FROM due.t) AS changed, (SELECT count(*) FROM due ANTI JOIN have USING (id) WHERE answered < b / 1e6) AS missing, (SELECT count(*) FROM due ANTI JOIN have USING (id) WHERE answered >= b / 1e6) AS late" % (files, VALUE.replace('id', 'due.id')), one=True)
            bad = r['twice'] or r['unknown'] or r['changed'] or r['missing']
        else:
            r = duck(due + "CREATE TEMP TABLE have AS SELECT epoch_us(time) AS m, CAST(sum(n) AS BIGINT) AS n, CAST(sum(v) AS BIGINT) AS v FROM %s GROUP BY 1; CREATE TEMP TABLE want AS SELECT t // 60000000 * 60000000 AS m, count(*) AS n, CAST(sum(%s) AS BIGINT) AS v, count(*) FILTER (answered >= b / 1e6) AS may_lack FROM due GROUP BY 1; SELECT (SELECT count(*) FROM want) AS minutes, (SELECT CAST(coalesce(sum(want.n - coalesce(have.n, 0)), 0) AS BIGINT) FROM want LEFT JOIN have USING (m)) AS late, (SELECT count(*) FROM want FULL JOIN have USING (m) WHERE want.n IS NULL OR coalesce(have.n, 0) > want.n OR coalesce(have.n, 0) < want.n - may_lack OR (have.n = want.n AND have.v IS DISTINCT FROM want.v)) AS wrong_minutes" % (files, VALUE), one=True)
            bad = r['wrong_minutes']
        checks[name] = r; done['rows_too_late_for_' + name] = r['late']
        if bad: wrong('the output of a continuous query', name, r)

def check_backup():
    if not backups: return
    at, id, status = backups[-1]; where = '%s/%s/data' % (BACKUPS, id); assert os.path.exists('%s/%s/manifest.json' % (BACKUPS, id)), id
    # The files in the cold store are not in a backup. So what it does not have has to be in those that were there when it ended, and none of them goes away.
    for name in cold_then.get(id, ()): path = root + '/cold_then/' + name; os.makedirs(os.path.dirname(path), exist_ok=True); os.link(root + '/together/' + name, path)
    also = lambda table: root + '/cold_then/e/%s/**/*.parquet' % table if cold else None
    for table in ('lp', 'mp', 'csv', 'src'): compare('backup ' + table, '%s/e/%s/**/*.parquet' % (where, table), table, 'answered < %f' % at, also=also(table))
    gone = [g for g, t in deleted.items() if t < at]
    still = 'grp NOT IN (%s)' % ', '.join(map(str, gone)) if gone else 'true'
    never = 'grp NOT IN (%s)' % ', '.join(map(str, deleted)) if deleted else 'true'
    compare('backup del', where + '/e/del/**/*.parquet', 'del', 'answered < %f AND %s' % (at, never), still)

def leftovers():
    """What an ordered end may not leave."""
    found = [os.path.join(d, f) for d, _, fs in os.walk(WAL) for f in fs if f.endswith('.wal')]
    keys = far_keys() if store else [os.path.relpath(os.path.join(d, f), DATA) for d, _, fs in os.walk(DATA) for f in fs]
    found += [k for k in keys if k.startswith(('_backup_links/', '_continuous_queries/', '_delete_retired/')) or k.startswith('_compaction_state/') and k.endswith('.json') or k.endswith('.tmp')]
    found += [os.path.join(d, f) for d, _, fs in os.walk(JOBS) for f in fs if f not in ('too_wide.json', 'misfiled.json', '.compaction-jobs.lock', '.compaction-jobs-held.lock')]
    return found

def far_keys():
    b = s3.Bucket.__new__(s3.Bucket); b.store, b.name, b.prefix = store, 'endurance', 'here'
    return [k.removeprefix('here/') for k in b.list()]

def fetch():
    """The files of the store, where they are without one."""
    for k in far_keys():
        if not k.endswith('.parquet') or k.startswith('_'): continue
        path = os.path.join(DATA, k); os.makedirs(os.path.dirname(path), exist_ok=True); status, body, _ = store.call('GET', '/endurance/here/' + k); assert status == 200, (k, status)
        with open(path, 'wb') as f: f.write(body)

def counts(c): return {t: c.surely('SELECT count(*), count(DISTINCT id), CAST(sum(v) AS BIGINT) FROM ' + t, 120)[0] for t in [*TABLES.values(), 'e.del', 'old.m', 'e.copied', *(['oldc.m'] if A.cold else []), *(['e.flood'] if A.flood else [])]}

def flood(token):
    """Wide rows from every writer, as fast as they go."""
    c, sent = Client(), 0
    while not stop.is_set(): send(c, columns, 'flood', 5000, patient=True, pad=True); count('flood_requests')

def metric_of(answer, name):
    """One that is not there is a failure: nobody would notice otherwise that it was renamed."""
    found = re.search(r'^%s (\S+)$' % name, answer[1].decode(), re.M); assert answer[0] == 200 and found, ('a metric is not there', name); return int(float(found[1]))

def check_audit(c):
    """Each request of the clients has its entry."""
    kinds = {'data.write': '/(write|api/v1/write/.*)$', 'data.import': '/api/v1/import/.*$', 'data.delete': '/api/v1/delete$', 'data.query': '/api/v1/query.*$', 'database.deleted': '/api/v1/databases/.*$'}
    since = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(began - 5)); seen = {}
    with lock: want = {k: sum(n for (method, path), n in asked.items() if method == ('DELETE' if k == 'database.deleted' else 'POST') and re.match(pattern, path)) for k, pattern in kinds.items()}
    for _ in range(60):
        seen = c.ask('GET', '/api/v1/audit/stats?since=' + since)['data']
        if all(seen.get(k, 0) == n for k, n in want.items()): done['audit_events'] = sum(seen.values()); return
        time.sleep(0.5)
    wrong('the audit log has another number of entries', {k: seen.get(k, 0) for k in want}, 'and the clients asked', want)

def until(what, true, seconds):
    end = time.time() + seconds
    while not (r := true()):
        assert time.time() < end, ('this takes too long', what); assert live.poll() is None, 'the server ended by itself'
        time.sleep(0.3)
    return r

def main():
    global store, cold, phase, flood_began
    room = LEAST_FREE + (15 << 30) * LONG; assert shutil.disk_usage(root).free > room, 'this run needs %d GB of free disk' % (room >> 30)
    if A.s3: store = s3.Store(free_port); assert store.call('PUT', '/endurance')[0] in (200, 409)
    if A.cold: cold = s3.Store(free_port); assert cold.call('PUT', '/cold')[0] in (200, 409)
    broker = Broker('broker', 'allow_anonymous true', 'max_queued_messages 0', 'max_inflight_messages 100')
    print('files in', root, 'results in', out, 'seed', A.seed, 'rate', RATE, flush=True)
    start(); c = Client()
    tokens = {name: c.ask('POST', '/api/v1/auth/tokens', {'name': name, 'permissions': ['read']})['token'] for name in ('reader', 'limited')}
    if A.license:
        listed = c.ask('GET', '/api/v1/auth/tokens'); id = next(t['id'] for t in listed['tokens'] if t['name'] == 'limited')
        c.ask('POST', '/api/v1/governance/policies', {'token_id': id, 'rate_limit_per_minute': 30, 'max_rows_per_query': 10})
    # The tables have to be there before anybody asks for them.
    for make, table in ((line_protocol, 'lp'), (columns, 'mp'), (table_of_text, 'csv'), (line_protocol, 'src')): send(c, make, table, 10)
    sub = c.ask('POST', '/api/v1/mqtt/subscriptions', {'name': 's', 'broker': 'tcp://127.0.0.1:%d' % broker.port, 'topics': ['rows'], 'qos': 1, 'database': 'e', 'client_id': 's', 'auto_start': True, 'clean_session': False})['subscription']['id']
    stats = lambda: c.ask('GET', '/api/v1/mqtt/subscriptions/%s/stats' % sub)['stats']
    until('MQTT connects', lambda: stats().get('connected'), 30)
    policy = c.ask('POST', '/api/v1/retention', {'name': 'p', 'database': 'old', 'retention_days': 30, 'buffer_days': 0, 'is_active': True})['id']
    c.ask('POST', '/api/v1/write/line-protocol/flush')
    queries = [c.ask('POST', '/api/v1/continuous_queries', {'name': n, 'database': 'e', 'source_measurement': 'src', 'destination_measurement': n, 'query': q, 'interval': '10s', 'is_active': True})['id'] for n, q in (
        ('copied', 'SELECT time, id, v FROM e.src WHERE time >= {start_time} AND time < {end_time}'),
        ('per_min', "SELECT date_trunc('minute', time) AS time, CAST(count(*) AS BIGINT) AS n, CAST(sum(v) AS BIGINT) AS v, min(id) AS first_id FROM e.src WHERE time >= {start_time} AND time < {end_time} GROUP BY 1"))]
    writers = [part(write, line_protocol, 'lp', 1, RATE // 4), part(write, lambda *a: line_protocol(*a, zipped=True), 'lp', 2, RATE // 8), part(write, columns, 'mp', 1, RATE // 4), part(write, columns, 'mp', 3, RATE // 8),
        part(write, table_of_text, 'csv', 5, RATE // 8), part(write_source), part(publish, broker), part(write_old), part(write_and_delete), part(make_and_drop), part(back_up), part(read_recent, tokens['reader']), part(read_last, tokens['reader'])]
    writers.append(part(read_limited, tokens['limited']) if A.license else part(by_hand, policy, queries))
    if cold: writers += [part(in_rounds), part(read_days, tokens['reader'])]
    watchers = [part(sample, broker), part(look_into_memory), part(watch_queries, queries)]
    slow_end.wait(A.minutes * 60); slow_end.set()
    for t in writers: t.join(3900); assert not t.is_alive(), ('this does not end', t.name)
    assert not trouble, 'see above'
    metric = lambda name: metric_of(c.raw('GET', '/metrics'), name)
    phase = 'after'
    # What ran by itself so far, before anything is started by hand.
    done['compactions_by_the_schedule'] = metric('arc_compaction_jobs_success_total')
    if A.license:
        runs = [x for x in c.ask('GET', '/api/v1/retention/%d/executions?limit=1000' % policy)['executions'] if x['status'] == 'completed']
        done['retention_by_the_schedule'], done['rows_by_scheduled_retention'] = len(runs), sum(x['deleted_count'] or 0 for x in runs)
        check_audit(c)
    if os.environ.get('TRIM_BEFORE'): probe(c, 'before full speed', trim=True)
    if A.flood:
        phase, flood_began = 'flood', time.time()
        print('full speed for %.1f minutes' % A.flood, flush=True); crowd = [part(flood, None) for _ in range(6)]
        end_all.wait(A.flood * 60); stop.set()
        for t in crowd: t.join(600); assert not t.is_alive()
        assert not trouble, 'see above'; phase = 'after'
    stop.set()
    # Everything in files, every window over, every old file gone.
    until('the broker has nothing left', lambda: (lambda s: s['messages_received'] >= done['messages'] and not s.get('waiting'))(stats()), 300); s = stats(); assert not s['messages_failed'], s
    until('a flush', lambda: c.ask('POST', '/api/v1/write/line-protocol/flush', ok=(200, 500, 503))[0] == 200, 600)
    if A.flood and (LONG or os.environ.get('TRIM_BEFORE')): print('two minutes of rest', flush=True); end_all.wait(60); phase = 'rest'; end_all.wait(60); phase = 'after'; probe(c, 'two minutes after full speed', trim=True); end_all.wait(20); probe(c, '20 s later', trim=True)
    last = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(time.time() + 1)); time.sleep(1.1)
    for q in queries:
        if not A.license: until('a query run', lambda: c.ask('POST', '/api/v1/continuous_queries/%d/execute' % q, {}, ok=(200, 409, 503))[0] == 200, 60)
        until('the last window', lambda: (c.ask('GET', '/api/v1/continuous_queries/%d' % q)['last_processed_time'] or '') >= last[:19], 300)
    # Nobody may ask for their history once they are deleted.
    seen_all.set(); watchers.pop().join(60); see_windows(c, queries)
    for q in queries: c.ask('DELETE', '/api/v1/continuous_queries/%d' % q)
    retain(c, policy); assert c.surely('SELECT count(*) FROM old.m WHERE old')[0][0] == 0, 'old rows are there after retention'
    for tier in ('hourly', 'daily'):
        def over():
            status, r = c.ask('POST', '/api/v1/compaction/trigger?wait=90s&tier=' + tier, {}, ok=(200, 202, 409, 503)); return status == 200 and r.get('status') == 'completed'
        until('a compaction', over, 3600)
    pending = lambda: [k for k in (far_keys() if store else [os.path.relpath(os.path.join(d, f), DATA) for d, _, fs in os.walk(DATA + '/_compaction_state') for f in fs]) if k.startswith('_compaction_state/') and k.endswith('.json')]
    until('the compaction jobs are over', lambda: not pending(), 180)
    if cold: all_moved(c)
    end_all.set()
    for t in watchers: t.join(60); assert not t.is_alive(), t.name
    for name in ('arc_buffer_flush_failures_total', 'arc_buffer_records_dropped_total', 'arc_audit_events_dropped_total', 'arc_audit_write_errors_total', 'arc_wal_failed_writes_total', 'arc_wal_quarantined_files_total',
                 'arc_compaction_open_jobs_unresolved', 'arc_compaction_manifests_parked_unparseable_total', 'arc_mqtt_messages_failed_total', 'arc_compaction_jobs_failed_total'):
        if x := metric(name): wrong('a metric that has to be 0:', name, x)
    done['compactions'] = metric('arc_compaction_jobs_success_total')
    # Absent while it is 0.
    late = re.search(rb'^arc_ingest_late_answers_total (\S+)$', c.raw('GET', '/metrics')[1], re.M); done['late_answers_to_writes'] = int(float(late[1])) if late else 0
    done['rows_by_retention'] = acknowledged['old']
    done['windows'] = len(windows)
    before = counts(c); finish()
    left = leftovers()
    if left: wrong('left after an end in order:', len(left), left[:8])
    if store: fetch()
    with lock: ledger.flush()
    written = {x['t']: int(x['n']) for x in duck('SELECT t, CAST(sum(n) AS BIGINT) AS n FROM %s WHERE state = 1 GROUP BY 1' % LEDGER)}
    assert written == {k: n for k, n in acknowledged.items() if n}, ('the ledger is not whole', written, dict(acknowledged))
    where = together(DATA, root + '/together') if cold else DATA
    check_rows(where); check_queries(where, *queries); check_backup()
    # What queries answer, with the values.
    gone = ', '.join(map(str, deleted)) or 'NULL'
    sums = {x['t']: [x['n'], x['n'], x['v']] for x in duck("SELECT t, count(*) AS n, CAST(sum(%s) AS BIGINT) AS v FROM (SELECT t, unnest(range(first, first + n)) AS id FROM %s WHERE state = 1 AND (t <> 'del' OR (grp IN (%s)) IS NOT TRUE)) GROUP BY 1" % (VALUE, LEDGER, gone))}
    for table, name in {**TABLES, 'del': 'e.del', 'kept': 'old.m', **({'cold_kept': 'oldc.m'} if cold else {}), **({'flood': 'e.flood'} if A.flood else {})}.items():
        if before[name] != sums.get(table, [0, 0, None]): wrong('the server counts other rows', name, before[name], sums.get(table))
    if before['e.copied'][:2] != [checks['copied']['n']] * 2: wrong('the server counts other rows', 'e.copied', before['e.copied'], checks['copied'])
    done['start_ms_with_all_data'] = int(1000 * start()); after = counts(Client()); finish()
    if after != before: wrong('other rows after a restart', before, after)
    judge()

def judge():
    """Whether each part did something, growth, and the log."""
    must = ['requests_lp', 'requests_mp', 'requests_csv', 'requests_src', 'messages', 'deletes', 'drops', 'compactions', 'queries', 'queries_msgpack', 'queries_arrow', 'last_minutes', 'rows_by_retention']
    must += ['queries_over_the_limit', 'queries_within_the_limit'] * bool(A.license) + ['backups'] + ['flood_requests'] * bool(A.flood) + ['cold_rounds', 'deletes_in_cold_storage', 'rows_by_retention_in_cold_storage', 'queries_of_cold_days', 'files_moved'] * A.cold
    idle = [m for m in must if not done[m]]
    if idle: wrong('this never happened, so the test says nothing about it:', idle)
    if done['refused_writes_in_the_calm_part']: wrong('writes were refused at a rate that the server has to take:', done['refused_writes_in_the_calm_part'], dict(notes))
    asked_for = sum(done[k] for k in ('queries', 'queries_msgpack', 'queries_arrow', 'last_minutes'))
    if done['queries_put_off'] * 10 > asked_for: wrong('too many queries were put off:', done['queries_put_off'], 'and answered:', asked_for)
    if done['backups_failed'] * 4 > done['backups']: wrong('too many backups failed:', done['backups_failed'], dict(notes))
    if not last_backup: wrong('the last backup failed', dict(notes))
    if LONG:
        for text in growth(samples) + (keeps_pace(samples) if lasts_hours(samples) else []): wrong(text)
        # Half of what the schedules ask for: retention every 2 minutes, two queries every 10 s, and compaction of days that nobody writes to any more.
        least = {'compactions_by_the_schedule': A.minutes / 6, **({'retention_by_the_schedule': A.minutes / 4, 'rows_by_scheduled_retention': acknowledged['old'] / 2, 'windows': A.minutes * 6} if A.license else {})}
        for name, n in least.items():
            if done[name] < n: wrong('a schedule did not do its work:', name, done[name], 'and not', int(n))
        rest, calm = ([s['memory'] for s in x] for x in ([s for s in flood_samples if s['phase'] == 'rest'], samples[-len(samples) // 4:]))
        if rest and min(rest) > statistics.median(calm) + 2048 * MB: wrong('the memory of the part at full speed is not given back:', show(min(rest), 'memory'), 'and before', show(statistics.median(calm), 'memory'))

def report():
    strange, seen = read_log() if os.path.exists(LOG) else ({}, {})
    for text, n in strange.items(): wrong('in the log, %d times: %s' % (n, text))
    slow = {}
    for (route, slot), x in sorted(latencies.items()): x.sort(); slow.setdefault(route, {})[slot * 10] = {'n': len(x), 'p50_ms': round(1000 * x[len(x) // 2], 1), 'p99_ms': round(1000 * x[len(x) * 99 // 100], 1)}
    hourly = {name: show(slope(samples, name), name) + ' an hour' for name in [*BOUNDED, 'data', *['cold', 'cold_lists'] * A.cold, 'arc_db', 'log'] if len(samples) > 8}
    top = {name: show(max(s[name] for s in samples + flood_samples), name) for name in [*BOUNDED, 'children_memory'] if samples}
    result = dict(ok=not trouble, trouble=trouble, minutes=A.minutes, flood=A.flood, rate=RATE, seed=A.seed, s3=A.s3, licensed=bool(A.license), memory_limit=A.memory, compaction_memory_limit=A.compaction_memory or 'half', threads=A.threads, system=sys.platform, acknowledged=acknowledged, done=done, checks=checks, growth=hourly, highest=top, notes=notes, log=seen, errors={' '.join(map(str, k)): n for k, n in errors.items()}, latency=slow)
    with open(out + '/result.json', 'w') as f: json.dump(result, f, indent=1)
    if os.path.exists(LOG) and A.out: shutil.copy(LOG, out + '/server.log')
    print(json.dumps({k: result[k] for k in ('acknowledged', 'done', 'growth', 'highest', 'notes', 'log', 'errors')}, indent=1))

try: main()
except BaseException as e:
    import traceback
    wrong('the run ended with', repr(e), '' if isinstance(e, AssertionError) and 'see above' in str(e) else traceback.format_exc()[-1500:])
finally:
    # A second signal may not end the cleaning up.
    for x in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT): signal.signal(x, signal.SIG_IGN)
    closed.set(); end_all.set(); stop.set(); slow_end.set(); seen_all.set()
    if live and live.poll() is None: live.kill(); live.wait()
    for t in parts: t.join(5)
    with lock: ledger.flush()
    report()
    if trouble:
        # Both helpers remove their files at the end.
        for name, path in (('store', store and store.dir), ('cold', cold and cold.dir), ('broker', mqtt_broker.ROOT)):
            if path and os.path.isdir(path):
                with contextlib.suppress(OSError, shutil.Error): shutil.copytree(path, root + '/' + name)
if trouble: print('FAILED:', len(trouble), 'seed', A.seed, 'files in', root, *trouble[:12], sep='\n  ', file=sys.stderr); sys.exit(1)
shutil.rmtree(root)
print('ok: %.1f minutes, %d rows' % (A.minutes, sum(acknowledged.values())))
