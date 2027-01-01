#!/usr/bin/env python3
"""Kills the server while it deletes a database that has files in cold storage, at each step of that.

    python3 scripts/database_kill.py target/arc 1        # seed

A delete writes the marker, takes the cold files out of their lists, deletes the hot files, and then the marker. The
script watches these files and sends SIGKILL at one of the steps, with the cold store up and down. What the disk says
after that names the step, and it goes on until each has been hit. Some of the next starts and second deletes are killed
too.

After each start a query finds exactly the rows of the files that still count, and while there are any, or the marker,
the database is there. After a delete that was answered with 200, and after the second one, there is no row, no file and no cold file in
a list. A new database of the same name has other column types and only its own rows, also after another start. No object
is forgotten: what is left in the store is in `drop`. Another database keeps all it has.

No files are moved by the server yet, so the script puts them into the store and writes the lists.
"""
import collections, hashlib, http.client, json, os, random, shutil, signal, socket, subprocess, sys, tempfile, threading, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'conformance'))
import s3

BIN, SEED = os.path.abspath(sys.argv[1]), int(sys.argv[2])
rnd = random.Random(SEED)
BUCKET, TAG, HOUR, BEGIN = 'kill', 'abcd1234', 3_600_000_000_000, 1_700_000_000_000_000_000
# Table: how many hours, one file with one row for each, and how many of the files are cold.
TABLES = {'a': (3, 3), 'b': (4, 2), 'c': (3, 3), 'd': (3, 2), 'z': (40, 0)}
STEPS = ['marker', 'cold', 'between', 'hot', 'end', 'answered']
COLUMNS = [{'name': 'v', 'kind': 'int64'}]
SCHEMA = hashlib.sha256(json.dumps(COLUMNS, separators=(',', ':')).encode()).hexdigest()[:32]

def free_port():
    with socket.socket() as x: x.bind(('127.0.0.1', 0)); return x.getsockname()[1]

class Gate:
    """Stands before the store, and closes each connection at once while that is down, also one from before when something comes over it."""
    def __init__(self, to):
        self.to, self.up = to, True
        self.socket = socket.create_server(('127.0.0.1', 0), backlog=100); self.port = self.socket.getsockname()[1]
        threading.Thread(target=self.run, daemon=True).start()
    def run(self):
        while True: threading.Thread(target=self.serve, args=(self.socket.accept()[0],), daemon=True).start()
    def serve(self, client):
        with client:
            if not self.up: return
            try:
                with socket.create_connection(('127.0.0.1', self.to), timeout=60) as far:
                    def back():
                        try:
                            while data := far.recv(1 << 16): client.sendall(data)
                            client.shutdown(socket.SHUT_WR)
                        except OSError: pass
                    t = threading.Thread(target=back, daemon=True); t.start()
                    while (data := client.recv(1 << 16)) and self.up: far.sendall(data)
                    far.shutdown(socket.SHUT_WR); t.join(60)
            except OSError: pass

store = s3.Store(free_port); gate = Gate(store.port)
assert store.call('PUT', '/' + BUCKET)[0] in (200, 409)
root = tempfile.mkdtemp(prefix='database-kill-'); data = root + '/data/arc'; port = free_port(); live = line = None
LISTS = data + '/_arc_tiering/files/'
base = {'PATH': '/usr/bin:/bin', 'HOME': root, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(port), 'ARC_AUTH_ENABLED': 'false',
        'ARC_STORAGE_LOCAL_PATH': data, 'ARC_DATABASE_THREAD_COUNT': '2', 'ARC_DELETE_ENABLED': 'true', 'ARC_COMPACTION_ENABLED': 'false'}
COLD = 'ARC_TIERED_STORAGE_COLD_'

def far(n): return {COLD + 'ENABLED': 'true', COLD + 'S3_BUCKET': BUCKET, COLD + 'S3_PREFIX': 'r%d' % n, COLD + 'S3_ENDPOINT': 'http://127.0.0.1:%d' % gate.port, COLD + 'S3_PATH_STYLE': 'true',
                    COLD + 'S3_ACCESS_KEY': s3.KEY, COLD + 'S3_SECRET_KEY': s3.SECRET}
def ask(method, path, body=None, **headers):
    """Status and answer; 0 when the server is gone. One connection for each server, because the machine has only so many ports."""
    global line
    line = line or http.client.HTTPConnection('127.0.0.1', port, timeout=60)
    try:
        line.request(method, path, body, {k.replace('_', '-'): v for k, v in headers.items()}); r = line.getresponse(); return r.status, r.read().decode(errors='replace')
    except (OSError, http.client.HTTPException) as e: line.close(); line = None; return 0, repr(e)
def must(want, *a, **k):
    status, text = ask(*a, **k); assert status == want, (a, status, text[:800]); return text
def until(what, good, most=60):
    end = time.monotonic() + most
    while not (got := good()): assert time.monotonic() < end and live.poll() is None, 'waited for: ' + what; time.sleep(0.05)
    return got
def spawn(env):
    global live, line
    if line: line.close(); line = None
    live = subprocess.Popen([BIN], cwd=root, env={**base, **env}, stdin=subprocess.DEVNULL, stdout=open(root + '/log', 'ab'), stderr=subprocess.STDOUT)
def start(env): spawn(env); until('the start', lambda: ask('GET', '/ready')[0] == 200)
def stop(sig=signal.SIGTERM): live.send_signal(sig); assert live.wait(60) in (0, -signal.SIGKILL)
def write(db, lines): must(204, 'POST', '/api/v1/write/line-protocol', lines, x_arc_database=db); must(200, 'POST', '/api/v1/write/line-protocol/flush')
def found(db, table):
    """The rows of a query, or None while the server cannot tell."""
    status, text = ask('POST', '/api/v1/query', json.dumps({'sql': 'SELECT v FROM %s.%s' % (db, table)}), content_type='application/json')
    if status == 503: return None
    assert status == 200, (db, table, status, text[:800]); return sorted(r[0] for r in json.loads(text)['data'])
def settled(db, table): return until('an answer about %s.%s' % (db, table), lambda: (lambda x: None if x is None else (x,))(found(db, table)))[0]
def parquet(at): return sorted(os.path.relpath(os.path.join(r, x), at) for r, _, fs in os.walk(at) for x in fs if x.endswith('.parquet'))
def listed(db, table):
    try: return json.load(open('%s%s/%s.json' % (LISTS, db, table)))
    except FileNotFoundError: return {'files': [], 'drop': []}
def cold_of(db, table): return [f['key'] for f in listed(db, table)['files'] if f['state'] == 'cold']
MARK = data + '/gone/.arc-database'

# The data of every round: two equal databases, of which one is deleted.
start({})
for db in ('gone', 'stay'):
    write(db, '\n'.join('%s v=%di %d' % (t, 1000 * n + i, BEGIN + i * HOUR) for n, (t, (hours, _)) in enumerate(TABLES.items()) for i in range(hours)))
stop(); VALUE, OBJECTS = {}, {}
for db in ('gone', 'stay'):
    os.makedirs(LISTS + db)
    for n, (t, (hours, cold)) in enumerate(TABLES.items()):
        keys = parquet('%s/%s/%s' % (data, db, t)); assert len(keys) == hours, (db, t, keys)
        VALUE.update({(db, t, k): 1000 * n + i for i, k in enumerate(keys)})
        for i, k in enumerate(keys[:cold]):
            path = '%s/%s/%s/%s' % (data, db, t, k); OBJECTS[db, t, '%s-%s.parquet' % (k[:-8], TAG)] = open(path, 'rb').read()
            if i: os.remove(path)           # the first hot copy is left, as after a kill
        if cold: json.dump({'version': 1, 'files': [{'key': k, 'tag': TAG, 'state': 'cold', 'size': os.path.getsize('%s/%s/%s/%s' % (data, db, t, keys[0])), 'since': 0, 'schema': SCHEMA} for k in keys[:cold]], 'drop': [],
                            'schemas': [{'id': SCHEMA, 'columns': COLUMNS}]}, open('%s%s/%s.json' % (LISTS, db, t), 'w'))
shutil.copytree(root + '/data', root + '/kept'); HOT = parquet(data + '/gone'); COLD_TABLES = [t for t, (_, cold) in TABLES.items() if cold]
ALL = {t: sorted(v for (db, x, _), v in VALUE.items() if (db, x) == ('stay', t)) for t in TABLES}

def step():
    """Where the delete was, by what is on the disk."""
    cold = sum(len(cold_of('gone', t)) for t in TABLES); hot = len(parquet(data + '/gone')); most = sum(c for _, c in TABLES.values())
    if cold == most: return 'marker' if os.path.exists(MARK) else 'before'
    if cold: assert hot == len(HOT), 'a hot file went before the cold ones'; return 'cold'
    return 'between' if hot == len(HOT) else 'hot' if hot else 'end'
def inode(path):
    try: return os.stat(path).st_ino
    except FileNotFoundError: return 0
def kill_at(goal, end):
    """Waits for the sign of the step, and kills the server."""
    early = [k for k in HOT if k.startswith('z/')][0]
    path = {'marker': MARK, 'cold': LISTS + 'gone/%s.json' % COLD_TABLES[0], 'between': LISTS + 'gone/%s.json' % COLD_TABLES[-1], 'hot': data + '/gone/' + early, 'end': data + '/gone/' + [k for k in HOT if k.startswith('z/')][-1]}.get(goal)
    was = inode(path) if path else 0; ready.set()
    while not end.is_set():
        if path and inode(path) != was: break
    if goal == 'answered': time.sleep(rnd.choice([0, 0.02, 0.6]))
    live.kill()
def whole(up):
    for t in TABLES:
        if up or t not in COLD_TABLES: assert settled('stay', t) == ALL[t], t
def as_listed(up):
    """The rows of the files that count, no more and no less."""
    left = os.path.exists(MARK)
    for t, (hours, _) in TABLES.items():
        cold, known = cold_of('gone', t), {f['key'] for f in listed('gone', t)['files']}
        files = cold + [k for k in parquet('%s/gone/%s' % (data, t)) if k not in known]; left |= bool(files)
        if up or not cold: assert settled('gone', t) == sorted(VALUE['gone', t, k] for k in files), t
    status, text = until('whether the database is there', lambda: (lambda a: a[0] != 503 and a)(ask('GET', '/api/v1/databases/gone'))); assert status == (200 if left else 404), (status, text, left)
    return left
def is_gone():
    must(404, 'GET', '/api/v1/databases/gone'); assert not os.path.exists(data + '/gone')
    for t in TABLES: assert not cold_of('gone', t) and settled('gone', t) == [], t

def round_(n, goal, up):
    global ready
    shutil.rmtree(root + '/data'); shutil.copytree(root + '/kept', root + '/data'); gate.up = True
    for (db, t, name), body in OBJECTS.items(): assert store.call('PUT', '/%s/r%d/%s/%s/%s' % (BUCKET, n, db, t, name), body)[0] == 200
    start(far(n)); whole(True); assert as_listed(True); gate.up = up
    ready, end, answer = threading.Event(), threading.Event(), []
    killer = threading.Thread(target=kill_at, args=(goal, end)); killer.start(); ready.wait()
    answer = ask('DELETE', '/api/v1/databases/gone?confirm=true'); end.set(); killer.join(); live.wait(60); at = step()
    assert answer[0] in (0, 200), answer
    if answer[0] == 200: assert at == 'end' and not os.path.exists(MARK), (at, answer); at = 'answered'
    if rnd.random() < 0.3: spawn(far(n)); time.sleep(rnd.random() * 0.5); live.kill(); live.wait(60); more['starts killed'] += 1
    if rnd.random() < 0.3: gate.up = not gate.up; more['store changed'] += 1
    start(far(n)); left = as_listed(gate.up); assert not (left and at == 'answered'); whole(gate.up)
    if left and rnd.random() < 0.4:
        wait = rnd.random() * 0.03; t = threading.Timer(wait, live.kill); t.start(); again = ask('DELETE', '/api/v1/databases/gone?confirm=true'); t.join(); live.wait(60); more['second deletes killed'] += 1
        start(far(n)); left = as_listed(gate.up); assert not (left and again[0] == 200), again
    status, text = until('the second delete', lambda: (lambda a: a[0] != 503 and a)(ask('DELETE', '/api/v1/databases/gone?confirm=true')))
    assert status == (200 if left else 404), (status, text); is_gone()
    # The name is used again, with another type in the tables that had cold files.
    must(201, 'POST', '/api/v1/databases', '{"name": "gone"}', content_type='application/json'); write('gone', '\n'.join('%s v="new" %d' % (t, BEGIN) for t in TABLES))
    for again in (False, True):
        for t in TABLES: assert settled('gone', t) == ['new'], t
        if again: break
        stop(signal.SIGKILL if rnd.random() < 0.5 else signal.SIGTERM); gate.up = True; start(far(n))
    whole(True); stop()
    for db, t, name in OBJECTS:
        there = store.call('HEAD', '/%s/r%d/%s/%s/%s' % (BUCKET, n, db, t, name))[0] == 200
        assert there if db == 'stay' else not there or name in listed(db, t)['drop'], ('object', db, t, name, there)
    return at

hits, more, n, began = {(s, up): 0 for s in STEPS for up in (True, False)}, collections.Counter(), 0, time.monotonic()
try:
    while missing := [x for x, count in hits.items() if not count]:
        assert n < 90 and time.monotonic() < began + 280, ('steps never hit', missing, hits)
        n += 1; at = round_(n, *missing[n % len(missing)]); up = missing[n % len(missing)][1]
        if (at, up) in hits: hits[at, up] += 1
        else: more[at] += 1
except BaseException:
    print('round', n, 'seed', SEED, hits, 'see', root, file=sys.stderr); print(open(root + '/log', errors='replace').read()[-3000:], file=sys.stderr); raise
finally:
    if live and live.poll() is None: live.kill()
print('ok: %d rounds in %.0f s;' % (n, time.monotonic() - began), ', '.join('%s %s: %d' % (s, 'up' if up else 'down', c) for (s, up), c in hits.items()), dict(more))
shutil.rmtree(root, ignore_errors=True)
