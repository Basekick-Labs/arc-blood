#!/usr/bin/env python3
"""Moves files to a cold store on S3 with a real server, and kills, stops and confuses it while it does.

    python3 scripts/build_moves_test.py
    python3 scripts/cold_moves.py target/moves/arc 1        # seed
    python3 scripts/cold_moves.py target/moves/arc 1 kill,lose      # only these, in this order

SeaweedFS (scripts/fetch-seaweedfs.sh) is the store, behind a proxy that knows when a request would change something there.
  kill    SIGKILL right before or right after such a request, again and again, until all files are moved
  lose    a store that loses answers, refuses, and does the same request once more half a second later
  stop    SIGSTOP at such a request. A server with a copy of the data directory takes the store over, moves the rest, and then
          the first one goes on, with its request still on the way
  lost    somebody deletes objects by hand. They are found, one is brought back, and one is given up, with a SIGKILL in between
  two     a second server starts on the same directory while the first one moves files, as when a container is replaced
  off     the cold store is switched off, or its settings are gone, while files are there
  full    the local disk gets full in the middle of moves. SMALL has to name a small file system of its own: these tests fill it
  anew    a database is deleted while the store takes no deletes, made again, and moves files while the old objects are still there
  one     one table by hand, with a schedule that is far away, and then hot_only for the rest
  swap    an object is written again with the same size and other bytes, after its file counts as cold and before the hot copy is gone
Queries count all the time. An answer is right or an error, never short or double. At the end no object that a list names is
missing, and none is there that no list names.
"""
import atexit, base64, datetime, errno, http.client, json, os, random, re, shutil, signal, socket, subprocess, sys, tempfile, threading, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'conformance'))
import s3

BIN, SEED = os.path.abspath(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else 1
random.seed(SEED)
BUCKET, PREFIX, DAYS, HOURS = 'moves', 'p/q', 6, 3
N = DAYS * HOURS; DAY0 = 1_690_000_000 // 86400 * 86400

def free_port():
    with socket.socket() as x: x.bind(('127.0.0.1', 0)); return x.getsockname()[1]

class Proxy:
    """`plan(line)` is asked about each request that would change something, and says what becomes of it. It may wait."""
    def __init__(self, to):
        self.to, self.plan = to, None
        self.socket = socket.create_server(('127.0.0.1', 0), backlog=200); self.port = self.socket.getsockname()[1]
        threading.Thread(target=self.run, daemon=True).start()
    def run(self):
        while True: threading.Thread(target=self.serve, args=(self.socket.accept()[0],), daemon=True).start()
    def forward(self, request):
        with socket.create_connection(('127.0.0.1', self.to), timeout=60) as store:
            store.sendall(request); return b''.join(iter(lambda: store.recv(1 << 20), b''))
    def serve(self, client):
        try:
            with client:
                data = b''
                while b'\r\n\r\n' not in data:
                    more = client.recv(65536)
                    if not more: return
                    data += more
                head, body = data.split(b'\r\n\r\n', 1); lines = head.split(b'\r\n')
                length = next((int(x.split(b':')[1]) for x in lines if x.lower().startswith(b'content-length:')), 0)
                if any(x.lower().startswith(b'expect:') for x in lines): client.sendall(b'HTTP/1.1 100 Continue\r\n\r\n')
                while len(body) < length:
                    more = client.recv(65536)
                    if not more: return
                    body += more
                request = b'\r\n'.join([x for x in lines if not x.lower().startswith((b'connection:', b'expect:'))] + [b'Connection: close', b'', b'']) + body
                line = lines[0].decode(); what = self.plan(line) if self.plan and line.split()[0] in ('PUT', 'POST', 'DELETE') else 'pass'
                if what == 'drop': return
                if what == 'refuse': client.sendall(b'HTTP/1.1 503 Slow Down\r\nContent-Length: 0\r\nConnection: close\r\n\r\n'); return
                answer = self.forward(request)
                if what == 'again': threading.Timer(0.5, self.late, (request,)).start()
                if callable(what): what(); return
                if what != 'lose': client.sendall(answer)
        except OSError: pass
    def late(self, request):
        try: self.forward(request)
        except OSError: pass

def licence(path):
    """For the key that build_moves_test.py has made."""
    day = lambda n: (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=n)).strftime('%Y-%m-%dT%H:%M:%SZ')
    text = json.dumps(dict(version=1, license_key='T', customer_id='test', customer_name='T', tier='enterprise', max_cores=64, max_machines=1, features=['tiering'], issued_at=day(-1), expires_at=day(1))).encode()
    sign = subprocess.run(['openssl', 'dgst', '-sha256', '-sign', os.path.dirname(BIN) + '/key.pem'], input=text, capture_output=True, check=True).stdout
    open(path, 'w').write(json.dumps(dict(license_file=base64.b64encode(text).decode(), license_signature=base64.b64encode(sign).decode())))

store = s3.Store(free_port); proxy = Proxy(store.port)
assert store.call('PUT', '/' + BUCKET)[0] in (200, 409)
root = tempfile.mkdtemp(prefix='arc-moves-'); licence(root + '/license.json'); servers = []
atexit.register(lambda: [s.end() for s in servers])

DECIMALS = 'ARC_INGEST_DECIMAL_COLUMNS'

class Server:
    def __init__(self, name, where=None):
        self.dir, self.port, self.live = '%s/%s' % (where or root, name), free_port(), None; self.log = self.dir + '/log'
        os.makedirs(self.dir, exist_ok=True); servers.append(self)
        C = 'ARC_TIERED_STORAGE_'
        self.env = {'PATH': '/usr/bin:/bin', 'HOME': self.dir, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(self.port), 'ARC_AUTH_ENABLED': 'false', 'ARC_DATABASE_THREAD_COUNT': '4',
            'ARC_STORAGE_LOCAL_PATH': self.dir + '/data', 'ARC_AUTH_DB_PATH': self.dir + '/arc.db', 'ARC_LICENSE_FILE_PATH': root + '/license.json', 'ARC_COMPACTION_DAILY_MIN_FILES': '2', 'ARC_DELETE_ENABLED': 'true', DECIMALS: 'types:v=18,4',
            C + 'ENABLED': 'true', C + 'MIGRATION_BATCH_SIZE': '2', C + 'MIGRATION_MAX_CONCURRENT': '2', C + 'COLD_ENABLED': 'true', C + 'COLD_S3_BUCKET': BUCKET, C + 'COLD_S3_PREFIX': PREFIX,
            C + 'COLD_S3_ENDPOINT': 'http://127.0.0.1:%d' % proxy.port, C + 'COLD_S3_PATH_STYLE': 'true', C + 'COLD_S3_ACCESS_KEY': s3.KEY, C + 'COLD_S3_SECRET_KEY': s3.SECRET}
    def end(self):
        if self.live and self.live.poll() is None: self.live.kill(); self.live.wait()
    def spawn(self): self.live = subprocess.Popen([BIN], cwd=self.dir, env=self.env, stdin=subprocess.DEVNULL, stdout=open(self.log, 'ab'), stderr=subprocess.STDOUT)
    def start(self): self.spawn(); self.wait()
    def wait(self):
        end = time.monotonic() + 60
        while True:
            assert self.live.poll() is None and time.monotonic() < end, self.said()[-3000:]
            try:
                if self.ask('GET', '/ready')[0] == 200: return
            except OSError: pass
            time.sleep(0.05)
    def stop(self): self.live.send_signal(signal.SIGTERM); assert self.live.wait(60) == 0, self.said()[-3000:]
    def said(self): return open(self.log, errors='replace').read()
    def ask(self, method, path, body=None, headers={}, wait=120):
        c = http.client.HTTPConnection('127.0.0.1', self.port, timeout=wait)
        for left in range(100, -1, -1):
            try: c.connect(); break
            except OSError as e:  # A busy Mac runs out of local ports for a moment. Nothing was sent.
                if e.errno != errno.EADDRNOTAVAIL or not left: raise
                time.sleep(0.2)
        try: c.request(method, path, body, headers); r = c.getresponse(); return r.status, r.read().decode(errors='replace')
        finally: c.close()
    def count(self, table):
        """[rows, sum], or the status of an error."""
        status, text = self.ask('POST', '/api/v1/query', json.dumps({'sql': 'SELECT count(*), sum(v) FROM m.' + table}), {'content-type': 'application/json'})
        return json.loads(text)['data'][0] if status == 200 else (status, text)
    def migrate(self, most=40):
        """Moves what can move. A server that has just started watches the store first, and answers 503 until then."""
        end = time.monotonic() + most
        while True:
            status, text = self.ask('POST', '/api/v1/tiering/migrate')
            if status != 503 or 'another server' in text or time.monotonic() > end: return status, text
            time.sleep(0.1)
    def hot(self):
        """The files that move. One that a write has just made does not."""
        return sorted(os.path.relpath(os.path.join(r, x), self.dir + '/data') for r, _, fs in os.walk(self.dir + '/data/m') for x in fs if x.endswith('_daily.parquet'))
    def lists(self):
        out = {}
        for r, _, fs in os.walk(self.dir + '/data/_arc_tiering/files'):
            for f in fs:
                if f.endswith('.json'): path = os.path.join(r, f); out[os.path.relpath(path, self.dir + '/data/_arc_tiering/files')[:-5]] = json.load(open(path))
        return out

GOOD = [N, sum(range(N))]
def tiers(server):
    """Where SHOW DATABASES says that the files of the database are."""
    status, text = server.ask('POST', '/api/v1/query', '{"sql":"SHOW DATABASES"}', {'content-type': 'application/json'}); assert status == 200, text
    got = json.loads(text); assert got['columns'] == ['database', 'tier'], text
    return dict(got['data'])['m']

def fill(server, tables):
    """A daily file for each day of each table, which is old enough to move."""
    for t in tables:
        for i in range(N):
            at = (DAY0 + i // HOURS * 86400 + i % HOURS * 3600) * 10**9
            status, text = server.ask('POST', '/api/v1/write/line-protocol', '%s v=%di %d\n' % (t, i, at), {'x-arc-database': 'm'}); assert status == 204, text
    assert server.ask('POST', '/api/v1/write/line-protocol/flush')[0] == 200
    assert 'hot' in tiers(server), tiers(server)  # Before any scan has seen the files.
    for tier in ('hourly', 'daily'): status, text = server.ask('POST', '/api/v1/compaction/trigger?tier=%s&wait=60s' % tier); assert status == 200, text
    assert len(server.hot()) == DAYS * len(tables), server.hot()
    status, text = server.ask('POST', '/api/v1/tiering/scan'); assert status == 200, text
    for t in tables: assert server.count(t) == GOOD, server.count(t)

def objects():
    """What is in the store below the prefix."""
    out, token = [], []
    while True:
        status, text, _ = store.call('GET', '/' + BUCKET, b'', [('list-type', '2'), ('prefix', PREFIX + '/')] + token); text = text.decode(); assert status == 200, text
        out += [k[len(PREFIX) + 1:] for k in re.findall('<Key>([^<]*)</Key>', text)]; more = re.search('<NextContinuationToken>([^<]*)<', text)
        if not more: return out
        token = [('continuation-token', more[1])]

def audit(server, tables, what, late=()):
    """Everything moved, each named object is there, and no other one. `late`: an upload that an older server had sent may be there too."""
    named = {'%s/%s-%s.parquet' % (t, e['key'][:-8], e['tag']) for t, l in server.lists().items() for e in l['files'] if e['state'] == 'cold'}
    end = time.monotonic() + 60
    while True:
        there = {o for o in objects() if not o.startswith('_arc_tiering/')}
        if named <= there and there - named <= set(late) and not server.hot() and not any(l['drop'] for l in server.lists().values()): break
        assert time.monotonic() < end, (what, 'missing', named - there, 'not named', there - named, 'hot', server.hot(), server.said()[-3000:])
        server.ask('POST', '/api/v1/tiering/reconcile'); time.sleep(0.2)
    for t in tables:
        assert server.count(t) == GOOD, (what, t, server.count(t))
        # What retention goes by, without asking the store.
        files = server.lists()['m/' + t]['files']; last = (DAY0 + (N - 1) // HOURS * 86400 + (N - 1) % HOURS * 3600) * 10**6
        assert sum(e['rows'] for e in files) == N and max(e['newest_us'] for e in files) == last, (what, t, files)

class Watch:
    """Counts all the time. Errors are no answer, and are counted apart."""
    def __init__(self, server, tables, may_fail=False):
        self.server, self.tables, self.may_fail, self.over, self.right, self.errors, self.bad = server, tables, may_fail, False, 0, 0, []
        self.thread = threading.Thread(target=self.run, daemon=True); self.thread.start()
    def run(self):
        while not self.over:
            for t in self.tables:
                try: got = self.server.count(t)
                except (OSError, http.client.HTTPException): continue
                except Exception as e: got = (0, repr(e))  # An answer that is none.
                finally: time.sleep(0.03)
                if isinstance(got, tuple): self.errors += 1; (None if self.may_fail or got[0] == 503 else self.bad.append((t, got)))
                elif got == GOOD: self.right += 1
                else: self.bad.append((t, got))
    def end(self, what):
        self.over = True; self.thread.join(90); assert not self.thread.is_alive() and not self.bad, (what, self.bad[:3])
        assert self.right or self.may_fail, (what, 'nothing was counted', self.errors)
        print('ok: %s; %d counts were right, %d were errors' % (what, self.right, self.errors), flush=True)

def moves(server, most=40):
    """Starts a migration, and gives its thread."""
    def run():
        try: server.migrate(most)
        except (OSError, http.client.HTTPException): pass
    t = threading.Thread(target=run, daemon=True); t.start(); return t

def until(what, good, most=60):
    end = time.monotonic() + most
    while not good(): assert time.monotonic() < end, 'waited for: ' + what; time.sleep(0.02)

def types_from_cold(server, table):
    """A decimal column whose files are all in the cold store, without the setting that made it and without the file that tells its
    type: a write still has to store decimals. One file with another type changes the column for every row."""
    def type_now():
        status, text = server.ask('POST', '/api/v1/query', json.dumps({'sql': 'SELECT DISTINCT typeof(v) FROM m.' + table}), {'content-type': 'application/json'}); assert status == 200, text
        return json.loads(text)['data']
    del server.env[DECIMALS]; server.end(); os.remove(server.dir + '/data/_schema/m/%s.parquet' % table); server.start()
    until('the lists', lambda: server.count(table)[0] == GOOD[0], 20)
    before = type_now(); assert before == [['DECIMAL(18,4)']], before
    status, text = server.ask('POST', '/api/v1/write/line-protocol', '%s v=1.5 %d\n' % (table, DAY0 * 10**9), {'x-arc-database': 'm'}); assert status == 204, text
    assert server.ask('POST', '/api/v1/write/line-protocol/flush')[0] == 200
    assert server.count(table)[0] == GOOD[0] + 1 and type_now() == before, type_now()
    assert tiers(server) == 'cold,hot', tiers(server)
    print('ok: a decimal column stays one when only the cold store has it', flush=True)

def kills(a):
    tables = ['k1', 'k2', 'k3']; fill(a, tables + ['types']); assert tiers(a) == 'hot', tiers(a); watch = Watch(a, tables); rounds, hits, middle = 0, 0, 0
    for round in range(60):
        if not a.hot(): break
        rounds += 1
        seen, at, after, killed = [0], random.randint(1, 9), random.random() < 0.5, []
        def plan(line):
            # The mark of the owner is written all the time, and often before the first move. A few kills are for it.
            if round % 6 and '/_arc_tiering/' in line: return 'pass'
            seen[0] += 1
            if seen[0] != at: return 'pass' if seen[0] < at else 'drop'
            if after: return lambda: (killed.append(1), a.live.kill())
            killed.append(1); a.live.kill(); return 'drop'
        proxy.plan = plan; t = moves(a)
        until('a kill or the end', lambda: a.live.poll() is not None or not t.is_alive()); proxy.plan = None; hits += len(killed); a.live.kill()
        a.live.wait(); t.join()
        middle += any(e['state'] == 'copying' for l in a.lists().values() for e in l['files']) or any(l['drop'] for l in a.lists().values())
        a.start()
        for table in tables: until('the lists', lambda: a.count(table) == GOOD, 20)
    assert hits >= 8 and middle >= 3, (hits, middle)
    status, text = a.migrate(); assert status == 200, text
    audit(a, tables + ['types'], 'kill'); assert tiers(a) == 'cold', tiers(a)
    watch.end('%d kills, %d of them right at a request; %d left a move half done' % (rounds, hits, middle)); types_from_cold(a, 'types'); return a

def loses(a):
    tables = ['l1', 'l2', 'l3']; fill_beside(a, tables); watch = Watch(a, tables); done = {}
    def plan(line):
        what = random.choices(['pass', 'lose', 'again', 'refuse', 'drop'], [50, 15, 15, 10, 10])[0]; done[what] = done.get(what, 0) + 1; return what
    proxy.plan = plan; end = time.monotonic() + 60
    while time.monotonic() < end and (a.hot() or sum(done.values()) < 60): a.migrate(1); time.sleep(0.3)
    time.sleep(1); proxy.plan = None; time.sleep(1)
    status, text = a.migrate(); assert status == 200, text
    until('all files to move', lambda: a.migrate()[0] == 200 and not a.hot(), 90)
    audit(a, tables, 'lose'); watch.end('a store that answers badly: %s' % done); return a

def fill_beside(server, tables):
    """As `fill`, next to tables that are in cold storage."""
    assert not server.hot(), server.hot(); fill(server, tables)

def standing(server, refused):
    """What `status` says about the cold store, once it is what it has to be: the server asks again and again."""
    end = time.monotonic() + 20
    while True:
        status, text = server.ask('GET', '/api/v1/tiering/status'); assert status == 200, text; now = json.loads(text).get('cold_store')
        if (now is not None) == refused and (not refused or 'claim' in now): return now
        assert time.monotonic() < end, (refused, now); time.sleep(0.1)

def stops(a):
    hits, lost, begun = 0, 0, set()
    for round in range(4):
        tables = ['s%d' % round, 'z%d' % round]; fill_beside(a, tables)
        seen, at, held, go = [0], random.randint(2, 7), threading.Event(), threading.Event()
        def plan(line):
            seen[0] += 1
            # Only what the first server sends: the other one comes later, when `held` is set.
            if seen[0] == at: a.live.send_signal(signal.SIGSTOP); held.set(); go.wait(100)
            return 'pass'
        proxy.plan = plan; t = moves(a); until('the stop or the end', lambda: held.is_set() or not t.is_alive())
        if not held.is_set(): proxy.plan = None; continue
        # Uploads that were under way: each has its entry first. They can arrive when it goes on, and no list will name them then,
        # also in later rounds.
        begun |= {'%s/%s-%s.parquet' % (t, e['key'][:-8], e['tag']) for t, l in a.lists().items() for e in l['files'] if e['state'] == 'copying'}
        # Stopped while it was still taking the empty store, it has never had it, and says so later.
        had = json.load(open(a.dir + '/data/_arc_tiering/state.json'))['token'] != ''
        hits += 1; lost += had; proxy.plan = None; b = Server('b%d' % round); shutil.rmtree(b.dir); shutil.copytree(a.dir, b.dir); b.start(); watch = Watch(b, tables)
        status, text = b.ask('POST', '/api/v1/tiering/reconcile', '{"claim_cold_store":true}'); assert status == 200, text
        status, text = b.migrate(); assert status == 200, text
        audit(b, tables, 'the other server', begun)
        late = Watch(a, tables, may_fail=True); before = len(a.said()); go.set(); a.live.send_signal(signal.SIGCONT); t.join(100); assert not t.is_alive()
        # It wants to clean up and to move, and may not.
        for _ in range(8): a.migrate(0); a.ask('POST', '/api/v1/tiering/reconcile'); time.sleep(0.5)
        status, text = a.ask('POST', '/api/v1/tiering/reconcile'); said = [w for w in ('another server has taken', 'this data directory has never used it') if w in a.said()[before:]]
        assert status == 503 and said and (said == ['another server has taken'] or not had), (at, had, status, text, a.said()[-3000:])
        refused = standing(a, True); assert refused['reason'] and 'claim_cold_store' in refused.get('claim', ''), refused
        standing(b, False)
        late.end('the server that was stopped at its change %d goes on' % at); a.end()
        audit(b, tables, 'after the first one went on', begun); watch.end('the other server meanwhile'); a = b
    # At least one of them had the store and lost it: that is what this is for.
    assert hits >= 2 and lost >= 1, (hits, lost); return a

def overlaps(a):
    """Without the lock of the directory the second one goes by the lists from before: rows are missing when it answers, and the rows of a file are there
    twice when it writes the hot copy of one again that is in cold storage already."""
    def second(table, at):
        """The first server waits at its first change of the store, which comes before each entry in a list, until the second one has begun."""
        held, go = threading.Event(), threading.Event()
        def plan(line):
            if not held.is_set(): held.set(); go.wait(100)
            return at(line) if at else 'pass'
        fill_beside(a, [table]); proxy.plan = plan; t = moves(a); until('the first change', held.is_set)
        b = Server('second-' + table); b.dir, b.env, b.log = a.dir, {**a.env, 'ARC_SERVER_PORT': str(b.port), 'ARC_SERVER_SHUTDOWN_TIMEOUT': '120'}, a.dir + '/log-' + table; b.spawn()
        def begun():
            assert b.live.poll() is None, b.said()[-3000:]
            try: return 'Another server still works' in b.said() or b.ask('GET', '/ready')[0] == 200
            except OSError: return False
        until('the second server', begun); go.set(); assert 'Another server still works' in b.said(), b.said()[-3000:]; return b, t
    b, t = second('two1', None); t.join(100); until('the moves', lambda: a.migrate()[0] == 200 and not a.hot()); proxy.plan = None; a.stop(); b.wait(); until('an answer', lambda: isinstance(b.count('two1'), list))
    assert b.count('two1') == GOOD, b.count('two1'); audit(b, ['two1'], 'a second server on the same directory'); a = b
    # The switch is done when the copy of the list goes out, and all hot copies are still there.
    def dies(line):
        if line.startswith('PUT ') and '_arc_tiering/files/' in line and 'two2' in line: a.live.kill(); return 'drop'
        return 'pass'
    b, t = second('two2', dies); t.join(100); a.live.wait(30); proxy.plan = None; b.wait(); until('an answer', lambda: isinstance(b.count('two2'), list))
    # The file with this row is in cold storage already, with other rows, so the row stays. Who doesn't know that writes its hot copy again.
    status, text = b.ask('POST', '/api/v1/delete', json.dumps({'database': 'm', 'measurement': 'two2', 'where': 'v = 1', 'confirm': True}), {'content-type': 'application/json'}); assert status == 207, (status, text)
    assert b.count('two2') == GOOD, b.count('two2'); b.stop(); b.start(); until('an answer', lambda: isinstance(b.count('two2'), list)); assert b.count('two2') == GOOD, b.count('two2')
    status, text = b.migrate(); assert status == 200, text; audit(b, ['two1', 'two2'], 'a second server after a kill')
    print('ok: a second server on the same directory waits for the first one, and knows what it has moved', flush=True); return b

def sql(server, text): status, body = server.ask('POST', '/api/v1/query', json.dumps({'sql': text}), {'content-type': 'application/json'}); return json.loads(body)['data'] if status == 200 else status

def switched_off(a):
    """An answer without the rows in cold storage would be wrong, and look right."""
    fill_beside(a, ['off']); status, text = a.migrate(); assert status == 200, text; audit(a, ['off'], 'before'); late = (DAY0 + 40 * 86400) * 10**9
    status, text = a.ask('POST', '/api/v1/write/line-protocol', 'off v=7i %d\nnear v=1i %d\n' % (late, late), {'x-arc-database': 'm'}); assert status == 204, text
    assert a.ask('POST', '/api/v1/write/line-protocol/flush')[0] == 200; all_of, env = [GOOD[0] + 1, GOOD[1] + 7], a.env; near = "time >= '%s'" % time.strftime('%Y-%m-%d', time.gmtime(DAY0 + 30 * 86400))
    until('all rows', lambda: a.count('off') == all_of); T = 'ARC_TIERED_STORAGE_'
    for what, change, reads in (('tiering is off', {T + 'ENABLED': 'false'}, True), ('the cold store is off', {T + 'COLD_ENABLED': 'false'}, False), ('both are off', {T + 'ENABLED': 'false', T + 'COLD_ENABLED': 'false'}, False), ('the settings are gone', None, False)):
        a.stop(); a.env = {k: v for k, v in env.items() if not k.startswith(T)} if change is None else {**env, **change}; a.start(); end = time.monotonic() + 3; seen = []
        while time.monotonic() < end or reads and seen[-1] != all_of:
            got = a.count('off'); seen.append(got); assert got == all_of if isinstance(got, list) else got[0] == 503, (what, got); assert time.monotonic() < end + 20, (what, got); time.sleep(0.05)
        assert reads or all(isinstance(x, tuple) for x in seen), (what, seen[-1])
        # A table without files in cold storage is not affected. One that has some may be refused as a whole.
        got = sql(a, 'SELECT count(*), sum(v) FROM m.off WHERE ' + near); assert a.count('near') == [1, 1] and (got == [[1, 7]] or got == 503 and not reads), (what, a.count('near'), got)
        said = a.count('off'); print('ok: %s: %s' % (what, 'all rows' if reads else '503 and no rows, ' + said[1][-160:]), flush=True)
    a.stop(); a.env = env; a.start(); until('all rows again', lambda: a.count('off') == all_of); return a

def fills_up(a):
    small = os.environ['SMALL']; where = tempfile.mkdtemp(prefix='arc-full-', dir=small); balloon = small + '/balloon'; a.stop(); hits = 0
    def blow():
        with open(balloon, 'ab', buffering=0) as f:
            size = 1 << 20
            while size:
                try: f.write(b'x' * size)
                except OSError as e: assert e.errno == errno.ENOSPC, e; size //= 2
    try:
        b = Server('full', where); b.log = root + '/log-full'; b.start(); fill(b, ['f0']); tables = []
        for round, at in enumerate((0, 2, 6, 11, 16)):
            t = 'f%d' % round; tables.append(t)
            if round: fill_beside(b, [t])
            # 0: full before the move begins. Nothing local can be written then, and the lists come first.
            seen = [0]
            def plan(line):
                seen[0] += 1
                if seen[0] == at: blow()
                return 'pass'
            if not at: blow()
            proxy.plan = plan; watch = Watch(b, tables, may_fail=True); m = moves(b, 8); m.join(100); assert not m.is_alive() and b.live.poll() is None, b.said()[-3000:]
            proxy.plan = None; left = len(b.hot()); hits += left > 0
            if round % 2: b.live.kill(); b.live.wait(); os.remove(balloon); b.start()
            elif os.path.exists(balloon): time.sleep(0.5); os.remove(balloon)
            until('the lists', lambda: b.count(t) == GOOD, 30); status, text = b.migrate(); assert status == 200, text
            audit(b, tables, 'full at change %d' % at); watch.end('the disk is full at change %d, and %d of %d files were not moved then' % (at, left, DAYS))
        assert hits >= 2, hits; b.stop()
    finally:
        for s in servers: s.end()
        shutil.rmtree(where, ignore_errors=True)
        if os.path.exists(balloon): os.remove(balloon)
    a.start(); return a

def made_anew(a):
    for round in range(2):
        t = 'again%d' % round; fill_beside(a, [t]); status, text = a.migrate(); assert status == 200, text; audit(a, [t], 'before the deletion'); old = {o for o in objects() if o.startswith('m/')}; assert len(old) >= DAYS, old
        # Only for files: a server that has just started tries out whether the store deletes, and moves nothing when it doesn't.
        proxy.plan = lambda line: 'refuse' if line.startswith('DELETE ') and '/%s/m/' % PREFIX in line and 'uploadId' not in line else 'pass'
        status, text = a.ask('DELETE', '/api/v1/databases/m?confirm=true'); assert status == 200, (status, text); assert old <= set(objects()), 'the old objects are to be there still'
        status, text = a.ask('POST', '/api/v1/query', json.dumps({'sql': 'SELECT count(*) FROM m.' + t}), {'content-type': 'application/json'}); assert status != 200 or json.loads(text)['data'] in ([], [[0]]), (status, text)
        fill(a, [t]); watch = Watch(a, [t])
        if round:
            # Killed between the two, with the deletes of before still to do.
            m = moves(a); time.sleep(random.random()); a.live.kill(); a.live.wait(); m.join(100); a.start(); until('the lists', lambda: a.count(t) == GOOD)
        end = time.monotonic() + 60
        while a.hot(): a.migrate(1); assert time.monotonic() < end, (a.hot(), a.said()[-3000:]); time.sleep(0.2)
        assert a.count(t) == GOOD and old <= set(objects()), a.count(t)
        proxy.plan = None; audit(a, [t], 'the database is there again'); assert not old & set(objects()); watch.end('a database that was deleted and made again moves files while the old objects wait%s' % (', with a kill' if round else ''))
    return a

def only_one(a):
    a.env['ARC_TIERED_STORAGE_MIGRATION_SCHEDULE'] = '0 2 29 2 *'; a.stop(); a.start(); fill_beside(a, ['one', 'rest']); T = '/api/v1/tiering/'; J = {'content-type': 'application/json'}
    status, text = a.ask('GET', T + 'status'); at = json.loads(text)['scheduler']['next_run']; assert status == 200 and at[4:16] == '-02-29T02:00', text
    def asks(**body):
        end = time.monotonic() + 40
        while (got := a.ask('POST', T + 'migrate', json.dumps(body), J))[0] == 503: assert time.monotonic() < end, got; time.sleep(0.1)
        assert got[0] == 200, got; return json.loads(got[1])
    one = {'database': 'm', 'measurement': 'one'}; before = a.hot(), set(objects())
    told = asks(dry_run=True, **one); assert told['would_migrate'] == DAYS and told['total_bytes'] == sum(os.path.getsize(a.dir + '/data/' + f) for f in a.hot() if f.startswith('m/one/')), told
    assert asks(dry_run=True)['would_migrate'] == 2 * DAYS and before == (a.hot(), set(objects()))
    # As curl sends it when nobody says what it is. A dry run is answered sooner after a start than a move.
    end = time.monotonic() + 40
    while (got := a.ask('POST', T + 'migrate', json.dumps(one), {'content-type': 'application/x-www-form-urlencoded'}))[0] == 503: assert time.monotonic() < end and len(a.hot()) == 2 * DAYS, got; time.sleep(0.1)
    assert got[0] == 200, got
    until('the local copies to go', lambda: len(a.hot()) == DAYS); assert all(f.startswith('m/rest/') for f in a.hot()) and a.count('one') == a.count('rest') == GOOD
    status, text = a.ask('PUT', T + 'policies/m', '{"hot_only":true}', J); assert status in (200, 201), text
    assert asks(dry_run=True)['would_migrate'] == 0; asks(); assert len(a.hot()) == DAYS and a.count('rest') == GOOD
    del a.env['ARC_TIERED_STORAGE_MIGRATION_SCHEDULE']; a.stop(); a.start(); until('the lists', lambda: a.count('one') == GOOD); asks(); assert len(a.hot()) == DAYS and a.count('rest') == GOOD
    status, text = a.ask('DELETE', T + 'policies/m'); assert status in (200, 204), text
    asks(); audit(a, ['one', 'rest'], 'the rest, when the policy is gone'); print('ok: one table by hand, and hot_only for the rest', flush=True); return a

def finds(server): status, text = server.ask('POST', '/api/v1/tiering/reconcile', '{"find_lost_files":true}'); assert status == 200, text; return json.loads(text)
def gives_up(server, name):
    """A server that has just started watches the store first, and answers 503 until then."""
    end = time.monotonic() + 40
    while True:
        status, text = server.ask('POST', '/api/v1/tiering/reconcile', json.dumps({'give_up_files': [name], 'cold_store': 's3://%s/%s/' % (BUCKET, PREFIX)}))
        if status != 503 or time.monotonic() > end: return status, text
        time.sleep(0.1)

def loses_files(a):
    """The server must own the store for more than 15 minutes, or never have claimed it, so this comes before `stop`."""
    fill_beside(a, ['gone']); status, text = a.migrate(); assert status == 200, text
    audit(a, ['gone'], 'before objects are deleted'); assert finds(a)['lost'] == 0
    e = a.lists()['m/gone']['files'][0]; name = 'm/gone/' + e['key']; path = '/%s/%s/' % (BUCKET, PREFIX); named, beside = (path + '%s-%s.parquet' % (name[:-8], tag) for tag in (e['tag'], '00112233aabbccdd'))
    def put(key, body): status, text, _ = store.call('PUT', key, body); assert status == 200, text
    def remove(key): assert store.call('DELETE', key)[0] == 204
    body = store.call('GET', named)[1]; assert len(body) == e['size']
    # A query takes what it has read before from memory, so only a server that starts again misses the object.
    remove(named); assert a.count('gone') == GOOD; a.stop(); a.start(); before = len(a.said()); got = a.count('gone'); assert got[0] == 503 and 'find_lost_files' in a.said()[before:], (got, a.said()[before:])
    put(beside, body); found = finds(a); [t] = found['tables']; [f] = t['lost_files']
    assert (found['lost'], t['table'], t['files'], t['lost_rows'], f['file'], f['rows'], f['why']) == (1, 'm/gone', DAYS, e['rows'], name, e['rows'], 'the object is missing'), found
    assert ['/%s/%s/%s' % (BUCKET, PREFIX, b['object']) for b in f['beside'] if b['same_size']] == [beside], f
    put(named, body); assert a.count('gone') == GOOD and finds(a)['lost'] == 0
    status, text = gives_up(a, name); assert status == 200 and not json.loads(text)['given_up'] and a.count('gone') == GOOD, text
    print('ok: a lost file is found, and counts again when its object is brought back', flush=True)
    # An object of a file that moved twice is to be deleted. It is the last copy now. With the server off, the list can be written by hand.
    remove(named); a.stop(); way = a.dir + '/data/_arc_tiering/files/m/gone.json'; l = json.load(open(way)); l['drop'] = [beside[len(path) + len('m/gone/'):]]; json.dump(l, open(way, 'w')); a.start()
    def kept(): return json.loads(a.ask('GET', '/api/v1/tiering/status')[1])['cold_files']
    until('the clean-up', lambda: kept().get('kept_for_lost_files') == 1, 40); assert kept()['to_remove'] == 1 and beside[len(path):] in objects()
    rest = GOOD[0] - e['rows']; records = a.dir + '/data/_arc_tiering/given_up/m/gone'; kills = {'before': 0, 'after': 0}
    def count_records(): return len([x for x in os.listdir(records) if x.endswith('.json')]) if os.path.isdir(records) else 0
    for round in range(8):
        had = count_records(); t = threading.Thread(target=quiet, args=(lambda: gives_up(a, name),), daemon=True); t.start()
        # As soon as the record is there, or a moment later: the list is written right after it.
        until('the record', lambda: count_records() > had or not t.is_alive(), 60); assert count_records() > had, a.said()[-3000:]
        time.sleep(random.choice([0, 0, 0.002, 0.01])); a.end(); t.join(60); a.start()
        until('the lists', lambda: a.count('gone')[0] in (503, rest), 30); got = a.count('gone')[0]
        kills['after' if got == rest else 'before'] += 1
        if got == rest: break
    else:
        status, text = gives_up(a, name); assert status == 200 and [(g['files'], g['rows']) for g in json.loads(text)['given_up']] == [(1, e['rows'])], text
    for _ in range(2): assert a.count('gone')[0] == rest and finds(a)['lost'] == 0 and e['key'] not in [x['key'] for x in a.lists()['m/gone']['files']]; a.stop(); a.start(); until('the lists', lambda: a.count('gone')[0] == rest, 30)
    status, text = gives_up(a, name); assert status == 200 and 'no list has it' in text, text
    last = json.load(open(records + '/' + sorted(os.listdir(records))[-1])); last = last['list']; assert [x['key'] for x in last['files']] == [e['key']] and last['files'][0]['rows'] == e['rows'] and last['schemas'], last
    assert oct(os.stat(records + '/' + sorted(os.listdir(records))[-1]).st_mode & 0o777) == '0o600'
    # No object went for it, also not with the clean-up after it.
    status, text = a.ask('POST', '/api/v1/tiering/reconcile'); assert status == 200 and kept() == {'to_remove': 0}, (status, text, kept()); assert beside[len(path):] in objects(); remove(beside)
    print('ok: a lost file is given up; kills right after the record: %s' % kills, flush=True); return a

def swaps(a):
    """The hot copy is the only good one then, and nobody but the ETag can tell. Queries read the bad one for a moment, so none runs beside it."""
    fill_beside(a, ['swap']); swapped = []
    def plan(line):
        # The copy of the list goes out after the switch, and before the first hot copy is deleted.
        if not swapped and line.startswith('PUT ') and '_arc_tiering/files/' in line and 'swap' in line:
            e = next((e for e in a.lists()['m/swap']['files'] if e['state'] == 'cold'), None)
            if e:
                assert e['etag'], e; path = '/%s/%s/m/swap/%s-%s.parquet' % (BUCKET, PREFIX, e['key'][:-8], e['tag']); body = store.call('GET', path)[1]; assert len(body) == e['size']
                assert store.call('PUT', path, body[:200] + bytes([body[200] ^ 1]) + body[201:])[0] == 200; swapped.append((e, path, body))
        return 'pass'
    proxy.plan = plan; status, text = a.migrate(); proxy.plan = None; assert status == 200 and swapped, text
    e, path, good = swapped[0]; assert e['key'] not in [x['key'] for x in a.lists()['m/swap']['files']]; assert 'm/swap/' + e['key'] in a.hot() and a.count('swap') == GOOD and 'written again by somebody else' in a.said(), a.said()[-3000:]
    def paused(): return json.loads(a.ask('GET', '/api/v1/tiering/status')[1])['cold_files'].get('paused_tables')
    assert paused() == ['m/swap']; before = a.hot(); status, text = a.migrate(); assert status == 200 and a.hot() == before, (before, a.hot())
    status, text = a.ask('POST', '/api/v1/tiering/reconcile'); assert status == 200 and paused() is None, text
    until('all files to move', lambda: a.migrate()[0] == 200 and not a.hot(), 90)
    # The next one has a new name, and the bytes from before.
    x = next(x for x in a.lists()['m/swap']['files'] if x['key'] == e['key']); assert store.call('GET', '/%s/%s/m/swap/%s-%s.parquet' % (BUCKET, PREFIX, x['key'][:-8], x['tag']))[1] == good
    assert path[len('/%s/%s/' % (BUCKET, PREFIX)):] not in ['m/swap/%s-%s.parquet' % (x['key'][:-8], x['tag']) for x in a.lists()['m/swap']['files']]
    audit(a, ['swap'], 'an object was written again'); print('ok: an object that somebody writes again before the hot copy is gone', flush=True); return a

def quiet(f):
    try: f(); return True
    except (OSError, http.client.HTTPException): return False

a = Server('a'); a.start()
for part in (sys.argv[3] if len(sys.argv) > 3 else 'kill,lose,swap,lost,stop').split(','): a = {'kill': kills, 'lose': loses, 'swap': swaps, 'stop': stops, 'two': overlaps, 'off': switched_off, 'full': fills_up, 'anew': made_anew, 'one': only_one, 'lost': loses_files}[part](a)
a.stop()
print('0 failed')
