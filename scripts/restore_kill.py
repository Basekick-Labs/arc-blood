#!/usr/bin/env python3
"""Kills the server while it restores a backup, and looks whether all files are from before or all are restored.

    python3 scripts/restore_kill.py target/arc 24 1        # kills, seed

The backup holds two databases, and a third one is not in it. Clients write to all of them all the time, and one
runs a continuous query into the first. Each round restores with `merge`, `append` or `replace` and ends the
server at a moment of that: most often with SIGKILL while the journal of the exchange is there, sometimes with
SIGTERM. Some of the next starts are killed too, and sometimes the operator has the exchange taken back.

After each start, and in every answer before: the rows of the backup are all as before or all restored, in both
databases at once. When the journal was there, they are restored, unless the operator had that taken back. Every acknowledged row is there once. Only with `replace`, when it has happened, those from
before it are gone: of each client the rows from some moment on are there, without a gap, and none that it wrote
before the request. The third database has all its rows. Then a restore runs to its end.

Where a kill falls is chance: it goes on, up to four times as many kills, until each mode was killed during the
exchange and has come out in both ways.
"""
import http.client, json, os, random, shutil, signal, socket, subprocess, sys, tempfile, threading, time

BIN, KILLS, SEED = os.path.realpath(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
rnd = random.Random(SEED)
HOURS, EACH = 30, 5
OLD, NEW, SOURCE = 1_772_323_200, 1_775_001_600, 1_767_225_600
TABLES = ['s.cpu', 's.mem', 's2.cpu']
MODES = ['merge', 'append', 'replace']
root = tempfile.mkdtemp(prefix='restore-kill-')
with socket.socket() as s: s.bind(('127.0.0.1', 0)); port = s.getsockname()[1]
data = root + '/data/arc'
env = {**{k: v for k, v in os.environ.items() if not k.startswith('ARC_')}, 'HOME': root, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(port), 'ARC_LOG_FORMAT': 'json',
       'ARC_AUTH_ENABLED': 'false', 'ARC_DELETE_ENABLED': 'true', 'ARC_INGEST_MAX_BUFFER_AGE_MS': '150', 'ARC_WAL_ENABLED': 'true', 'ARC_STORAGE_LOCAL_PATH': data, 'ARC_BACKUP_LOCAL_PATH': root + '/backups',
       'ARC_COMPACTION_HOURLY_SCHEDULE': '0 0 30 2 *', 'ARC_COMPACTION_DAILY_SCHEDULE': '0 0 30 2 *', 'ARC_COMPACTION_HOURLY_MIN_FILES': '2', 'ARC_COMPACTION_DAILY_MIN_FILES': '2'}
JOURNAL = data + '/_restore_state/journal'
live = None
stats = {m: {'in_the_exchange': 0, 'before': 0, 'restored': 0, 'ended': 0} for m in MODES}
more = {'kills': 0, 'terms': 0, 'starts_killed': 0, 'taken_back': 0, 'answers': 0, 'compactions': 0, 'writes': 0, 'windows': 0}
# The rows of the backup, by table, and those that are deleted now.
base = {t: {k * 1000 + i for i in range(HOURS * EACH)} for k, t in enumerate(TABLES)}
gone = {t: set() for t in TABLES}

def ask(method, path, body=None, db=None):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=120)
    try:
        c.request(method, path, body, {'Content-Type': 'application/json' if db is None else 'text/plain', **({'x-arc-database': db} if db else {})})
        a = c.getresponse(); return a.status, a.read()
    except (OSError, http.client.HTTPException) as e: return 0, repr(e).encode()
    finally: c.close()

def must(want, *a, **k):
    status, body = ask(*a, **k); assert status == want, (a, status, body[:600]); return json.loads(body) if body else None

def query(sql):
    """The rows, or None while the server cannot tell."""
    status, body = ask('POST', '/api/v1/query', json.dumps({'sql': sql}))
    if status in (0, 503): return None
    r = json.loads(body)
    if status != 200 or not r.get('success', True):
        assert b'exist' in body or b'No files' in body, (status, body[:600])
        return []
    return r['data']

def ids(table, where=''):
    rows = query(f'SELECT id, count(*), count(*) FILTER (v <> id * 2) FROM {table} {where} GROUP BY id')
    if rows is None: return None
    twice = [r for r in rows if r[1] != 1 or r[2]]
    assert not twice, (table, 'rows that are there twice, or are wrong', twice[:10])
    return {int(r[0]) for r in rows}

def sure(f, *a):
    for _ in range(600):
        got = f(*a)
        if got is not None: return got
        assert live.poll() is None, 'the server has ended'
        time.sleep(.05)
    raise AssertionError('no answer')

class Client:
    """Writes one request after another to one table, and notes what became of each."""
    def __init__(self, k, table): self.k, self.table, self.next, self.sent = k, table, (k + 1) * 10_000_000, []
    def one(self):
        if self.table == 's.out': return self.window()
        db, m = self.table.split('.')
        first = self.next; self.next += 3
        # Later rows have a column that the backup does not know.
        text = '\n'.join(f'{m},host=h{i % 3} id={i}i,v={2 * i}i{",later=1i" if first % 2 else ""} {(NEW + i % 5 * 3600) * 10**9 + i * 1000}' for i in range(first, first + 3))
        status, body = ask('POST', '/api/v1/write/line-protocol', text, db=db)
        assert status in (0, 204, 503), (status, body[:400])
        return list(range(first, first + 3)), status
    def window(self):
        """A second of the source, which has one row."""
        n = self.next - (self.k + 1) * 10_000_000; self.next += 1
        text = lambda t: time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(SOURCE + t))
        status, body = ask('POST', '/api/v1/continuous_queries/1/execute', json.dumps({'start_time': text(n), 'end_time': text(n + 1)}))
        assert status in (0, 200, 503) or b'do not show yet' in body or b'not known' in body, (status, body[:400])
        # A run that was refused can have left its rows noted.
        return [n], 204 if status == 200 else 0
    def go(self, end):
        while not end.is_set():
            began = time.time(); rows, status = self.one()
            self.sent.append((rows, status, began, time.time()))
            if status == 0 and self.table != 's.out': return
            if status == 503 or self.table == 's.out': time.sleep(.02)
            elif status == 204: time.sleep(rnd.random() * .05)
    def check(self, there, before, after):
        """`before`, `after`: when the last `replace` was asked for, and when it had ended, if it has changed anything."""
        flags = []
        for rows, status, began, ended in self.sent:
            n = sum(i in there for i in rows)
            assert n in (0, len(rows)), (self.table, rows, 'only a part is there')
            if status == 503: assert n == 0, (self.table, rows, 'was refused, and is there')
            if status == 204:
                flags.append(n > 0)
                if before is None: assert n, (self.table, rows, 'is lost')
                elif ended < before: assert not n, (self.table, rows, 'is from before the restore')
                elif after and began > after: assert n, (self.table, rows, 'was written after the restore, and is lost')
        assert flags == sorted(flags), (self.table, 'a gap', [i for i, f in enumerate(flags) if f][:3], flags.count(False))
        known = {i for rows, *_ in self.sent for i in rows}
        mine = {i for i in there if i >= 10_000_000} if self.table != 's.out' else there
        assert mine <= known | set(), (self.table, 'unknown rows', sorted(mine - known)[:5])
        # What is there now has to stay, and what is gone has to stay away.
        self.sent = [(rows, 204 if rows[0] in there else 503, 0, 0) for rows, *_ in self.sent]

def base_rows():
    """Whether the rows of the backup are all restored, or None for no answer. Each table is asked alone, so only within one do all
    answers tell of one moment."""
    out = []
    for t in TABLES:
        got = ids(t, 'WHERE id < 10000000')
        if got is None: return None
        assert got in (base[t], base[t] - gone[t]), (t, 'neither as before nor restored', len(got), len(base[t]), len(gone[t]))
        if gone[t]: out.append(got == base[t])
    more['answers'] += 1
    return out

def read(end):
    """Until the server is killed. The databases are closed together, so once a table is restored every later answer shows that, for all tables."""
    done = False
    while not end.is_set():
        for state in base_rows() or []:
            assert state or not done, 'one table is restored, and a later answer shows another one as before'
            done = state
        time.sleep(.005)

def start():
    global live
    live = subprocess.Popen([BIN], cwd=root, env=env, stdout=open(root + '/log', 'ab'), stderr=subprocess.STDOUT)
    end = time.time() + 90
    while ask('GET', '/ready')[0] != 200:
        assert live.poll() is None and time.time() < end, 'the server does not start'
        time.sleep(.005)

def restore(mode, answer):
    answer['asked'] = time.time()
    status, body = ask('POST', '/api/v1/backup/restore', json.dumps({'backup_id': backup, 'confirm': True, 'mode': mode, 'restore_metadata': False}))
    if status == 0: return
    assert status == 202, (status, body)
    while True:
        status, body = ask('GET', '/api/v1/backup/status')
        if status == 0: return
        r = json.loads(body)
        if r['status'] != 'running': answer['ended'], answer['status'] = time.time(), r; return
        time.sleep(.005)

def backup_all(scope):
    must(202, 'POST', '/api/v1/backup', json.dumps({'databases': scope, 'include_metadata': False}))
    while True:
        r = must(200, 'GET', '/api/v1/backup/status')
        if r['status'] != 'running': assert r['status'] == 'completed', r; return r['backup_id']
        time.sleep(.02)

def compact():
    status, body = ask('POST', '/api/v1/compaction/trigger?wait=60s'); more['compactions'] += status == 200

def drop_some():
    """Deletes whole hours, in all tables: their files go."""
    for t in TABLES:
        if gone[t]: continue
        lead, at = min(base[t]), rnd.randrange(HOURS - 8)
        gone[t] = {i for i in base[t] if at <= (i - lead) // EACH < at + 8}
        db, m = t.split('.')
        must(200, 'POST', '/api/v1/delete', json.dumps({'database': db, 'measurement': m, 'where': f'id >= {min(gone[t])} AND id <= {max(gone[t])}', 'confirm': True}))

def check(mode, answer, clients, may_be=(True, False)):
    """Whether the restore has happened."""
    state = sure(base_rows); assert len(set(state)) == 1, ('one table is restored and another one is not', state)
    done = state[0]; assert done in may_be, (mode, 'restored' if done else 'as before', answer)
    if 'status' in answer: assert answer['status']['status'] != 'completed' or done, answer
    for c in clients:
        # Files of one database are seen together, and those of a client come in order.
        wiped = mode == 'replace' and done and not c.table.startswith('other')
        c.check(sure(ids, c.table), answer['asked'] if wiped else None, answer.get('ended'))
    if done:
        for t in TABLES: gone[t] = set()
    return done

def go_on(): return more['kills'] < KILLS or more['kills'] < 4 * KILLS and not (all(s['in_the_exchange'] and s['restored'] and s['before'] for s in stats.values()) and more['starts_killed'] and more['taken_back'])

os.makedirs(root + '/data')
try:
    start()
    for t, rows in base.items():
        db, m = t.split('.'); lead = min(rows)
        must(204, 'POST', '/api/v1/write/line-protocol', '\n'.join(f'{m},host=h{i % 3} id={i}i,v={2 * i}i {(OLD + (i - lead) // EACH * 3600 + i % EACH) * 10**9}' for i in sorted(rows)), db=db)
    must(204, 'POST', '/api/v1/write/line-protocol', '\n'.join(f'src id={i}i,v={2 * i}i {(SOURCE + i) * 10**9 + 1}' for i in range(40_000)), db='s')
    for db in ('s', 's2', 'other'): must(200, 'POST', '/api/v1/write/line-protocol/flush', '', db=db)
    must(201, 'POST', '/api/v1/continuous_queries', json.dumps({'name': 'q', 'database': 's', 'source_measurement': 'src', 'destination_measurement': 'out', 'interval': '1h', 'is_active': True,
        'query': 'SELECT time, id, v FROM s.src WHERE time >= {start_time} AND time < {end_time}'}))
    backup = backup_all(['s', 's2'])
    clients = [Client(k, t) for k, t in enumerate(TABLES + ['other.cpu', 's.out'])]
    took, compacted, n = .5, False, 0
    # How long after the journal is there a kill comes at the latest. It follows the machine, and for each mode of its own: an exchange can
    # take 1 ms or 100, and that of `append` removes nothing.
    within = {m: .02 for m in MODES}
    while go_on():
        n += 1
        mode, aim = MODES[n % 3], False
        # After the kills that were asked for, only what no kill has hit yet.
        if more['kills'] >= KILLS:
            lacking = [m for m in MODES if not (stats[m]['in_the_exchange'] and stats[m]['restored'] and stats[m]['before'])]
            if lacking: mode, aim = lacking[n % len(lacking)], True
        if compacted and mode != 'replace':
            # The files of the backup have to be there as they were.
            drop_some(); answer = {}; restore('replace', answer); assert answer['status']['status'] == 'completed', answer
            assert check('replace', answer, clients); compacted = False; stats['replace']['ended'] += 1
        drop_some()
        end, answer = threading.Event(), {}
        failed = []
        def guard(f, *a):
            try: f(*a)
            except BaseException as e: failed.append(e)
        work = [threading.Thread(target=guard, args=(c.go, end)) for c in clients] + [threading.Thread(target=guard, args=(read, end))]
        for t in work: t.start()
        time.sleep(.1 + rnd.random() * .3)
        if mode == 'replace' and rnd.random() < .4: compacted = True; work.append(threading.Thread(target=compact)); work[-1].start()
        asked = threading.Thread(target=guard, args=(restore, mode, answer)); asked.start(); began = time.time()
        how = 'exchange' if aim else rnd.choice(['exchange'] * 5 + ['any', 'any', 'term', 'end'])
        if how in ('exchange', 'term'):
            while not os.path.exists(JOURNAL) and asked.is_alive(): time.sleep(.0002)
            time.sleep(rnd.random() * within[mode])
        elif how == 'any': time.sleep(rnd.random() * took)
        else: asked.join(); time.sleep(rnd.random() * .2)
        if how == 'term':
            live.send_signal(signal.SIGTERM); more['terms'] += 1
            try: live.wait(timeout=60)
            except subprocess.TimeoutExpired: raise AssertionError('the server does not stop')
        else: live.kill(); live.wait(); more['kills'] += 1
        end.set()
        for t in [*work, asked]: t.join()
        if failed: raise failed[0]
        if 'ended' in answer: took = max(.1, min(3, answer['ended'] - began)); stats[mode]['ended'] += answer['status']['status'] == 'completed'
        if 'status' in answer and how != 'term': assert answer['status']['status'] == 'completed' or compacted, answer
        may_be = (True, False)
        if how == 'exchange': within[mode] = min(.1, within[mode] * 1.3) if os.path.exists(JOURNAL) else max(.0001, within[mode] * .5)
        if os.path.exists(JOURNAL):
            # It is completed, unless the operator has it taken back.
            stats[mode]['in_the_exchange'] += 1; may_be = (True,)
            # First what has not been there yet: taken back in this mode, and a start that is killed.
            if not stats[mode]['before'] or not more['taken_back'] or rnd.random() < .25:
                open(data + '/_restore_state/undo', 'w').close(); more['taken_back'] += 1; may_be = (False,)
            for _ in range(rnd.choice([0, 0, 1, 2]) or (not more['starts_killed'])):
                p = subprocess.Popen([BIN], cwd=root, env=env, stdout=open(root + '/log', 'ab'), stderr=subprocess.STDOUT)
                time.sleep(rnd.random() * .15); p.kill(); p.wait(); more['starts_killed'] += 1
        start()
        assert not [d for d in ('_restore_staging', '_restore_old', '_restore_state') if os.path.exists(f'{data}/{d}')], 'the start has left files of the restore'
        done = check(mode, answer, clients, may_be)
        stats[mode]['restored' if done else 'before'] += 1
    for mode in MODES:
        # Nothing of what was cut off is in the way of a whole one.
        if compacted and mode != 'replace': drop_some(); answer = {}; restore('replace', answer); assert check('replace', answer, clients, (True,)); compacted = False
        drop_some(); answer = {}; restore(mode, answer); assert answer['status']['status'] == 'completed', answer
        check(mode, answer, clients, (True,)); stats[mode]['ended'] += 1
    more['writes'] = sum(len(c.sent) for c in clients); more['windows'] = len(clients[-1].sent)
    assert all(s['in_the_exchange'] and s['restored'] and s['before'] and s['ended'] for s in stats.values()) and more['starts_killed'] and more['taken_back'], ('the kills were all too early or all too late', stats, more)
    print('ok', stats, more)
except BaseException:
    print('\n'.join(open(root + '/log', errors='replace').read().splitlines()[-40:])); print('kept:', root, 'seed', SEED, stats, more)
    raise
else: shutil.rmtree(root)
finally:
    if live: live.kill()
