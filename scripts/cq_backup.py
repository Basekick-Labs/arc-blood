#!/usr/bin/env python3
"""Backs up a server while continuous queries store rows, and looks at what each backup has.

    python3 scripts/cq_backup.py target/arc 16 12        # backups, queries

A backup has the position of each query in arc.db, and its rows in files. Both have to fit: what the query has counted as done is there, each row
once, and nothing that it has not counted yet. Otherwise a restored server never computes the window again, or stores it twice.

1. A backup right after a run, while the server keeps new rows in memory for ten minutes. Either the run or the backup has to bring them to the files.
2. Backups while the queries run all the time. A run that wants to end while the files are listed and arc.db is copied has to wait, or both would not fit.
   Positions are whole seconds, so a run only counts right after a second has begun. The backups begin at different times around that, and a table with many
   files makes the listing long.

The source has one row for each second, from before the start until long after the end. So the seconds up to the position say which rows a query must have
stored. Each backup is put in place by hand in a directory of its own, where a server starts. In the first and the last each query then runs
once more, and has to go on without a gap.
"""
import datetime, http.client, json, os, shutil, signal, socket, sqlite3, subprocess, sys, tempfile, threading, time

BIN, BACKUPS, QUERIES = os.path.realpath(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
FILES = 4000
TOKEN = 'made-up-bootstrap-token-0123456789abcdef'
root = tempfile.mkdtemp(prefix='cq-backup-')
live = []

class Server:
    def __init__(self, home, buffer_ms):
        with socket.socket() as s: s.bind(('127.0.0.1', 0)); self.port = s.getsockname()[1]
        env = {**{k: v for k, v in os.environ.items() if not k.startswith('ARC_')}, 'HOME': home, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(self.port),
               'ARC_AUTH_DB_PATH': 'data/arc.db', 'ARC_CONTINUOUS_QUERY_DB_PATH': 'data/arc.db', 'ARC_STORAGE_LOCAL_PATH': 'data/arc', 'ARC_BACKUP_LOCAL_PATH': 'backups', 'ARC_AUTH_BOOTSTRAP_TOKEN': TOKEN,
               'ARC_COMPACTION_ENABLED': 'false', 'ARC_INGEST_MAX_BUFFER_AGE_MS': str(buffer_ms)}
        self.home = home
        self.p = subprocess.Popen([BIN], cwd=home, env=env, stdout=open(home + '/log', 'ab'), stderr=subprocess.STDOUT)
        live.append(self.p)
        end = time.time() + 60
        while self.ask('GET', '/ready')[0] != 200:
            assert self.p.poll() is None and time.time() < end, 'the server does not start: ' + home
            time.sleep(0.05)
    def ask(self, method, path, body=None, headers={}):
        c = http.client.HTTPConnection('127.0.0.1', self.port, timeout=90)
        try:
            c.request(method, path, body if body is None or isinstance(body, bytes) else json.dumps(body), {'Authorization': 'Bearer ' + TOKEN, 'Content-Type': 'application/json', **headers})
            a = c.getresponse(); text = a.read()
            return a.status, json.loads(text) if text[:1] in (b'{', b'[') else text
        except OSError as e: return 0, repr(e)
        finally: c.close()
    def good(self, *a, **k):
        status, answer = self.ask(*a, **k); assert 200 <= status < 300, (a[:2], status, answer)
        return answer
    def seconds(self, table):
        """The time of each row, in order."""
        a = self.good('POST', '/api/v1/query', {'sql': f'SELECT epoch(time)::BIGINT AS t, v::BIGINT AS v FROM {table} ORDER BY 1'})
        assert all(r[1] == 1 for r in a['data']), 'a second of the source was counted more than once'
        return [r[0] for r in a['data']]
    def run(self, n): return self.ask('POST', f'/api/v1/continuous_queries/{n}/execute', {})
    def backup(self):
        before = {b['backup_id'] for b in self.good('GET', '/api/v1/backup')['backups'] or []}
        self.good('POST', '/api/v1/backup', {})
        end = time.time() + 120
        while (s := self.good('GET', '/api/v1/backup/status')).get('status') == 'running': assert time.time() < end, s; time.sleep(0.02)
        assert s['status'] == 'completed', s
        [new] = {b['backup_id'] for b in self.good('GET', '/api/v1/backup')['backups']} - before
        return new
    def stop(self): self.p.send_signal(signal.SIGTERM); assert self.p.wait(90) == 0; live.remove(self.p)

def positions(db):
    with sqlite3.connect(f'file:{db}?mode=ro', uri=True) as c: rows = c.execute('SELECT id, last_processed_time FROM continuous_queries').fetchall()
    return {n: None if t is None else int(datetime.datetime.fromisoformat(t.replace('Z', '+00:00')).timestamp()) for n, t in rows}

def fits(server, n, position, what):
    """The rows of query `n` are those of each second before `position`."""
    have, want = server.seconds(f'd.out{n}'), [] if position is None else list(range(FIRST, position))
    assert have == want, f'{what}, query {n}: {len(have)} rows instead of {len(want)}; missing {sorted(set(want) - set(have))[:5]}, too many {sorted(set(have) - set(want))[:5]}, twice {len(have) - len(set(have))}'
    return len(have)

def look(source, backup, what, go_on):
    """Starts a server with what the backup has."""
    home = f'{root}/{backup}'
    # The many files are only there to be listed.
    shutil.copytree(f'{source}/backups/{backup}/data', home + '/data/arc', ignore=shutil.ignore_patterns('many'))
    shutil.copy(f'{source}/backups/{backup}/metadata/arc.db', home + '/data/arc.db')
    at = positions(home + '/data/arc.db')
    s = Server(home, 1000)
    rows = sum(fits(s, n, at[n], what) for n in range(1, QUERIES + 1))
    if not go_on: s.stop(); shutil.rmtree(home); return rows
    # Positions are whole seconds, and a run within the same one does nothing.
    while time.time() < max(t or 0 for t in at.values()) + 1.1: time.sleep(0.05)
    for n in range(1, QUERIES + 1): s.good('POST', f'/api/v1/continuous_queries/{n}/execute', {})
    s.stop()
    after = positions(home + '/data/arc.db')
    s = Server(home, 1000)
    for n in after: assert after[n] > (at[n] or 0); fits(s, n, after[n], what + ', after the next run')
    s.stop()
    shutil.rmtree(home)
    return rows

ok = False
try:
    home = root + '/first'; os.makedirs(home + '/data/arc')
    FIRST = int(time.time()) - 60
    s = Server(home, 1000)
    for start in range(FIRST, FIRST + 3600, 600):
        text = '\n'.join(f'src v=1i {t * 10**9}' for t in range(start, start + 600))
        s.good('POST', '/api/v1/write/line-protocol', text.encode(), headers={'Content-Type': 'text/plain', 'x-arc-database': 'd'})
    # A file for each hour.
    text = '\n'.join(f'many v=1i {(FIRST - h * 3600) * 10**9}' for h in range(1, FILES + 1))
    s.good('POST', '/api/v1/write/line-protocol', text.encode(), headers={'Content-Type': 'text/plain', 'x-arc-database': 'd'})
    s.good('POST', '/api/v1/write/line-protocol/flush')
    there = sum(len(f) for _, _, f in os.walk(home + '/data/arc/d/many')); assert there >= FILES, there
    for n in range(1, QUERIES + 1):
        s.good('POST', '/api/v1/continuous_queries', {'name': f'q{n}', 'database': 'd', 'source_measurement': 'src', 'destination_measurement': f'out{n}', 'interval': '1h', 'is_active': True,
               'query': "SELECT date_trunc('second', time) AS time, SUM(v)::BIGINT AS v FROM d.src WHERE time >= {start_time} AND time < {end_time} GROUP BY 1"})
    s.stop()

    s = Server(home, 600000)
    for n in range(1, QUERIES + 1): s.good('POST', f'/api/v1/continuous_queries/{n}/execute', {})
    at_rest = look(home, s.backup(), 'a backup right after a run', True)
    assert at_rest >= 60 * QUERIES, at_rest

    stop, runs, refused, trouble = threading.Event(), [0], [0], []
    def go(n):
        while not stop.is_set():
            status, answer = s.run(n)
            # Without the id there was nothing new to compute.
            if status == 200: runs[0] += bool(answer.get('execution_id'))
            # It was put off, and its window stays for the next run.
            elif status in (409, 429, 503): refused[0] += 1
            else: trouble.append((n, status, answer)); return
            time.sleep(0.01)
    threads = [threading.Thread(target=go, args=(n,), daemon=True) for n in range(1, QUERIES + 1)]
    for t in threads: t.start()
    made = []
    for i in range(BACKUPS):
        time.sleep(2 - time.time() % 1 - 0.3 + 0.5 * (i + 0.5) / BACKUPS); made.append(s.backup())
    stop.set()
    for t in threads: t.join(90)
    assert not trouble, trouble[:3]
    s.stop()
    meanwhile = [look(home, b, f'backup {i + 1} of {BACKUPS} during the runs', i == BACKUPS - 1) for i, b in enumerate(made)]
    assert meanwhile == sorted(meanwhile) and meanwhile[-1] > at_rest and runs[0] >= BACKUPS * QUERIES / 2, (at_rest, meanwhile, runs)
    print(f'ok: {BACKUPS + 1} backups, {runs[0]} runs meanwhile and {refused[0]} put off; rows in the backups {[at_rest] + meanwhile}')
    ok = True
finally:
    for p in live: p.kill()
    if ok: shutil.rmtree(root)
    else: print('FAILED; files in', root, file=sys.stderr)
