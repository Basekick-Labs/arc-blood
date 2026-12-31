#!/usr/bin/env python3
"""Kills the server while continuous queries run, and looks whether each window is stored exactly once.

    python3 scripts/cq_kill.py target/arc 40 1        # kills, seed
    python3 scripts/cq_kill.py target/arc 40 1 s3     # with the data on a SeaweedFS of its own

Each round writes three hours of rows, runs the query up to their end, and kills the server at a random moment
of that. Every other time the server starts once with continuous queries turned off. From its first answer on,
a window is there with all its rows or not at all, in every answer, and never twice. The next run, which begins
where the last one that counts has ended, leaves no window out. A compaction may merge the output in between.
Where a kill falls is chance: when none has hit the moment between "counts" and "published" yet, or no compaction
has merged output, it goes on, up to four times as many kills.

At the end, files are put where runs keep their unpublished output: nothing may show or change them.
"""
import http.client, json, os, random, re, shutil, socket, subprocess, sys, tempfile, threading, time

BIN, KILLS, SEED = os.path.realpath(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
rnd = random.Random(SEED)
ROWS, HOURS = 1200, 3
BASE = 1_772_323_200
root = tempfile.mkdtemp(prefix='cq-kill-')
with socket.socket() as s: s.bind(('127.0.0.1', 0)); port = s.getsockname()[1]
env = {**{k: v for k, v in os.environ.items() if not k.startswith('ARC_')}, 'HOME': root, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(port),
       'ARC_AUTH_ENABLED': 'false', 'ARC_DELETE_ENABLED': 'true', 'ARC_INGEST_MAX_BUFFER_AGE_MS': '50',
       'ARC_COMPACTION_HOURLY_SCHEDULE': '0 0 30 2 *', 'ARC_COMPACTION_DAILY_SCHEDULE': '0 0 30 2 *', 'ARC_COMPACTION_HOURLY_MIN_FILES': '2', 'ARC_COMPACTION_DAILY_MIN_FILES': '2'}
# Half of the seeds keep the definitions in a file of their own.
if SEED % 2: env['ARC_CONTINUOUS_QUERY_DB_PATH'] = root + '/data/queries.db'
live = None
ON_S3 = sys.argv[4:] == ['s3']
if ON_S3:
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.realpath(__file__)), '..', 'conformance'))
    import s3
    def free_port():
        with socket.socket() as s: s.bind(('127.0.0.1', 0)); return s.getsockname()[1]
    bucket = s3.Bucket(free_port, ''); env.update(bucket.env); s3.give_extensions(root)
stats = {'killed_in_a_run': 0, 'kept': 0, 'run_again': 0, 'left_at_the_kill': 0, 'published_by_a_start': 0, 'merges_of_output': 0, 'answers': 0}

def ask(method, path, body=None, kind='application/json'):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=60)
    try:
        c.request(method, path, body, {'Content-Type': kind, **({'x-arc-database': 'db'} if '/write' in path else {})})
        a = c.getresponse(); return a.status, a.read()
    except (OSError, http.client.HTTPException) as e: return 0, repr(e).encode()
    finally: c.close()

def query(sql):
    """The rows, or None while the server cannot tell."""
    status, body = ask('POST', '/api/v1/query', json.dumps({'sql': sql}))
    if status in (0, 503): return None
    r = json.loads(body)
    if status != 200 or not r.get('success', True):
        # A table without any file is not known.
        assert b'exist' in body or b'No files' in body, (status, body[:400])
        return []
    return r['data']

def windows():
    """For each round: its rows and different rows in the output."""
    rows = query('SELECT round, count(*), count(DISTINCT id) FROM db.out GROUP BY round ORDER BY round')
    if rows is None: return None
    stats['answers'] += 1
    for r in rows: assert r[1] == r[2] == ROWS, f'round {r[0]}: {r[1]} rows, {r[2]} different, of {ROWS}'
    return [int(r[0]) for r in rows]

def start(queries=True):
    global live
    live = subprocess.Popen([BIN], cwd=root, env={**env, 'ARC_CONTINUOUS_QUERY_ENABLED': str(queries).lower()}, stdout=open(root + '/log', 'ab'), stderr=subprocess.STDOUT)
    end = time.time() + 40
    while True:
        # The first answer counts already.
        got = windows()
        if got is not None: return got
        assert live.poll() is None and time.time() < end, 'the server does not start'
        time.sleep(.005)

def kill():
    live.kill(); live.wait()

def open_uploads(): return [k for k in re.findall(rb'<Key>([^<]*)', bucket.call('GET', '', query=[('uploads', '')])) if b'_continuous_queries/' in k]

def left():
    if ON_S3: return sum(k.startswith('_continuous_queries/') for k in bucket.list()) + len(open_uploads())
    return sum(len(f) for _, _, f in os.walk(data + '/_continuous_queries'))

def run(n):
    return ask('POST', '/api/v1/continuous_queries/1/execute', json.dumps({'end_time': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(BASE + (n + 1) * HOURS * 3600))}))

def cycle():
    """One compaction of everything. It may merge the output of earlier runs."""
    before = output_files()
    status, body = ask('POST', '/api/v1/compaction/trigger?wait=60s'); assert status == 200 and json.loads(body)['status'] == 'completed', (status, body)
    stats['merges_of_output'] += output_files() < before

def output_files(): return sum(f.endswith('.parquet') for _, _, fs in os.walk(data + '/db/out') for f in fs)

def fill(n):
    """The rows of round `n`, spread over its hours."""
    t0 = BASE + n * HOURS * 3600
    text = '\n'.join(f'cpu,host=h{i % 5} id={i}i,round={n}i {(t0 + i * HOURS * 3600 // ROWS) * 10**9}' for i in range(ROWS))
    status, body = ask('POST', '/api/v1/write/line-protocol', text, 'text/plain'); assert status == 204, (status, body)
    status, body = ask('POST', '/api/v1/write/line-protocol/flush', ''); assert status == 200, (status, body)

def published(): return open(root + '/log').read().count('Published the rows of a continuous query that an earlier server had computed')

def go_on(kills): return kills < KILLS or kills < 4 * KILLS and not (published() and stats['run_again'] and (ON_S3 or stats['merges_of_output']))

data = root + '/data/arc'
env['ARC_STORAGE_LOCAL_PATH'] = data
os.makedirs(root + '/data')
try:
    assert start() == []
    fill(0)
    status, body = ask('POST', '/api/v1/continuous_queries', json.dumps({'name': 'q', 'database': 'db', 'source_measurement': 'cpu', 'destination_measurement': 'out', 'interval': '1h', 'is_active': True,
        'query': "SELECT time, host, id, round FROM db.cpu WHERE time >= {start_time} AND time < {end_time}"})); assert status == 201, (status, body)
    # Without a watermark the first window would begin an hour before its end.
    status, body = ask('POST', '/api/v1/continuous_queries/1/execute', json.dumps({'start_time': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(BASE)), 'end_time': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(BASE + HOURS * 3600))}))
    assert status == 200, (status, body)
    assert windows() == [0]
    took, kills, n = .1, 0, 0
    while go_on(kills):
        n += 1
        fill(n)
        assert windows() == list(range(n))
        # Compaction does not write to S3 yet.
        if rnd.random() < .4 and not ON_S3: cycle()
        while go_on(kills):
            answer = []
            t = threading.Thread(target=lambda: answer.append((*run(n), time.time() - began)))
            began = time.time(); t.start()
            time.sleep(rnd.random() * took * 1.1)
            # Queries go on while the run publishes.
            seen = windows() if rnd.random() < .5 else None
            assert seen in (None, list(range(n)), list(range(n + 1))), seen
            kill(); t.join(); kills += 1
            stats['killed_in_a_run'] += answer[0][0] == 0
            # The kills follow the speed of the machine.
            if answer[0][0] == 200: took = max(.004, min(.5, answer[0][-1]))
            stats['left_at_the_kill'] += left() > 0
            got = start(queries=kills % 2 == 0)
            assert left() == 0, ('the start has left unpublished output', open_uploads() if ON_S3 else '')
            if kills % 2: kill(); assert start() == got, 'an answer changed with a restart'
            assert got in (list(range(n)), list(range(n + 1))), (n, got)
            assert not (answer[0][0] == 200 and n not in got), 'a run that was answered is gone'
            assert not (seen and n in seen and n not in got), 'rows that a query saw are gone'
            if n in got: stats['kept'] += 1; break
            stats['run_again'] += 1
            if rnd.random() < .5: continue
            break
        if n not in windows():
            began = time.time(); status, body = run(n); took = max(.004, min(.5, time.time() - began)); assert status == 200, (status, body)
        assert windows() == list(range(n + 1))
        # The window is over: the same run again does nothing.
        status, body = run(n); assert status == 400, (status, body)
    stats['published_by_a_start'], stats['kills'] = published(), kills
    assert stats['published_by_a_start'] and stats['run_again'], 'the kills were all too early or all too late'
    assert ON_S3 or stats['merges_of_output'], 'no compaction has merged output'
    if ON_S3: print('ok', stats); sys.exit()

    # Files of a run that is on its way.
    source = next(os.path.join(d, f) for d, _, fs in os.walk(data + '/db/out') for f in fs if f.endswith('.parquet'))
    mine = data + '/_continuous_queries/db/x-1/out/' + os.path.relpath(source, data + '/db/out')
    os.makedirs(os.path.dirname(mine))
    for name in ('a', 'b', 'c'): shutil.copy(source, os.path.dirname(mine) + f'/{name}.parquet')
    before = left()
    status, body = ask('GET', '/api/v1/databases'); assert status == 200 and b'"db"' in body and b'_continuous' not in body, body
    assert query('SHOW DATABASES') and '_continuous' not in json.dumps(query('SHOW DATABASES'))
    status, body = ask('POST', '/api/v1/query', json.dumps({'sql': 'SELECT * FROM _continuous_queries.db'})); assert b'"success":false' in body and b'"data":null' in body, (status, body)
    status, body = ask('GET', '/api/v1/databases/_continuous_queries'); assert status in (400, 403, 404), (status, body)
    status, body = ask('DELETE', '/api/v1/databases/_continuous_queries?confirm=true'); assert status in (400, 403, 404), (status, body)
    status, body = ask('POST', '/api/v1/delete', json.dumps({'database': '_continuous_queries', 'measurement': 'db', 'where': 'id >= 0', 'confirm': True})); assert status in (400, 403, 404), (status, body)
    cycle()
    status, body = ask('POST', '/api/v1/retention', json.dumps({'name': 'p', 'database': 'db', 'retention_days': 30, 'is_active': True})); assert status == 201, (status, body)
    assert left() == before
    status, body = ask('POST', '/api/v1/retention/1/execute', json.dumps({'dry_run': False, 'confirm': True})); assert status == 200, (status, body)
    assert left() == before, 'a retention run touched them'
    # Only the end of the database is theirs too.
    fill(0)
    status, body = ask('DELETE', '/api/v1/databases/db?confirm=true'); assert status == 200, (status, body)
    assert not os.path.exists(data + '/_continuous_queries/db')
    print('ok', stats)
except SystemExit: shutil.rmtree(root)
except BaseException:
    print(open(root + '/log').read()[-4000:]); print('kept:', root, stats)
    raise
else: shutil.rmtree(root)
finally:
    if live: live.kill()
