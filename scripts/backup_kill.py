#!/usr/bin/env python3
"""Backs up a server whose data is on S3 while files are deleted and replaced, and kills it.

    python3 scripts/backup_kill.py target/arc 6 1        # rounds, seed

The store is SeaweedFS behind the proxy of lossy_store.py, which loses answers and requests and is slow to give data files,
so that a backup is still copying when they go. While it copies, a table is compacted, rows are deleted from another one, a
retention policy deletes old days, a database is deleted, and new rows arrive. Every third round the server is killed during that, and every sixth when a file is being put aside. When
none of these kills has hit such a moment, up to 4 more rounds try.
A backup that says it is complete has, by the ids of the rows that this script has written:

- every row from before it began, once, also those that were deleted while it was made;
- of the rows that arrived meanwhile some or none, and none twice.

A backup that fails or is killed never counts as complete, and it does not keep a delete from working. At the end the store has no file
that was kept for a backup, and no open upload. DUCKDB names the DuckDB CLI that reads the backups.
"""
import http.client, json, os, random, shutil, signal, socket, subprocess, sys, tempfile, threading, time
import lossy_store

BIN, ROUNDS, SEED = os.path.realpath(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
DUCKDB = os.path.realpath(os.environ['DUCKDB'])
far, rnd = lossy_store.LossyStore(SEED), random.Random(SEED)
DAYS, FILES, ROWS = 4, 3, 60
root = tempfile.mkdtemp(prefix='backup-kill-')
port = lossy_store.free_port()
env = {**{k: v for k, v in os.environ.items() if not k.startswith('ARC_')}, 'HOME': root, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(port),
       'ARC_AUTH_ENABLED': 'false', 'ARC_DELETE_ENABLED': 'true', 'ARC_WAL_ENABLED': 'true', 'ARC_WAL_SYNC_MODE': 'fdatasync', 'ARC_WAL_RECOVERY_INTERVAL_SECONDS': '1', 'ARC_INGEST_MAX_BUFFER_AGE_MS': '50',
       'ARC_COMPACTION_HOURLY_SCHEDULE': '0 0 30 2 *', 'ARC_COMPACTION_DAILY_SCHEDULE': '0 0 30 2 *', 'ARC_COMPACTION_HOURLY_MIN_FILES': '2', 'ARC_COMPACTION_DAILY_MIN_FILES': '2',
       'ARC_COMPACTION_TEMP_DIRECTORY': root + '/data/compaction', 'ARC_BACKUP_ENABLED': 'true', 'ARC_BACKUP_LOCAL_PATH': root + '/backups', **far.settings('here')}
KEPT_DAYS = 2000  # The policy deletes what is older.
NOW = int(time.time()) // 86400 * 86400
live, next_id = None, 0
stats = {'finished': 0, 'failed': 0, 'killed': 0, 'killed_putting_aside': 0, 'put_aside': 0, 'arrived_meanwhile': 0}
trace = []

def ask(method, path, body=None, wait=90):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=wait)
    try:
        c.request(method, path, body, {'Content-Type': 'application/json'} if body and body[0] == '{' else {})
        a = c.getresponse(); return a.status, a.read()
    except (OSError, http.client.HTTPException) as e: return 0, repr(e).encode()
    finally: c.close()

def start():
    global live
    # A start gives up when the store does not answer three times.
    far.proxy.faults, far.proxy.wait = False, None
    live = subprocess.Popen([BIN], cwd=root, env=env, stdout=open(root + '/log', 'ab'), stderr=subprocess.STDOUT)
    end = time.time() + 60
    while ask('GET', '/ready')[0] != 200:
        assert live.poll() is None and time.time() < end, 'the server does not start'
        time.sleep(0.05)
    far.proxy.faults = True

def write(db, table, day, f, n=ROWS):
    """Returns the ids. All of a day in one hour, so that a day has as many files as there are calls."""
    global next_id
    ids = range(next_id, next_id + n); next_id += n
    text = '\n'.join(f'{table} id={i}i,gone={"true" if i % 3 == 0 else "false"} {(NOW - day * 86400 + f) * 10**9 + i}' for i in ids)
    end = time.time() + 30
    while True:
        status, body = ask('POST', f'/write?db={db}', text)
        if status == 204: return ids
        # The store has reset the connection, also for the server's own tries. This refusal comes before anything is kept; others may not.
        assert status == 503 and b'cannot be read now' in body and time.time() < end, (status, body)
        time.sleep(0.5)

def flush():
    end = time.time() + 60
    while (a := ask('POST', '/api/v1/write/line-protocol/flush'))[0] != 200: assert time.time() < end, a; time.sleep(0.2)

def until_done(what, method, path, body=None, good=(200,), limit=120):
    """Asks again while the store loses answers or the files are in use."""
    end = time.time() + limit
    while True:
        status, answer = ask(method, path, body)
        trace.append((round(time.time() - began, 2), what, status, answer[:200]))
        # Files that are in use stay, and the answer says so.
        if status == 200 and b'"skipped_reason"' in answer: status = 503
        if status in good or status == 0: return status
        assert time.time() < end, (what, status, answer); time.sleep(0.5)

def status():
    end = time.time() + 30
    while (a := ask('GET', '/api/v1/backup/status'))[0] != 200: assert live.poll() is None and time.time() < end, a; time.sleep(0.05)
    return json.loads(a[1])

def rows_of(id, db):
    """{id: how often} of one database in a backup."""
    files = [os.path.join(p, f) for p, _, names in os.walk(f'{root}/backups/{id}/data/{db}') for f in names if f.endswith('.parquet')]
    if not files: return {}
    out = subprocess.run([DUCKDB, '-csv', '-noheader', '-c', f'SELECT id, count(*) FROM read_parquet({json.dumps(files).replace(chr(34), chr(39))}, union_by_name=true) GROUP BY id'], capture_output=True, text=True)
    assert out.returncode == 0, out.stderr
    return {int(a): int(b) for a, b in (l.split(',') for l in out.stdout.split())}

def check(id, before, meanwhile):
    for db, ids in before.items():
        found, late = rows_of(id, db), meanwhile.get(db, set())
        twice = [i for i, n in found.items() if n > 1]
        lost, strange = ids - found.keys(), found.keys() - ids - late
        assert not twice and not lost and not strange, (id, db, 'twice', twice[:5], 'lost', len(lost), sorted(lost)[:5], 'strange', sorted(strange)[:5])
        stats['arrived_meanwhile'] += len(found.keys() & late)

def complete():
    end = time.time() + 30
    while (a := ask('GET', '/api/v1/backup'))[0] != 200: assert time.time() < end, a; time.sleep(0.2)
    return [b['backup_id'] for b in json.loads(a[1])['backups']]

def kept(): return far.keys('here/_backup_links/'), far.uploads('here/_backup_links/')

began = time.time()
# `timeout` ends the test with this. The server and the store must not stay.
signal.signal(signal.SIGTERM, lambda *_: sys.exit('the time is over'))
try:
    start()
    code, body = ask('POST', '/api/v1/retention', json.dumps({'name': 'p', 'database': 'old', 'measurement': 'm', 'retention_days': KEPT_DAYS, 'buffer_days': 0, 'is_active': True}))
    assert code in (200, 201), (code, body); policy = json.loads(body)['id']
    rows = {'many': set(), 'part': set(), 'old': set()}
    r = -1
    while r + 1 < ROUNDS or ROUNDS >= 6 and not stats['killed_putting_aside'] and r + 1 < ROUNDS + 4:
        r += 1
        trace.clear(); began = time.time(); own = f'base{r}'
        rows[own], over = set(), set()
        for db in ('many', 'part', own):
            for d in range(DAYS):
                for f in range(FILES): rows[db].update(write(db, 'm', 10 + r * DAYS + d, f)); flush()
        for d in range(2):
            for f in range(FILES): over.update(write('old', 'm', KEPT_DAYS + 10 + r * DAYS + d, f)); rows['old'].update(write('old', 'm', 10 + r * DAYS + d, f)); flush()
        rows['old'] |= over
        # These are accepted and still in memory when the backup begins.
        rows['many'].update(write('many', 'm', 10 + r * DAYS, 50, 20))
        before, meanwhile = {k: set(v) for k, v in rows.items()}, {'many': set()}
        aside = r % 6 == 5 or r >= ROUNDS; kill = aside or r % 3 == 2
        far.proxy.wait = lambda line: 0.4 if line.startswith(b'GET ') and b'.parquet' in line else 0
        failed, first = [], next_id
        def arrive():
            try:
                for f in range(8): meanwhile['many'].update(write('many', 'm', 10 + r * DAYS, 100 + f, 20)); time.sleep(0.1)
            except AssertionError as e:
                if not kill: failed.append(repr(e))
        arriving = threading.Thread(target=arrive); arriving.start()
        code, body = ask('POST', '/api/v1/backup', '{"include_config":false}'); assert code == 202, (code, body)
        end = time.time() + 120
        while (s := status()).get('status') == 'running' and not s['total_files']: assert time.time() < end, s; time.sleep(0.01)
        id = s['backup_id']; trace.append((round(time.time() - began, 2), 'copying', s))
        def run(*job):
            time.sleep(rnd.random() * 0.3)
            try: until_done(*job)
            except AssertionError as e: failed.append(repr(e))
        jobs = [threading.Thread(target=run, args=a) for a in (
            ('compaction', 'POST', '/api/v1/compaction/trigger?database=many&wait=60s', None, (200, 202)),
            ('rows', 'POST', '/api/v1/delete', json.dumps({'database': 'part', 'measurement': 'm', 'where': 'gone', 'confirm': True})),
            ('retention', 'POST', f'/api/v1/retention/{policy}/execute', '{"confirm":true}'),
            ('database', 'DELETE', f'/api/v1/databases/{own}?confirm=true', None, (200, 404)))]
        for j in jobs: j.start()
        jobs.append(arriving)
        if kill:
            until = time.time() + 20
            if aside:
                # Seen once is enough: a copy that nobody needs any more goes again.
                while not (seen := any(kept())) and time.time() < until and status().get('status') == 'running': time.sleep(0.002)
                stats['killed_putting_aside'] += seen
            else: time.sleep(0.2 + rnd.random())
            live.kill(); live.wait(); stats['killed'] += 1
            trace.append((round(time.time() - began, 2), 'killed', kept()))
        # Only a backup has to be slow.
        while not kill and status().get('status') == 'running' and time.time() < end: time.sleep(0.05)
        far.proxy.wait = None
        for j in jobs: j.join()
        assert not failed, failed
        # An unanswered write may be there or not.
        meanwhile['many'] |= set(range(first, next_id)); rows['many'] |= set(range(first, next_id)) if not kill else set()
        if kill:
            start(); far.proxy.faults = False
            end = time.time() + 30
            while any(kept()): assert time.time() < end, ('the start leaves what was kept for a backup', kept()); time.sleep(0.1)
            far.proxy.faults = True
        else:
            end = time.time() + 180
            while (s := status()).get('status') == 'running': assert time.time() < end, s; time.sleep(0.05)
            stats['put_aside'] += s.get('put_aside_files', 0)
            stats['finished' if s['status'] == 'completed' else 'failed'] += 1
            trace.append((round(time.time() - began, 2), 'ended', s))
            assert (s['status'] == 'completed') == (id in complete()), s
            # The store loses answers, and one that it loses at every try can end a backup. Nothing else may.
            assert s['status'] == 'completed' or 'request send failed' in s['error'] or 'seconds' in s['error'], s
            far.proxy.faults = False; end = time.time() + 20
            while any(kept()):
                # Its removal can get no answer. The log says so, and the next backup removes the rest.
                if time.time() > end: assert b'could not be removed' in open(root + '/log', 'rb').read(), ('a backup leaves what was kept for it', kept()); break
                time.sleep(0.1)
            far.proxy.faults = True
        if id in complete(): check(id, before, meanwhile)
        # The deletes that got no answer. Then the ledger without what they took.
        assert until_done('rows', 'POST', '/api/v1/delete', json.dumps({'database': 'part', 'measurement': 'm', 'where': 'gone', 'confirm': True})) == 200
        assert until_done('database', 'DELETE', f'/api/v1/databases/{own}?confirm=true', None, (200, 404)) in (200, 404)
        assert until_done('retention', 'POST', f'/api/v1/retention/{policy}/execute', '{"confirm":true}') == 200
        rows['old'] -= over; del rows[own]; rows['part'] = {i for i in rows['part'] if i % 3}
        if kill:
            # What was accepted before the kill is not known exactly; the next rounds begin without it.
            assert until_done('database', 'DELETE', '/api/v1/databases/many?confirm=true', None, (200, 404)) in (200, 404); rows['many'] = set()
        if os.environ.get('VERBOSE'): print(r, *(f'\n   {t}' for t in trace), flush=True)
    # A last one, in peace, has exactly what is there now.
    far.proxy.faults = False; flush(); trace.clear()
    assert ask('POST', '/api/v1/backup')[0] == 202
    end = time.time() + 120
    while (s := status()).get('status') == 'running': assert time.time() < end, s; time.sleep(0.05)
    assert s['status'] == 'completed' and s['put_aside_files'] == 0, s
    check(s['backup_id'], rows, {}); assert not any(kept()), kept()
    assert os.path.getsize(f"{root}/backups/{s['backup_id']}/metadata/arc.db")
    live.terminate(); assert live.wait(40) == 0
    assert ROUNDS < 6 or (stats['finished'] >= 2 and stats['put_aside'] and stats['killed_putting_aside']), ('the test missed', stats)
    print('ok rounds=%d seed=%d %s, %s' % (ROUNDS, SEED, stats, far.proxy.summary()))
except BaseException:
    print('FAILED seed=%d, files in %s, %s' % (SEED, root, stats), *trace, sep='\n  ', file=sys.stderr); raise
finally:
    if live and live.poll() is None: live.kill()
shutil.rmtree(root)
