#!/usr/bin/env python3
"""Deletes rows, runs a retention policy and deletes a database while the server compacts, and kills it.

    python3 scripts/compact_delete.py target/arc 12 1        # rounds, seed

Each round writes new days into three tables: `db.cpu` for a delete of rows, `db.old` for a retention
policy, and a database of its own that is deleted. Then a cycle starts, and the three deletes while it
runs, and the server is killed at a random moment. Every fourth round it is not killed. After a
restart, and after each delete was asked for again until it was confirmed:

- Rows that no delete covers are there once, in every answer, all the time.
- A row that a delete covers is never there twice. Once the delete was confirmed it is gone, and it does
  not come back: not with the job that was running, not after a restart, not after one more cycle.

With S3=1 the files are in SeaweedFS behind the proxy of lossy_store.py, which loses answers and requests.
"""
import http.client, json, os, random, shutil, socket, subprocess, sys, tempfile, threading, time
import lossy_store

BIN, ROUNDS, SEED = os.path.realpath(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
far = lossy_store.LossyStore(SEED) if os.environ.get('S3') else None
rnd = random.Random(SEED)
DAYS, FILES, ROWS = 4, 4, 300
MOST_CUT = 5  # So often the deletion of a database may end because the store gave no answer.
root = tempfile.mkdtemp(prefix='compact-delete-')
with socket.socket() as s: s.bind(('127.0.0.1', 0)); port = s.getsockname()[1]
env = {**{k: v for k, v in os.environ.items() if not k.startswith('ARC_')}, 'HOME': root, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(port),
       'ARC_AUTH_ENABLED': 'false', 'ARC_DELETE_ENABLED': 'true', 'ARC_WAL_ENABLED': 'true', 'ARC_WAL_SYNC_MODE': 'fdatasync', 'ARC_INGEST_MAX_BUFFER_AGE_MS': '50',
       'ARC_COMPACTION_HOURLY_SCHEDULE': '0 0 30 2 *', 'ARC_COMPACTION_DAILY_SCHEDULE': '0 0 30 2 *', 'ARC_COMPACTION_HOURLY_MIN_FILES': '2', 'ARC_COMPACTION_DAILY_MIN_FILES': '2'}
if far: env.update(far.settings('here'), ARC_COMPACTION_TEMP_DIRECTORY=root + '/data/compaction', ARC_WAL_RECOVERY_INTERVAL_SECONDS='1')
NOW = int(time.time()) // 86400 * 86400
KEPT_DAYS = 2000  # The policy deletes what is older.
live, next_id = None, 0
keep = {'cpu': 0, 'old': 0}     # rows that no delete covers
gone = {'cpu': 0, 'old': 0}     # rows that one covers and that were written
confirmed = {'cpu': True, 'old': True, 'base': False}
stats = {'answers': 0, 'killed': 0, 'open_jobs': 0, 'in_the_middle': 0, 'confirmed_before_the_kill': 0, 'asked_again': 0, 'cut': 0}
trace = []

def ask(method, path, body=None, wait=60):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=wait)
    try:
        c.request(method, path, body, {'Content-Type': 'application/json'} if body and body[0] == '{' else {})
        a = c.getresponse(); return a.status, a.read()
    except (OSError, http.client.HTTPException) as e: return 0, repr(e).encode()
    finally: c.close()

def count(table, db='db'):
    """(rows to keep, different ones, rows to delete, different ones), or None while the server cannot tell."""
    status, body = ask('POST', '/api/v1/query', json.dumps({'sql': f'SELECT count(*) FILTER (NOT gone), count(DISTINCT id) FILTER (NOT gone), count(*) FILTER (gone), count(DISTINCT id) FILTER (gone) FROM {db}.{table}'}))
    if status in (0, 503): return None
    if status != 200 or not json.loads(body).get('success', True):
        # A table without any file is not known.
        assert b'exist' in body or b'No files' in body, (status, body[:400])
        return 0, 0, 0, 0
    data = json.loads(body)['data']
    return tuple(data[0]) if data else (0, 0, 0, 0)

def right(table, n, was_confirmed):
    k, kd, g, gd = n
    return k == kd == keep[table] and g == gd <= gone[table] and not (was_confirmed and g)

def start():
    global live
    # A start gives up when the store does not answer three times.
    if far: far.proxy.faults = False
    live = subprocess.Popen([BIN], cwd=root, env=env, stdout=open(root + '/log', 'ab'), stderr=subprocess.STDOUT)
    end = time.time() + 40
    while ask('GET', '/ready')[0] != 200:
        assert live.poll() is None and time.time() < end, 'the server does not start'
        time.sleep(0.05)
    if far: far.proxy.faults = True

def lines(table, day, f, all_gone=None):
    global next_id
    out = []
    for i in range(ROWS):
        dead = i % 3 == 0 if all_gone is None else all_gone
        if table in keep: (gone if dead else keep)[table] += 1
        out.append(f'{table},host=h{i % 9} id={next_id}i,gone={"true" if dead else "false"} {(NOW - day * 86400 + (i % 5) * 3600 + f) * 10**9 + i}'); next_id += 1
    return out

def write(r):
    for f in range(FILES):
        rows, own = [], []
        for d in range(DAYS):
            at = 10 + r * DAYS + d
            rows += lines('cpu', at, f)
            old = d % 2 == 0
            rows += lines('old', KEPT_DAYS + at if old else at, f, old)
            own += lines('m', at, f)
        for db, text in (('db', rows), (f'base{r}', own)):
            # When the proxy loses all three looks for the stored types, the server takes nothing and says so.
            for _ in range(5):
                status, body = ask('POST', f'/write?db={db}', '\n'.join(text))
                if not (far and status == 503 and b"Write rejected (retry): the stored types of the measurement's columns cannot be read now" in body): break
            assert status == 204, (status, body)
        time.sleep(0.12)

def settle(what, gone_too=False):
    """Rows show up with a flush, or once the look for old jobs has ended. Never one too many."""
    end = time.time() + 40
    for t in keep:
        while True:
            n = count(t)
            if n and right(t, n, confirmed[t]) and (not gone_too or n[2] == gone[t]): break
            assert n is None or (n[0] == n[1] <= keep[t] and n[2] == n[3] <= gone[t] and not (confirmed[t] and n[2])), (what, t, n, keep, gone)
            assert time.time() < end, (what, t, n, keep, gone)
            time.sleep(0.05)

def watch(stop, wrong):
    while not stop.is_set():
        for t in keep:
            # Read before the question: a delete can be confirmed while it is answered.
            was = confirmed[t]
            try: n = count(t)
            except AssertionError as e: wrong.append(repr(e)); return
            if n is None: time.sleep(0.01); continue
            stats['answers'] += 1
            if not right(t, n, was): wrong.append((t, n, dict(keep), dict(gone), was, time.time())); return

def delete(kind, r):
    if kind == 'cpu': return ask('POST', '/api/v1/delete', json.dumps({'database': 'db', 'measurement': 'cpu', 'where': 'gone', 'confirm': True}))
    if kind == 'old': return ask('POST', f'/api/v1/retention/{policy}/execute', '{"confirm":true}')
    return ask('DELETE', f'/api/v1/databases/base{r}?confirm=true')

def only_cut(body):
    """Whether the deletion of a database left something only because the store gave no answer."""
    a = json.loads(body); errors = a.get('errors')
    return a['error'] == 'Partial deletion - some files could not be deleted' and bool(errors) and all('request send failed' in e for e in errors)

def looked_in_vain(message, database, before):
    """Whether the server says that the store gave no answer, in the line with this message that it has written since `before`. It can come after the answer."""
    end = time.time() + 5
    while True:
        with open(root + '/log', 'rb') as log: log.seek(before); text = log.read().decode(errors='replace')
        lines = [l for l in text.splitlines(True) if l.endswith('\n') and f'"{message}"' in l and f'"{database}"' in l]
        if lines: return 'request send failed' in lines[-1]
        assert time.time() < end, ('no line in the log', message, database); time.sleep(0.02)

def finish(kind, r, again):
    """Asks until the delete is confirmed. Only a server that is away or busy may need more than one question."""
    end = time.time() + 60; cut = 0
    while True:
        before = os.path.getsize(root + '/log'); status, body = delete(kind, r)
        trace.append((round(time.time() - began, 3), kind, status, body[:300]))
        # Files that are in use stay, and the answer says so.
        if status == 200 and b'"skipped_reason"' in body: status = 503
        if status == 200 or (kind == 'base' and status == 404 and again): confirmed[kind] = True; return True
        if status == 0: return False
        # DuckDB got no answer from the store at any try, or a part of one. A file that is not there is another error.
        if far and status == 500 and b'Failed to find affected files' in body and (lossy_store.no_answer(body.decode(errors='replace')) or b'request send failed' in body): status = 503
        # The same for a file of a database. It can be gone all the same, and with the last one the database.
        if far and kind == 'base' and status == 500 and only_cut(body):
            cut += 1; stats['cut'] += 1; again = True
            assert cut <= MOST_CUT, ('the deletion does not end', body)
            status = 503
        # A look before anything is deleted, whose reason is only in the log.
        if far and kind == 'base' and status == 500 and json.loads(body) in ({'error': 'Failed to check database'}, {'error': 'Failed to list database files'}) and looked_in_vain(json.loads(body)['error'], f'base{r}', before):
            cut += 1; stats['cut'] += 1; assert cut <= MOST_CUT, ('the deletion does not begin', body)
            status = 503
        assert status in (207, 409, 503), (kind, status, body)
        assert time.time() < end, (kind, status, body)
        stats['asked_again'] += 1; time.sleep(0.05)

def jobs_left():
    if far: return [k for k in far.keys('here/_compaction_state/') if k.endswith('.json')]
    return [p for p, _, names in os.walk(root + '/data/arc/_compaction_state') for f in names if f.endswith('.json')]
def files_of(db):
    if far: return [k for k in far.keys(f'here/{db}/') if k.endswith('.parquet')]
    return [os.path.join(p, f) for p, _, names in os.walk(f'{root}/data/arc/{db}') for f in names if f.endswith('.parquet')]

def cycle():
    """One cycle after the end of the open jobs, which has to succeed."""
    end = time.time() + 60
    while True:
        status, body = ask('POST', '/api/v1/compaction/trigger?wait=60s', wait=90)
        if status == 200:
            c = json.loads(body); fine = c['status'] == 'completed' and c['failed_batches'] == 0
            # In the store a listing or a job can get no answer. The next cycle does the rest.
            assert fine or far, c
            if fine and not jobs_left(): return
        assert status in (200, 202, 409, 503) and time.time() < end, (status, body, jobs_left())
        time.sleep(0.1)

began = time.time()
try:
    start()
    status, body = ask('POST', '/api/v1/retention', json.dumps({'name': 'p', 'database': 'db', 'measurement': 'old', 'retention_days': KEPT_DAYS, 'buffer_days': 0, 'is_active': True}))
    assert status in (200, 201), (status, body); policy = json.loads(body)['id']
    for r in range(ROUNDS):
        trace.clear(); began = time.time()
        confirmed.update(cpu=False, old=False, base=False)
        gone.update(cpu=0, old=0); write(r); settle(f'round {r}: the writes', True)
        stop, wrong = threading.Event(), []
        w = threading.Thread(target=watch, args=(stop, wrong), daemon=True); w.start()
        failed = []
        def run(kind, wait):
            time.sleep(wait)
            try: finish(kind, r, False)
            except AssertionError as e: failed.append(repr(e))
        # Most cycles have one table only, so that its jobs run at the moment of its delete.
        aim = ('cpu', 'old', 'base', None)[rnd.randrange(4)]
        scope = {'cpu': '?database=db&measurement=cpu', 'old': '?database=db&measurement=old', 'base': f'?database=base{r}', None: ''}[aim]
        # The deletes begin while a job reads its files, or between its manifest and the removal of its old files.
        at_manifest = rnd.random() < 0.4
        trace.append((round(time.time() - began, 3), 'cycle', scope, 'deletes at a manifest' if at_manifest else 'deletes at any time'))
        status, body = ask('POST', '/api/v1/compaction/trigger' + scope); assert status == 200, (status, body)
        until = time.time() + 5
        while at_manifest and not jobs_left() and time.time() < until: time.sleep(0.001)
        most = 0.03 if at_manifest else 0.5
        deletes = [threading.Thread(target=run, args=(k, rnd.random() * most)) for k in ('cpu', 'old', 'base')]
        for d in deletes: d.start()
        if r % 4 == 3:
            for d in deletes: d.join()
        else:
            time.sleep(rnd.random() * (most + 0.5))
            live.kill(); live.wait(); stats['killed'] += 1; stats['open_jobs'] += bool(jobs_left())
            done = sum(confirmed[k] for k in ('cpu', 'old', 'base'))
            stats['confirmed_before_the_kill'] += done; stats['in_the_middle'] += 3 - done
            for d in deletes: d.join()
            trace.append((round(time.time() - began, 3), 'killed', dict(confirmed), jobs_left()))
            start()
        assert not failed, failed
        settle(f'round {r}: after the kill')
        if confirmed['base']: assert not files_of(f'base{r}'), ('a deleted database is back', files_of(f'base{r}')[:3])
        for k in ('cpu', 'old', 'base'):
            if not confirmed[k]: assert finish(k, r, True), k
        settle(f'round {r}: all deleted'); cycle(); settle(f'round {r}: one more cycle')
        stop.set(); w.join(); assert not wrong, wrong
        assert not files_of(f'base{r}'), ('a deleted database is back', files_of(f'base{r}')[:3])
        if os.environ.get('VERBOSE'): print(r, *(f'{t[1]} {t[0]}' for t in trace), 'end %.1f s' % (time.time() - began), flush=True)
    if far:
        # The store takes the new file and is silent from then on. The answer must not say that nothing was deleted.
        far.proxy.faults = False
        for table, where, rest in (('half', 'gone = true', ROWS // 5 - ROWS // 15), ('none', 'id >= 0', 0)):
            assert ask('POST', '/write?db=lost', '\n'.join(lines(table, 1, 0)[::5]))[0] == 204  # One hour, so one file.
            assert ask('POST', '/api/v1/write/line-protocol/flush')[0] == 200
            order = json.dumps({'database': 'lost', 'measurement': table, 'where': where, 'confirm': True})
            far.proxy.last = lambda line: line.startswith(b'POST') and b'_rewrite_' in line and b'uploadId' in line
            status, body = ask('POST', '/api/v1/delete', order, wait=120); assert far.proxy.is_cut
            assert status == 503 and b'it is not known yet whether the rows of' in body and json.loads(body)['deleted_count'] == 0, (status, body)
            far.proxy.mend(); end = time.time() + 60
            while True:
                status, body = ask('POST', '/api/v1/delete', order, wait=120)
                if status == 200: break
                assert status == 503 and time.time() < end, (status, body); time.sleep(0.2)
            assert json.loads(body)['deleted_count'] == 0, body
            n = count(table, 'lost'); assert n[0] == n[1] == rest and n[2] == 0, (table, n)
    # Neither the log nor a job that is left may bring anything back.
    live.kill(); live.wait(); start(); settle('the last start'); time.sleep(0.5); cycle(); settle('the end')
    for r in range(ROUNDS): assert not files_of(f'base{r}') and count('m', f'base{r}') == (0, 0, 0, 0), r
    left = [e.name for e in os.scandir(root + '/data/compaction') if e.is_dir()] if os.path.isdir(root + '/data/compaction') else []
    assert not left, left
    live.terminate(); assert live.wait(40) == 0
    # A delete in the store takes too long to be over before the kill.
    assert ROUNDS < 8 or (stats['open_jobs'] and stats['in_the_middle'] and (far or stats['confirmed_before_the_kill'])), ('the kills missed', stats)
    if far: print(far.proxy.summary()); assert far.proxy.lost_writes
    print('ok rounds=%d seed=%d kept=%d %s' % (ROUNDS, SEED, sum(keep.values()), stats))
except BaseException:
    print('FAILED seed=%d, files in %s, confirmed %s' % (SEED, root, confirmed), *trace, sep='\n  ', file=sys.stderr); raise
finally:
    if live and live.poll() is None: live.kill()
shutil.rmtree(root)
