#!/usr/bin/env python3
"""Kills the server with SIGKILL while the batches of one partition follow each other, with writes to the same day all the time.

    python3 scripts/compact_batches_kill.py target/arc 8 1        # rounds, seed

The batches share one position in the write-ahead log, and each deletes its files once the log is done up to there. So the kill comes
after some of them have deleted: after the first file of the first, second, third... batch, or a moment after the second has
published. Then the server starts again. Before anything else is compacted, each acknowledged row has to be there once, and a row
without an answer at most once. The rows have no tags, so no job drops a row that is there twice, and the log would say so.
At the end a cycle runs to its end, and one more start finds the same rows.
"""
import glob, http.client, json, os, random, re, shutil, signal, socket, subprocess, sys, tempfile, threading, time

BIN, ROUNDS, SEED = os.path.realpath(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
rnd = random.Random(SEED); root = os.path.realpath(tempfile.mkdtemp(prefix='compact-batches-')); FILES, ROWS = 24, 20
with socket.socket() as s: s.bind(('127.0.0.1', 0)); port = s.getsockname()[1]
env = {**{k: v for k, v in os.environ.items() if not k.startswith('ARC_')}, 'HOME': root, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(port), 'ARC_LOG_FORMAT': 'json',
       'ARC_AUTH_ENABLED': 'false', 'ARC_AUTH_DB_PATH': root + '/arc.db', 'ARC_STORAGE_LOCAL_PATH': root + '/data', 'ARC_COMPACTION_TEMP_DIRECTORY': root + '/jobs',
       'ARC_WAL_ENABLED': 'true', 'ARC_WAL_DIRECTORY': root + '/wal', 'ARC_WAL_ACK_MODE': 'durable', 'ARC_INGEST_MAX_BUFFER_AGE_MS': '1000', 'ARC_COMPACTION_MAX_FILES_PER_BATCH': '4',
       'ARC_COMPACTION_HOURLY_SCHEDULE': '0 0 30 2 *', 'ARC_COMPACTION_DAILY_SCHEDULE': '0 0 30 2 *', 'ARC_COMPACTION_DAILY_MIN_FILES': '2', 'ARC_COMPACTION_DAILY_MIN_AGE_HOURS': '1', 'ARC_COMPACTION_DAILY_SKIP_FILE_AGE_CHECK_DAYS': '1'}
live, next_id, lock, acknowledged, unsure, kills = None, 0, threading.Lock(), set(), set(), []
DAY = int(time.time()) // 86400 * 86400 - 9 * 86400

def ask(method, path, body=None, wait=90):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=wait)
    try:
        c.request(method, path, body, {'Content-Type': 'application/json'} if path.startswith('/api/v1/query') else {})
        a = c.getresponse(); return a.status, a.read()
    except (OSError, http.client.HTTPException) as e: return 0, repr(e).encode()
    finally: c.close()

def start():
    global live
    live = subprocess.Popen([BIN], cwd=root, env=env, stdout=open(root + '/log', 'ab'), stderr=subprocess.STDOUT); end = time.time() + 60
    while ask('GET', '/ready')[0] != 200: assert live.poll() is None and time.time() < end, 'the server is not ready'; time.sleep(0.05)

def write(day, n=ROWS):
    global next_id
    with lock: first = next_id; next_id += n
    ids = range(first, first + n); status, body = ask('POST', '/write?db=db', '\n'.join('t id=%di %d' % (i, (day + i % 3600) * 10**9 + i) for i in ids))
    assert status in (0, 204, 503), (status, body)
    with lock: (acknowledged if status == 204 else unsure if status == 0 else set()).update(ids)
    return status == 204

def rows_are_right(what):
    """Waits for rows that come with a flush or a replay, but never for one too many to go."""
    end = time.time() + 60
    while True:
        status, body = ask('POST', '/api/v1/query', json.dumps({'sql': 'SELECT id FROM db.t'}))
        if status == 200:
            got = [x[0] for x in json.loads(body)['data']]; there = set(got)
            assert len(got) == len(there), (what, 'rows are there twice', len(got) - len(there), sorted(x for x in there if got.count(x) > 1)[:5] if len(got) < 20000 else '')
            assert there <= acknowledged | unsure, (what, 'unknown rows')
            if acknowledged <= there: return
            missing = sorted(acknowledged - there)
        else: assert status == 503, (status, body); missing = body
        assert time.time() < end, (what, 'rows are missing', len(missing), missing[:5]); time.sleep(0.1)

def said(text): return open(root + '/log', errors='replace').read().count(text)

try:
    start()
    for turn in range(ROUNDS):
        day = DAY - turn * 86400; where = root + '/data/db/t/' + time.strftime('%Y/%m/%d', time.gmtime(day))
        for _ in range(FILES):
            assert write(day); status, body = ask('POST', '/api/v1/write/line-protocol/flush'); assert status == 200, body
        stop = threading.Event()
        def writer():
            # Into the same day, so that the newest files of the list have rows that the log is not done with.
            while not stop.is_set(): write(day, 3); time.sleep(0.02)
        writers = [threading.Thread(target=writer) for _ in range(2)]
        for w in writers: w.start()
        time.sleep(1.5); jobs, old = said('"Compacted files"'), set(glob.glob(where + '/*/*.parquet')); batch = 1 + turn % 4
        status, body = ask('POST', '/api/v1/compaction/trigger?tier=daily'); assert status == 200, (status, body); end = time.time() + 60
        published = lambda: len(glob.glob(where + '/*_daily*.parquet')); gone = lambda: sum(not os.path.exists(f) for f in old)
        if turn % 3 == 2:
            while published() < 2: assert time.time() < end, 'no second batch'; time.sleep(0.001)
            time.sleep(rnd.random() * 0.05); how = 'after the second output'
        else:
            while gone() < 4 * (batch - 1) + 1: assert time.time() < end, ('batch %d deletes nothing' % batch, gone()); time.sleep(0.001)
            how = 'in the deletes of batch %d' % batch
        live.send_signal(signal.SIGKILL); live.wait(); kills.append((how, gone(), published())); stop.set()
        for w in writers: w.join()
        start(); rows_are_right('round %d, killed %s' % (turn, how))
    # Everything, to the end.
    end = time.time() + 120
    while True:
        status, body = ask('POST', '/api/v1/compaction/trigger?tier=daily&wait=60s')
        if status == 200 and json.loads(body).get('status') == 'completed' and not glob.glob(root + '/data/_compaction_state/**/*.json', recursive=True): break
        assert time.time() < end, (status, body[:400]); time.sleep(0.5)
    rows_are_right('after a whole cycle'); live.terminate(); assert live.wait(60) == 0; start(); rows_are_right('after the last start')
    assert not re.search(r'"repeated_rows":[1-9]', open(root + '/log', errors='replace').read()), 'a job found rows that were there twice'
    print('ok: %d kills, %d rows, %d without an answer' % (len(kills), len(acknowledged), len(unsure))); print(*kills, sep='\n')
except BaseException:
    print('seed', SEED, 'kills', kills, 'files in', root, file=sys.stderr); print(open(root + '/log', errors='replace').read()[-3000:], file=sys.stderr); raise
finally:
    if live and live.poll() is None: live.kill(); live.wait()
    if sys.exc_info()[0] is None: shutil.rmtree(root, ignore_errors=True)
