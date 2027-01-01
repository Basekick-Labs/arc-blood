#!/usr/bin/env python3
"""Kills the server with SIGKILL while it compacts, and counts the rows over HTTP all the time.

    python3 scripts/compact_kill.py target/arc 12 1        # rounds, seed

Each round writes a few files into each of several new days, starts a cycle, kills the server at a random moment of it, and
starts it again. From the first answer to the end, every query has to see each row once, also while jobs
run and while the next server settles what the killed one left. Every third round the signal is SIGTERM: then the server has
to end by itself with status 0 and leave no process. At the end one more cycle has to succeed and leave one file per day,
no manifest and no directory of a job. Nothing is written while
jobs run, and no schedule fires: scripts/kill_server.py and the tests of pkg/compaction_api are for that. The server uses its own temporary directory.
"""
import http.client, json, os, random, shutil, signal, socket, subprocess, sys, tempfile, threading, time

BIN, ROUNDS, SEED = os.path.realpath(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
rnd = random.Random(SEED)
DAYS, FILES, ROWS = 6, 4, 400
root = os.path.realpath(tempfile.mkdtemp(prefix='compact-kill-'))
# A name of its own, so that `children` does not find those of another test.
try: os.link(BIN, root + '/arc')
except OSError: shutil.copy(BIN, root + '/arc')
BIN = root + '/arc'
with socket.socket() as s: s.bind(('127.0.0.1', 0)); port = s.getsockname()[1]
env = {**{k: v for k, v in os.environ.items() if not k.startswith('ARC_')}, 'HOME': root, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(port),
       'ARC_AUTH_ENABLED': 'false', 'ARC_WAL_ENABLED': 'true', 'ARC_WAL_SYNC_MODE': 'fdatasync', 'ARC_INGEST_MAX_BUFFER_AGE_MS': '50',
       'ARC_COMPACTION_HOURLY_SCHEDULE': '0 0 30 2 *', 'ARC_COMPACTION_DAILY_SCHEDULE': '0 0 30 2 *', 'ARC_COMPACTION_HOURLY_MIN_FILES': '2', 'ARC_COMPACTION_DAILY_MIN_FILES': '2'}
live, written, seen, wrong, refused = None, 0, 0, [], 0

def ask(method, path, body=None, wait=60):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=wait)
    try:
        c.request(method, path, body, {'Content-Type': 'application/json'} if path.startswith('/api/v1/query') else {})
        a = c.getresponse(); return a.status, a.read()
    except (OSError, http.client.HTTPException) as e: return 0, repr(e).encode()
    finally: c.close()

def count():
    """(rows, different ids), or None while the server is away or says why it cannot tell."""
    status, body = ask('POST', '/api/v1/query', json.dumps({'sql': 'SELECT count(*), count(DISTINCT id) FROM db.cpu'}))
    if status in (0, 503): return None
    assert status == 200, (status, body[:300])
    return tuple(json.loads(body)['data'][0])

def start():
    global live
    live = subprocess.Popen([BIN], cwd=root, env=env, stdout=open(root + '/log', 'ab'), stderr=subprocess.STDOUT)
    for _ in range(400):
        if ask('GET', '/ready')[0] == 200: return
        assert live.poll() is None, 'the server ended'
        time.sleep(0.05)
    raise SystemExit('the server is not ready')

def write(round):
    global written
    for f in range(FILES):
        lines = []
        for day in range(DAYS):
            for i in range(ROWS):
                t = 1_790_000_000 // 86400 * 86400 - (round * DAYS + day + 2) * 86400 + (i % 5) * 3600 + f
                lines.append('cpu,host=h%d id=%di %d' % (i % 9, written, t * 10**9 + i)); written += 1
        status, body = ask('POST', '/write?db=db', '\n'.join(lines))
        assert status == 204, (status, body)
        time.sleep(0.12)
    settle('all rows after the writes')

def settle(what):
    """Rows show up with a flush, or after the look for old jobs. Never one too many."""
    end = time.time() + 30
    while (n := count()) != (written, written):
        assert n is None or n[0] == n[1] <= written, (what, n, written)
        assert time.time() < end, (what, n, written)
        time.sleep(0.05)

def watch(stop):
    global seen, refused
    while not stop.is_set():
        try: n = count()
        except AssertionError as e: wrong.append(e); return
        if n is None: refused += 1; time.sleep(0.01)
        else:
            seen += 1
            if n != (written, written): wrong.append((n, written))

def jobs_left(): return [p for p, _, names in os.walk(root + '/data/arc/_compaction_state') for f in names if f.endswith('.json')]
def children(): return [l for l in subprocess.run(['ps', '-axo', 'command'], capture_output=True, text=True).stdout.splitlines() if l.startswith(BIN) and 'compact' in l]
def files(): return [f for _, _, names in os.walk(root + '/data/arc/db/cpu') for f in names if f.endswith('.parquet')]

try:
    killed, manifests = 0, 0
    start()
    for r in range(ROUNDS):
        write(r)
        stop = threading.Event(); w = threading.Thread(target=watch, args=(stop,)); w.start()
        if r % 3 == 2:
            # A request that waits for its cycle must not hold up the end.
            answers = []
            waiting = threading.Thread(target=lambda: answers.append(ask('POST', '/api/v1/compaction/trigger?wait=5m', wait=100))); waiting.start()
            time.sleep(0.2 + rnd.random()); began = time.time()
            live.send_signal(signal.SIGTERM)
            assert live.wait(40) == 0, 'SIGTERM'
            assert time.time() - began < 20, 'the end took %.1f s' % (time.time() - began)
            waiting.join(); assert answers[0][0] in (0, 200, 202), answers
            assert not children(), 'a server that ended in order left a process'
        else:
            status, body = ask('POST', '/api/v1/compaction/trigger')
            assert status == 200, (status, body)
            if r % 3 == 0: time.sleep(rnd.random() * 1.2)
            else:
                # While a job is between its manifest and the removal of its old files.
                until = time.time() + 5
                while not jobs_left() and time.time() < until: time.sleep(0.001)
            live.kill(); live.wait(); killed += 1
            manifests += bool(jobs_left())
        start(); settle('round %d' % r)
        time.sleep(0.3)
        stop.set(); w.join()
        assert not wrong, wrong[:3]
    end = time.time() + 60
    while jobs_left():
        assert time.time() < end, 'a job is not settled'
        time.sleep(0.2)
    status, body = ask('POST', '/api/v1/compaction/trigger?wait=60s', wait=90)
    c = json.loads(body)
    assert status == 200 and c['status'] == 'completed' and c['failed_batches'] == 0, body
    settle('the end')
    assert len(files()) == DAYS * ROUNDS and not jobs_left(), (len(files()), jobs_left())
    left = [e.name for e in os.scandir(root + '/data/compaction') if e.is_dir()]
    assert not left, left
    live.terminate(); assert live.wait(40) == 0
    assert manifests or ROUNDS < 9, 'no kill hit a job'
    print('ok rounds=%d killed=%d with_open_jobs=%d rows=%d queries=%d without_answer=%d seed=%d' % (ROUNDS, killed, manifests, written, seen, refused, SEED))
except BaseException:
    print('FAILED seed=%d, files in %s' % (SEED, root), file=sys.stderr); raise
finally:
    if live and live.poll() is None: live.kill()
shutil.rmtree(root)
