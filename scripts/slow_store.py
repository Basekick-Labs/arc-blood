#!/usr/bin/env python3
"""Runs the server with a store that takes no files for a while, and lets many clients write.

    python3 scripts/slow_store.py target/arc

SeaweedFS (scripts/fetch-seaweedfs.sh) is the store, behind a proxy that holds the files of one database back. The answers of writes then come
late, but each comes, and none is a refusal. Meanwhile other requests are answered at once, also with more late
answers than the server has workers. A stop sends what is late without waiting. In the end every row is there once.
"""
import atexit, http.client, json, os, shutil, signal, socket, subprocess, sys, tempfile, threading, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'conformance'))
import s3

BIN, BUCKET, WRITERS = os.path.abspath(sys.argv[1]), 'slow', 300

def free_port():
    with socket.socket() as x: x.bind(('127.0.0.1', 0)); return x.getsockname()[1]

class Proxy:
    """Holds back the files of database `k` while `open` is not set: deletes in others have to write too. With `dead` those that it held go nowhere."""
    def __init__(self, to):
        self.to, self.open, self.dead = to, threading.Event(), False; self.open.set()
        self.socket = socket.create_server(('127.0.0.1', 0), backlog=200); self.port = self.socket.getsockname()[1]
        threading.Thread(target=self.run, daemon=True).start()
    def run(self):
        while True: threading.Thread(target=self.serve, args=(self.socket.accept()[0],), daemon=True).start()
    def serve(self, client):
        try:
            with client, socket.create_connection(('127.0.0.1', self.to)) as store:
                data = b''
                while b'\r\n\r\n' not in data:
                    more = client.recv(65536)
                    if not more: return
                    data += more
                head, rest = data.split(b'\r\n\r\n', 1)
                if head.startswith((b'PUT /slow/k/', b'POST /slow/k/')) and not self.open.is_set():
                    self.open.wait()
                    if self.dead: return
                lines = [x for x in head.split(b'\r\n') if not x.lower().startswith(b'connection:')]
                store.sendall(b'\r\n'.join(lines + [b'Connection: close', b'', b'']) + rest)
                def body():
                    try:
                        while more := client.recv(65536): store.sendall(more)
                    except OSError: pass
                threading.Thread(target=body, daemon=True).start()
                client.sendall(b''.join(iter(lambda: store.recv(1 << 20), b'')))
        except OSError: pass

store = s3.Store(free_port); proxy = Proxy(store.port); atexit.register(store.close)
assert store.call('PUT', '/' + BUCKET)[0] in (200, 409)
d = tempfile.mkdtemp(prefix='arc-slow-'); port = free_port(); live = None
env = {'PATH': '/usr/bin:/bin', 'HOME': d, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(port), 'ARC_AUTH_ENABLED': 'false', 'ARC_DELETE_ENABLED': 'true', 'ARC_LOG_FORMAT': 'json',
       'ARC_STORAGE_BACKEND': 's3', 'ARC_STORAGE_S3_BUCKET': BUCKET, 'ARC_STORAGE_S3_ENDPOINT': 'http://127.0.0.1:%d' % proxy.port, 'ARC_STORAGE_S3_PATH_STYLE': 'true', 'ARC_STORAGE_S3_ACCESS_KEY': s3.KEY, 'ARC_STORAGE_S3_SECRET_KEY': s3.SECRET,
       # Each write fills a buffer and takes about 54 KB. They are slowed down from 32 MB on, a quarter of the limit.
       'ARC_INGEST_MAX_BUFFER_SIZE': '500', 'ARC_INGEST_MAX_BUFFER_AGE_MS': '3600000', 'ARC_INGEST_FLUSH_TIMEOUT_SECONDS': '150', 'ARC_INGEST_MAX_BUFFERED_BYTES': '128MB', 'ARC_INGEST_FLUSH_WORKERS': '2', 'ARC_DATABASE_MAX_CONNECTIONS': '4', 'ARC_DATABASE_THREAD_COUNT': '2'}
def end():
    if live and live.poll() is None: live.kill(); live.wait()
    shutil.rmtree(d, ignore_errors=True)
atexit.register(end)

def ask(method, path, body=None, headers={}):
    """The status, the body, and how long the answer took."""
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=120); began = time.monotonic()
    try: c.request(method, path, body, headers); r = c.getresponse(); return r.status, r.read().decode(), time.monotonic() - began
    finally: c.close()
def again(c, method, path, body=None, headers={}):
    """The same over a connection that stays open: many short ones use up the ports of the machine."""
    began = time.monotonic(); c.request(method, path, body, headers); r = c.getresponse()
    return r.status, r.read().decode(), time.monotonic() - began
JSON = {'content-type': 'application/json'}
def query(sql): return ask('POST', '/api/v1/query', json.dumps({'sql': sql}), JSON)
def write(n, more={}):
    """500 rows of its own in one of eight tables."""
    return ask('POST', '/api/v1/write/line-protocol', ''.join('t%d,by=writer-%020d v=%di,w=1.5 %d\n' % (n % 8, n, n * 500 + i, 1_700_000_000_000_000_000 + n * 500 + i) for i in range(500)), {'x-arc-database': 'k', **more})
def start():
    global live
    live = subprocess.Popen([BIN], cwd=d, env=env, stdin=subprocess.DEVNULL, stdout=open(d + '/log', 'ab'), stderr=subprocess.STDOUT); began = time.monotonic()
    while True:
        assert live.poll() is None and time.monotonic() < began + 60, open(d + '/log').read()[-3000:]
        try:
            if ask('GET', '/ready')[0] == 200: return
        except OSError: pass
        time.sleep(0.05)
def stored():
    """How many rows there are, and how many different ones."""
    n = []
    for t in range(8):
        s, body, _ = query('SELECT count(*), count(DISTINCT v) FROM k.t%d' % t); assert s == 200, body
        n += json.loads(body)['data']
    return tuple(map(sum, zip(*n)))
def all_taken(c, want):
    """Waits until the server has the rows of every write that was sent to it, whether answered or not."""
    began = time.monotonic()
    while json.loads(again(c, 'GET', '/api/v1/write/line-protocol/stats')[1])['stats']['total_records'] < want:
        assert time.monotonic() < began + 20, want
        time.sleep(0.05)
def late_answers():
    """What the metric says; 0 when it is absent."""
    return sum(int(l.split()[1]) for l in ask('GET', '/metrics')[1].splitlines() if l.startswith('arc_ingest_late_answers_total '))
def writers(first, count):
    """Starts them all at once. Their answers by number, as they come."""
    got = {}
    def one(n):
        try: got[n] = write(n)
        except (OSError, http.client.HTTPException) as e: got[n] = (0, repr(e), 0)
    threads = [threading.Thread(target=one, args=(n,)) for n in range(first, first + count)]
    for t in threads: t.start()
    return threads, got

start()
# Before anything waits, no answer is late.
took = [write(n) for n in range(8)]; assert all(s == 204 for s, _, _ in took) and min(t for _, _, t in took) < 0.5 and late_answers() == 0, took
# What the deletes take later, each with something of its own.
for n in range(4):
    for db in ('rows', 'whole%d' % n): assert ask('POST', '/api/v1/write/line-protocol', 'gone%d v=1i 1700000000000000000\n' % n, {'x-arc-database': db})[0] == 204
assert ask('POST', '/api/v1/write/line-protocol/flush')[0] == 200
proxy.open.clear()
next_row, late = 8, 0
kept = http.client.HTTPConnection('127.0.0.1', port, timeout=120)
# Fills the 32 MB, and then more writes wait at once than the server has workers (24 with these settings).
for turn in range(4):
    threads, got = writers(next_row, WRITERS); next_row += WRITERS
    time.sleep(0.2)
    s, body, t = again(kept, 'POST', '/api/v1/delete', json.dumps({'database': 'rows', 'measurement': 'gone%d' % turn, 'where': 'v = 1', 'confirm': True}), JSON)
    assert s == 200 and json.loads(body)['deleted_count'] == 1, (s, body)
    s, body, whole = again(kept, 'DELETE', '/api/v1/databases/whole%d?confirm=true' % turn); assert s == 200, (s, body)
    deletes = max(t, whole)
    # Writes to a database whose files the store takes are not slowed down.
    others = [again(kept, 'POST', '/api/v1/write/line-protocol', 'cpu v=%di %d' % (n, 1_700_000_000_000_000_000 + n), {'x-arc-database': 'good'}) for n in range(20)]
    assert {s for s, _, _ in others} == {204}, others
    worst = max(t for _, _, t in others)
    assert worst < 0.5, others
    if turn == 3: assert len(got) < WRITERS, 'the deletes came after the writes'
    while any(t.is_alive() for t in threads):
        for s, body, t in (again(kept, 'GET', '/health'), again(kept, 'POST', '/api/v1/query', '{"sql": "SELECT 1"}', JSON), again(kept, 'GET', '/api/v1/databases/none')): worst = max(worst, t); assert s in (200, 404), (s, body)
        time.sleep(0.05)
    for t in threads: t.join()
    assert {s for s, _, _ in got.values()} == {204}, {s: b for s, b, _ in got.values()}
    times = sorted(t for _, _, t in got.values()); late = sum(t > 0.9 for t in times)
    print('%d writes: %d answers late, the last after %.1f s; deletes at most %.2f s, other requests %.2f s' % (WRITERS, late, times[-1], deletes, worst))
    assert times[-1] < 20 and max(worst, deletes) < 2, (times[-1], deletes, worst)
    # By then all of them meet a full buffer.
    if turn == 3: assert late == WRITERS and late_answers() >= late, (late, late_answers())
threads, got = writers(next_row, 40); next_row += 40
all_taken(kept, next_row * 500 + 8 + 4 * 20)
assert len(got) < 40, 'nobody waits'
kept.close()
began = time.monotonic(); live.send_signal(signal.SIGTERM)
for t in threads: t.join()
print('the stop answered the last after %.2f s' % (time.monotonic() - began)); assert time.monotonic() - began < 3
known = [n for n, (s, _, _) in got.items() if s == 204]; assert len(known) == 40, got
proxy.open.set()
assert live.wait(60) == 0
start()
assert stored() == (next_row * 500,) * 2, (stored(), next_row * 500)
live.send_signal(signal.SIGTERM); assert live.wait(60) == 0
print('without the log: %d rows, each once' % (next_row * 500))

# With a log that has the rows on the disk before the answer. The limit is 8 MB now.
env.update(ARC_WAL_ENABLED='true', ARC_WAL_ACK_MODE='durable', ARC_WAL_DIRECTORY=d + '/wal', ARC_INGEST_WAIT_VISIBLE_ENABLED='true', ARC_INGEST_MAX_BUFFERED_BYTES='32MB')
start(); before_log = next_row; proxy.open.clear()
threads, got = writers(next_row, WRITERS); next_row += WRITERS
for t in threads: t.join()
assert {s for s, _, _ in got.values()} == {204}, got
# A write waits for the log and then for one thing only: its visibility, 20 s, or the store, a second.
s, _, plain = write(next_row); next_row += 1; assert s == 204 and 0.9 < plain < 3, (s, plain)
s, body, seen = write(next_row, {'x-arc-wait': 'visible'}); next_row += 1
print('with the log: an answer after %.1f s, and after %.1f s with x-arc-wait' % (plain, seen))
assert s == 202 and json.loads(body)['reason'] == 'timeout' and 19 < seen < 22, (s, body, seen)
# The log has the rows of every write whose answer is late: a kill now loses none, and stores none twice.
kept = http.client.HTTPConnection('127.0.0.1', port, timeout=120)
threads, got = writers(next_row, 40); next_row += 40
all_taken(kept, (next_row - before_log) * 500); pending = 40 - len(got)
live.kill(); live.wait(); kept.close(); assert pending > 0, 'nobody waits'
for t in threads: t.join()
proxy.dead = True; proxy.open.set(); time.sleep(0.5); proxy.dead = False
start(); began = time.monotonic()
while stored()[0] < next_row * 500: assert time.monotonic() < began + 60, (stored(), next_row * 500); time.sleep(0.5)
time.sleep(2); assert stored() == (next_row * 500,) * 2, (stored(), next_row * 500)
live.send_signal(signal.SIGTERM); assert live.wait(60) == 0
print('ok: killed with %d answers pending; %d rows, each once' % (pending, next_row * 500))
