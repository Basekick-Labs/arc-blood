"""The last request for a data file on S3 arrives late, and nobody answers the questions about it meanwhile.

    python3 -B scripts/late_upload.py target/arc SMALL_DIRECTORY

SMALL_DIRECTORY is on a small file system of its own, which this fills: the write-ahead log is there. Needs SeaweedFS
(scripts/fetch-seaweedfs.sh). Each row has to be there once, in the first three cases:

- `noted`: the log has a note of the file (an intent) from before the write.
- `full`: it has none, because the disk was full just then.
- `killed`: as `full`, but the disk has space again before storage answers, and then the server is killed.
- `unnoted`: as `full`, and the server is killed while the disk is full. Nothing knows of the file then. This is the exception in
  docs/spec/ingest.md: its rows are there twice. No row is lost, and no other one is there twice.
"""
import http.client, json, os, shutil, socket, subprocess, sys, tempfile, threading, time
import lossy_store

BIN, SMALL = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
assert shutil.disk_usage(SMALL).total < 1 << 30, 'this fills the file system of the second argument: use a small one'
UNSURE = 'Cannot tell whether a file is stored'


class Silent(lossy_store.Proxy):
    """With `hold` it keeps back the last request of each data file, and answers nothing else about one."""
    hold, held, asked = False, [], 0

    def serve(self, client):
        if not self.hold: return super().serve(client)
        try:
            with client:
                data = b''
                while b'\r\n\r\n' not in data:
                    more = client.recv(65536)
                    if not more: return
                    data += more
                head, body = data.split(b'\r\n\r\n', 1); line = head.split(b'\r\n')[0].decode(); method, target = line.split(' ')[:2]
                size = next((int(x.split(b':')[1]) for x in head.split(b'\r\n') if x.lower().startswith(b'content-length:')), 0)
                while len(body) < size:
                    more = client.recv(1 << 20)
                    if not more: return
                    body += more
                if '.parquet' in target and '_schema' not in target:
                    if method == 'POST' and 'uploadId=' in target: self.held.append((head, body)); return
                    if method not in ('POST', 'PUT'): self.asked += 1; return
                client.sendall(self.forward(head, body))
        except OSError: pass

    def forward(self, head, body):
        lines = [x for x in head.split(b'\r\n') if not x.lower().startswith(b'connection:')]
        with socket.create_connection(('127.0.0.1', self.to), timeout=60) as store:
            store.sendall(b'\r\n'.join(lines + [b'Connection: close', b'', b'']) + body)
            return b''.join(iter(lambda: store.recv(1 << 20), b''))


lossy_store.Proxy = Silent
far = lossy_store.LossyStore(1); proxy = far.proxy; live = None


def ask(path, body=None):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=30)
    try: c.request('GET' if body is None else 'POST', path, body, {'content-type': 'application/json'}); a = c.getresponse(); return a.status, a.read().decode()
    finally: c.close()

def until(what, check, seconds=60):
    end = time.monotonic() + seconds
    while not check():
        assert live.poll() is None, ('the server ended', open(d + '/out').read()[-2000:])
        assert time.monotonic() < end, ('not in time', what, open(d + '/out').read()[-3000:])
        time.sleep(.05)

def wait(check, seconds):
    end = time.monotonic() + seconds
    while time.monotonic() < end and not check(): time.sleep(.05)
    return check()

def start():
    global live
    live = subprocess.Popen([BIN], cwd=d, env=env, stdin=subprocess.DEVNULL, stdout=open(d + '/out', 'ab'), stderr=subprocess.STDOUT)
    def ready():
        try: return ask('/ready')[0] == 200
        except (OSError, http.client.HTTPException): return False
    until('ready', ready)

def rows():
    status, text = ask('/api/v1/query', json.dumps({'sql': 'SELECT count(*), count(DISTINCT id) FROM k.m'})); assert status == 200, text
    return tuple(json.loads(text)['data'][0])

def write(ids): return ask('/write?db=k&precision=s', '\n'.join('m id=%di %d' % (i, 1_700_000_000 + i % 1000) for i in ids))[0]

def fill():
    with open(small + '/ballast', 'ab', buffering=0) as f:
        for size in (1 << 20, 4096, 512):
            try:
                while f.write(bytes(size)) == size: pass
            except OSError: pass


try:
    for case in ('noted', 'full', 'killed', 'unnoted'):
        d, small = tempfile.mkdtemp(prefix='arc-late-'), tempfile.mkdtemp(prefix='arc-late-', dir=SMALL); port = lossy_store.free_port(); name = os.path.basename(d)
        env = {'PATH': '/usr/bin:/bin', 'HOME': d, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_AUTH_ENABLED': 'false', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(port), 'ARC_STORAGE_LOCAL_PATH': d + '/data',
               'ARC_AUTH_DB_PATH': d + '/arc.db', 'ARC_WAL_ENABLED': 'true', 'ARC_WAL_ACK_MODE': 'durable', 'ARC_WAL_DIRECTORY': small + '/wal', 'ARC_WAL_DISK_PRESSURE_ENABLED': 'false', 'ARC_WAL_RECOVERY_INTERVAL_SECONDS': '1',
               'ARC_COMPACTION_ENABLED': 'false', 'ARC_COMPACTION_TEMP_DIRECTORY': d + '/jobs', 'ARC_DATABASE_TEMP_DIRECTORY': d + '/tmp', 'ARC_INGEST_MAX_BUFFER_AGE_MS': '4000', **far.settings(name)}
        proxy.hold, proxy.held, proxy.asked = False, [], 0; start()
        assert write(range(10)) == 204; until('the first file', lambda: any(k.startswith('k/m/') for k in far.keys(name + '/')))
        ids = list(range(1000, 1100)); assert write(ids) == 204; proxy.hold = True
        if case != 'noted':
            fill()
            # There can be space left in the last block of the log.
            for i in range(2000, 3000):
                status = write([i])
                if status != 204: break
                ids.append(i)
            assert status == 503, status
        until('the last request', lambda: proxy.held)
        said = lambda text: text in open(d + '/out').read()
        if case == 'noted': until('the question of a replay', lambda: said('Storage does not say whether a file is there')); assert not said(UNSURE)
        else:
            until('the question of the flush', lambda: said(UNSURE)); assert said('has no note of a file')
            if case == 'unnoted':
                live.kill(); live.wait(); assert not said('has a note of a file now'); proxy.hold = False
            os.remove(small + '/ballast')
            # Not an error yet when it is missing: the rows say more.
            noted = case != 'unnoted' and wait(lambda: said('has a note of a file now'), 15)
        if case == 'unnoted':
            start(); once = (10 + len(ids),) * 2
            until('the replay', lambda: rows() == once)
            answer = proxy.forward(*proxy.held[0]); assert b' 200' in answer[:12], answer[:300]
            until('the late file', lambda: rows() != once); time.sleep(3)
            got = rows(); assert got[1] == once[1] and 100 <= got[0] - got[1] <= len(ids), (got, once)
            live.terminate(); assert live.wait(60) == 0
            print('ok', case, got); shutil.rmtree(d); shutil.rmtree(small); continue
        replayed = wait(lambda: said('Storage does not say whether a file is there'), 15); asked = proxy.asked
        if case == 'killed': live.kill(); live.wait()
        answer = proxy.forward(*proxy.held[0]); assert b' 200' in answer[:12], answer[:300]
        proxy.hold, before = False, os.path.getsize(d + '/out')
        if case == 'killed': start()
        want = (10 + len(ids),) * 2
        # Doubled rows come only with a replay, so it is not enough to see all of them once.
        for _ in range(16): time.sleep(.5); got = rows()
        assert got == want, (case, 'rows and different rows', got, 'instead of', want)
        assert replayed and (case == 'noted' or noted), 'no replay has asked, or the log has no note'
        with open(d + '/out') as f: f.seek(before); last = [x for x in f if '"WAL recovery ended"' in x or 'WAL recovery complete' in x]
        assert last and '"complete":"no"' not in last[-1], last[-1:]
        live.terminate(); assert live.wait(60) == 0
        print('ok', case, got, 'questions without an answer', asked); shutil.rmtree(d); shutil.rmtree(small)
finally:
    if live and live.poll() is None: live.kill(); live.wait()
    shutil.rmtree(small, ignore_errors=True)
