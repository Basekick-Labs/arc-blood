#!/usr/bin/env python3
"""An upload to S3 that arrives long after the server that sent it was killed must not bring rows back.

    python3 scripts/cq_late_upload.py target/arc

A continuous query publishes its output. The request that makes the file appear is held back on the way, and the server is
killed. The next start publishes the run. All of its rows are deleted, and only then the old request arrives.
"""
import http.client, json, os, shutil, socket, subprocess, sys, tempfile, threading, time, urllib.parse
import lossy_store
from lossy_store import s3

BIN = os.path.realpath(sys.argv[1]); ROWS = 100; T0 = 1_772_323_200
root = tempfile.mkdtemp(prefix='cq-late-'); store = lossy_store.LossyStore(1); port = lossy_store.free_port(); s3.give_extensions(root)
env = {**{k: v for k, v in os.environ.items() if not k.startswith('ARC_')}, 'HOME': root, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_AUTH_ENABLED': 'false', 'ARC_DELETE_ENABLED': 'true', 'ARC_COMPACTION_ENABLED': 'false',
       'ARC_CONTINUOUS_QUERY_ENABLED': 'true', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(port), **store.settings('p')}
live = None

def ask(method, path, body=None):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=120)
    try:
        c.request(method, path, body if isinstance(body, str) else json.dumps(body) if body else None, {**({'x-arc-database': 'db'} if '/write' in path else {}), 'Content-Type': 'text/plain' if isinstance(body, str) else 'application/json'})
        a = c.getresponse(); return a.status, a.read()
    except (OSError, http.client.HTTPException) as e: return 0, repr(e).encode()
    finally: c.close()

def rows():
    end = time.time() + 60
    while True:
        status, body = ask('POST', '/api/v1/query', {'sql': 'SELECT count(*), count(DISTINCT id) FROM db.out'})
        # It may not have settled the runs yet.
        if status != 503 or time.time() > end: break
        time.sleep(.1)
    assert status == 200, (status, body)
    # Without any file there is no table, and then no row either.
    return (json.loads(body)['data'] or [[0, 0]])[0]

def start():
    global live
    live = subprocess.Popen([BIN], cwd=root, env=env, stdout=open(root + '/log', 'ab'), stderr=subprocess.STDOUT); end = time.time() + 60
    while ask('GET', '/ready')[0] != 200: assert live.poll() is None and time.time() < end, 'the server does not start'; time.sleep(.05)

def run(): return ask('POST', '/api/v1/continuous_queries/1/execute', {'start_time': '2026-03-01T00:00:00Z', 'end_time': '2026-03-01T01:00:00Z'})

held, arrive, arrived, line_held = threading.Event(), threading.Event(), threading.Event(), []
def wait(line):
    """Holds the first request that completes a file of the output."""
    if line.startswith(b'POST') and b'/p/db/out/' in line and b'uploadId=' in line and not held.is_set():
        line_held.append(line); held.set(); arrive.wait()
    return 0
def answered(line):
    """The store has answered this request."""
    if line in line_held: arrived.set()
try:
    start()
    assert ask('POST', '/api/v1/write/line-protocol', '\n'.join(f'cpu id={i}i {(T0 + i) * 10**9}' for i in range(ROWS)))[0] == 204
    assert ask('POST', '/api/v1/write/line-protocol/flush')[0] == 200
    status, body = ask('POST', '/api/v1/continuous_queries', {'name': 'q', 'database': 'db', 'source_measurement': 'cpu', 'destination_measurement': 'out', 'interval': '1h', 'is_active': True,
        'query': 'SELECT time, id FROM db.cpu WHERE time >= {start_time} AND time < {end_time}'}); assert status == 201, (status, body)
    store.proxy.wait, store.proxy.last = wait, answered
    t = threading.Thread(target=run); t.start(); assert held.wait(60), 'no output was published'
    live.kill(); live.wait(); t.join()
    start()
    assert list(rows()) == [ROWS, ROWS], rows()
    status, body = ask('POST', '/api/v1/delete', {'database': 'db', 'measurement': 'out', 'where': 'id >= 0', 'confirm': True}); assert status == 200 and json.loads(body)['deleted_count'] == ROWS, (status, body)
    assert list(rows()) == [0, 0], rows()
    # The old file is gone, and so is the record of the delete, which would take a file of this name away again.
    name = urllib.parse.unquote(line_held[0].split(b' ')[1].decode().partition('?')[0]).partition('/p/db/out/')[2]; end = time.time() + 60
    while name in store.keys('p/db/out/') or store.keys('p/_compaction_state/'): assert time.time() < end, 'the delete does not end'; time.sleep(.2)
    arrive.set(); assert arrived.wait(30), 'the late request did not reach the store'
    assert name not in store.keys('p/db/out/'), 'the late upload has made its file'
    live.kill(); live.wait(); start()
    assert list(rows()) == [0, 0], ('deleted rows are back', rows())
    print('ok: the late upload changed nothing')
except BaseException:
    print(open(root + '/log').read()[-3000:]); raise
finally:
    arrive.set()
    if live: live.kill()
    shutil.rmtree(root, ignore_errors=True)
