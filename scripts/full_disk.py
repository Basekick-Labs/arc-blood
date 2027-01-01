#!/usr/bin/env python3
"""Frees a full disk with what a user has for it, and queries while it is full.

    python3 scripts/full_disk.py target/arc SMALL

SMALL is a directory on a small file system of its own, such as a tmpfs of 96 MB; the test fills it to the
last byte. Everything of the server is there: data, log, arc.db and the directory for queries that need more
memory than they may have. Then queries still answer, one that has to write to that directory fails with an
error, retention and the deletes of rows and of a database free space, and writes go on.
"""
import http.client, json, os, shutil, signal, socket, subprocess, sys, tempfile, time

BIN, SMALL = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
assert shutil.disk_usage(SMALL).total < 1 << 30, 'SMALL gets filled: use a small file system'
d = tempfile.mkdtemp(prefix='arc-full-', dir=SMALL)
BALLAST = SMALL + '/arc-full-ballast'
logname = tempfile.mktemp(prefix='arc-full-', suffix='.log')
with socket.socket() as s:
    s.bind(('127.0.0.1', 0)); port = s.getsockname()[1]
env = {k: v for k, v in os.environ.items() if not k.startswith('ARC_')}
# One megabyte is kept free, so the gate closes only when the disk is really full.
# Queries get three quarters of this memory. With it the big query puts 19 to 27 MB on the disk, and finds 12 MB there later at most. With less, DuckDB
# has failed now and then for want of memory, because it could not put enough on the disk in time.
env.update(ARC_TELEMETRY_ENABLED='false', ARC_AUTH_ENABLED='false', ARC_SERVER_HOST='127.0.0.1', ARC_SERVER_PORT=str(port), ARC_STORAGE_LOCAL_PATH=d + '/data',
           ARC_AUTH_DB_PATH=d + '/arc.db', ARC_RETENTION_DB_PATH=d + '/arc.db', ARC_CONTINUOUS_QUERY_DB_PATH=d + '/arc.db', ARC_DATABASE_TEMP_DIRECTORY=d + '/spill', ARC_DATABASE_MEMORY_LIMIT='128MB', ARC_DATABASE_THREAD_COUNT='2',
           ARC_WAL_ENABLED='true', ARC_WAL_ACK_MODE='durable', ARC_WAL_DIRECTORY=d + '/wal', ARC_WAL_DISK_MIN_FREE_MB='1', ARC_DELETE_ENABLED='true', ARC_COMPACTION_ENABLED='false')
p = subprocess.Popen([BIN], cwd=d, env=env, stdout=open(logname, 'wb'), stderr=subprocess.STDOUT)

def ask(method, path, body=None, headers={}):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=60)
    try:
        c.request(method, path, json.dumps(body) if isinstance(body, dict) else body, {'Content-Type': 'application/json', **headers}); r = c.getresponse()
        return r.status, r.read().decode()
    finally: c.close()

def query(sql): s, t = ask('POST', '/api/v1/query', {'sql': sql}); return s, json.loads(t)
def query_big():
    """Without memory the query says nothing about the disk, so it runs again. It may not go on like that."""
    for _ in range(5):
        s, a = query(big)
        if 'Out of Memory' not in (a.get('error') or ''): return s, a
        print('the big query got no memory, which is not about the disk; once more:', a['error'].splitlines()[0], flush=True)
    raise AssertionError('five times in a row the big query got no memory; the disk is not the reason')
def count(table):
    s, a = query('SELECT count(*) FROM ' + table); assert s == 200, a
    return a['data'][0][0] if a['data'] else 0
def free(): return shutil.disk_usage(SMALL).free
def spilled(): return sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(d + '/spill') for f in fs)
def stored(): return sorted((os.path.join(r, f), os.path.getsize(os.path.join(r, f))) for r, _, fs in os.walk(d + '/data') for f in fs)
def delete(db, where): return ask('POST', '/api/v1/delete', {'database': db, 'measurement': 'm', 'where': where, 'confirm': True})
def write(db, start, n):
    rows = '\n'.join('m id=%di,s="%032x" %d' % (i, i * 0x9E3779B97F4A7C15 % (1 << 128), (start + i) * 1_000_000) for i in range(n))
    return ask('POST', '/api/v1/write/line-protocol', rows.encode(), {'x-arc-database': db, 'Content-Type': 'text/plain'})
def fill():
    with open(BALLAST, 'ab', buffering=0) as f:
        for size in (1 << 20, 4096, 512):
            try:
                while f.write(bytes(size)) == size: pass
            except OSError: pass
def flush(): assert ask('POST', '/api/v1/write/line-protocol/flush')[0] == 200

ok = False
try:
    for _ in range(300):
        try:
            if ask('GET', '/health')[0] == 200: break
        except OSError: pass
        assert p.poll() is None; time.sleep(.1)
    today = int(time.time() * 1000) - 3_600_000
    for db, start in (('old', 1_700_000_000_000), ('gone', today), ('rows', today), ('stay', today)):
        s, t = write(db, start, 40_000); assert s == 204, (s, t)
    flush()
    s, t = ask('POST', '/api/v1/retention', {'name': 'r', 'database': 'old', 'retention_days': 30, 'is_active': True}); assert s in (200, 201), (s, t)
    policy = json.loads(t)['id']
    # With space the big query works, and it does need the directory: see below.
    big = 'SELECT count(*) FROM (SELECT DISTINCT a.s || b.id AS k FROM stay.m a, (SELECT id FROM stay.m WHERE id < 40) b)'
    s, a = query_big(); assert s == 200 and a['data'] == [[1_600_000]], a
    fill()
    assert count('stay.m') == 40_000 and count('old.m') == 40_000
    # Without any space, and with some that is used up while the query runs.
    for room in (0, 0, 3 << 20, 12 << 20):
        with open(BALLAST, 'r+b') as f: f.truncate(os.path.getsize(BALLAST) - room)
        s, a = query_big(); assert s == 503 and 'No space left on device' in a['error'] and d not in a['error'], (room, s, a)
        assert p.poll() is None and count('stay.m') == 40_000
        fill()
    s, t = write('stay', today, 1); assert s == 503 and 'low on free space' in t, (s, t)
    # What needs space for its own records fails with an error.
    s, t = ask('POST', '/api/v1/retention', {'name': 'r2', 'database': 'old', 'retention_days': 30, 'is_active': True}); assert s == 500, (s, t)
    fill()
    s, t = ask('POST', '/api/v1/retention/%d/execute' % policy, {'dry_run': False, 'confirm': True}); assert s == 200 and json.loads(t)['deleted_count'] == 40_000, (s, t)
    assert free() > 0 and count('old.m') == 0 and count('gone.m') == 40_000
    fill()
    # To delete some rows of a file, the others go to a new one, which needs space.
    before = stored(); s, t = delete('stay', 'id < 100'); assert s == 207 and json.loads(t)['deleted_count'] == 0 and '1 of 1 files failed' in t, (s, t)
    assert stored() == before and count('stay.m') == 40_000
    # A file whose rows all match just goes.
    s, t = delete('rows', 'id >= 0'); assert s == 200 and json.loads(t)['deleted_count'] == 40_000, (s, t)
    assert free() > 0 and count('rows.m') == 0
    fill()
    s, t = ask('DELETE', '/api/v1/databases/gone?confirm=true'); assert s == 200, (s, t)
    assert free() > 0 and count('gone.m') == 0 and count('stay.m') == 40_000
    os.remove(BALLAST); end = time.time() + 30
    while (a := write('stay', today + 100_000, 10))[0] != 204: assert a[0] == 503 and time.time() < end, a; time.sleep(.2)
    flush(); assert count('stay.m') == 40_010
    s, t = delete('stay', 'id >= 100'); assert s == 200 and json.loads(t)['deleted_count'] == 39_900 and count('stay.m') == 110, (s, t)
    # What the failed queries left in that directory goes with the server, not before: docs/spec/wal.md.
    p.send_signal(signal.SIGTERM); assert p.wait(60) == 0 and spilled() == 0
    ok = True
finally:
    if p.poll() is None: p.send_signal(signal.SIGTERM)
    code = p.wait(60)
    if os.path.exists(BALLAST): os.remove(BALLAST)
    if not ok or code: print('exit', code, 'files', d, *open(logname, errors='replace').read().splitlines()[-60:], sep='\n', file=sys.stderr)
assert code == 0, code
shutil.rmtree(d); os.remove(logname)
print('ok: queries, retention and the deletes of rows and of a database on a full disk')
