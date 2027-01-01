#!/usr/bin/env python3
"""Runs the server with local data and files of the same tables in a cold store on S3.

    python3 scripts/cold_store.py target/arc

SeaweedFS (scripts/fetch-seaweedfs.sh) is the store, behind a proxy that can refuse, or accept and stay silent. No files
are moved by the server yet, so this script moves them as docs/spec/tiering.md says. Every row has to be there once, also
without a license and with tiering off. Without the store local data stays available, and a query that
needs something from it is refused and never answered in part. No key, bucket or address may show up in an answer, and no key in the log.
"""
import hashlib, atexit, http.client, http.server, json, os, shutil, signal, socket, ssl, subprocess, sys, tempfile, threading, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'conformance'))
import s3

BIN = os.path.abspath(sys.argv[1])
CLI = os.environ.get('DUCKDB') or os.path.join(os.path.dirname(BIN), 'duckdb-cli')
BUCKET, PREFIX = 'coldcanary', 'arc/x'
KEY, SECRET, TOKEN = 'KEYCANARY', 'SECRETCANARY', 'TOKENCANARY'

def free_port():
    with socket.socket() as x: x.bind(('127.0.0.1', 0)); return x.getsockname()[1]

class Proxy:
    """mode: pass, refuse (closes at once) or silent (takes the request and says nothing)."""
    def __init__(self, to, tls=None):
        self.tls = tls
        self.to, self.mode, self.held, self.paths = to, 'pass', [], []
        self.socket = socket.create_server(('127.0.0.1', 0), backlog=100); self.port = self.socket.getsockname()[1]
        threading.Thread(target=self.run, daemon=True).start()
    def run(self):
        while True: threading.Thread(target=self.serve, args=(self.socket.accept()[0],), daemon=True).start()
    def serve(self, client):
        try:
            if self.tls: client = self.tls.wrap_socket(client, server_side=True)
            if self.mode == 'silent': self.held.append(client); return
            with client:
                if self.mode == 'refuse': return
                data = b''
                while b'\r\n\r\n' not in data:
                    more = client.recv(65536)
                    if not more: return
                    data += more
                head = data.split(b'\r\n\r\n', 1)[0]; self.paths.append(head.split(b'\r\n')[0].decode())
                lines = [x for x in head.split(b'\r\n') if not x.lower().startswith(b'connection:')]
                with socket.create_connection(('127.0.0.1', self.to), timeout=60) as store:
                    store.sendall(b'\r\n'.join(lines + [b'Connection: close', b'', b'']))
                    client.sendall(b''.join(iter(lambda: store.recv(1 << 20), b'')))
        except OSError: pass

class Service(http.server.BaseHTTPRequestHandler):
    """Gives keys as the credential service of a container does, or refuses."""
    status, life, given = 200, 3600, 0
    def do_GET(self):
        Service.given += 1
        body = json.dumps({'AccessKeyId': KEY, 'SecretAccessKey': SECRET, 'Token': TOKEN, 'Expiration': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(time.time() + self.life))} if self.status == 200 else {}).encode()
        self.send_response(self.status); self.send_header('Content-Length', str(len(body))); self.end_headers(); self.wfile.write(body)
    def log_message(self, *_): pass

store = s3.Store(free_port, [(KEY, SECRET)]); proxy = Proxy(store.port)
assert store.call('PUT', '/' + BUCKET)[0] in (200, 409)
service = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Service); threading.Thread(target=service.serve_forever, daemon=True).start()
d = tempfile.mkdtemp(prefix='arc-cold-'); data = d + '/data/arc'; port = free_port(); live = None; heard = []
base = {'PATH': '/usr/bin:/bin', 'HOME': d, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(port), 'ARC_AUTH_ENABLED': 'false', 'ARC_STORAGE_LOCAL_PATH': data, 'ARC_DATABASE_THREAD_COUNT': '4'}
COLD = 'ARC_TIERED_STORAGE_COLD_'
cold = {COLD + 'ENABLED': 'true', COLD + 'S3_BUCKET': BUCKET, COLD + 'S3_PREFIX': PREFIX, COLD + 'S3_ENDPOINT': 'http://127.0.0.1:%d' % proxy.port, COLD + 'S3_PATH_STYLE': 'true'}
fixed = {COLD + 'S3_ACCESS_KEY': KEY, COLD + 'S3_SECRET_KEY': SECRET}
tiering = {'ARC_TIERED_STORAGE_ENABLED': 'true'}
atexit.register(lambda: live and live.poll() is None and live.kill())

# One connection for each thread and server: thousands would use up the ports of the machine.
kept = threading.local()
def ask(method, path, body=None, headers={}):
    if getattr(kept, 'server', None) is not live: kept.line, kept.server = http.client.HTTPConnection('127.0.0.1', port, timeout=60), live
    try: kept.line.request(method, path, body, headers); r = kept.line.getresponse(); text = r.read().decode(errors='replace'); heard.append(text); return r.status, text
    except BaseException: kept.line.close(); kept.server = None; raise
def query(sql):
    status, text = ask('POST', '/api/v1/query', json.dumps({'sql': sql}), {'content-type': 'application/json'})
    return status, json.loads(text)
def rows_or_end(sql):
    try: query(sql)
    except (OSError, http.client.HTTPException, ValueError): pass
def rows(sql):
    status, o = query(sql); assert status == 200, (status, o); return o['data']
def spawn(env):
    global live
    live = subprocess.Popen([BIN], cwd=d, env={**base, **env}, stdin=subprocess.DEVNULL, stdout=open(d + '/log', 'ab'), stderr=subprocess.STDOUT)
def start(env):
    """Starts the server, and returns how long it took."""
    spawn(env); began = time.monotonic()
    while True:
        assert live.poll() is None and time.monotonic() < began + 60, said()[-3000:]
        try:
            if ask('GET', '/ready')[0] == 200: return time.monotonic() - began
        except OSError: pass
        time.sleep(0.05)
def stop(most=10):
    began = time.monotonic(); live.send_signal(signal.SIGTERM); assert live.wait(60) == 0; took = time.monotonic() - began
    assert took < most, 'the server took %.1f s to end' % took
def said(): return open(d + '/log', errors='replace').read()
def until(what, good, most=30):
    end = time.monotonic() + most
    while not good():
        assert time.monotonic() < end and live.poll() is None, 'waited for: ' + what
        time.sleep(0.1)
def files(table, db='k'): return sorted(os.path.relpath(os.path.join(r, x), '%s/%s/%s' % (data, db, table)) for r, _, fs in os.walk('%s/%s/%s' % (data, db, table)) for x in fs if x.endswith('.parquet'))

# Six hours in "both", of which four become cold, and in "far", all of them. "near" stays. The database "gone" has three in "a", of which two
# become cold, and two in "b", which both do. In "spoke" the directory of one cold table is inside that of another. In "aged" all
# files become cold, and the list says of all but the last how old they are.
start({})
for i in range(6):
    for table in ('both', 'far', 'near'): assert ask('POST', '/api/v1/write/line-protocol', '%s v=%di %d\n' % (table, i, 1_700_000_000_000_000_000 + i * 3_600_000_000_000), {'x-arc-database': 'k'})[0] == 204
    for table in ('a', 'b')[:max(0, 3 - i)]: assert ask('POST', '/api/v1/write/line-protocol', '%s v=%di %d\n' % (table, i, 1_700_000_000_000_000_000 + i * 3_600_000_000_000), {'x-arc-database': 'gone'})[0] == 204
    if i < 3: assert ask('POST', '/api/v1/write/line-protocol', 't v=%di %d\n' % (i, 1_700_000_000_000_000_000 + i * 3_600_000_000_000), {'x-arc-database': 'aged'})[0] == 204
    assert ask('POST', '/api/v1/write/line-protocol/flush')[0] == 200
# A column that is a text in cold storage, and a number in the file that stays.
for lines in ('mixed v="9" 1700000000000000000', 'mixed v=95i 1700007200000000000', '\n'.join('mixed v=%di %d' % (v, 1_700_010_800_000_000_000 + v) for v in (10, 9, 100))):
    assert ask('POST', '/api/v1/write/line-protocol', lines, {'x-arc-database': 'k'})[0] == 204 and ask('POST', '/api/v1/write/line-protocol/flush')[0] == 200
assert ask('POST', '/api/v1/write/line-protocol', 'db v=1i 1700000000000000000', {'x-arc-database': 'spoke'})[0] == 204 and ask('POST', '/api/v1/write/line-protocol/flush')[0] == 200
stop()
COLUMNS = {'mixed': ['[{"name":"v","kind":"string"}]', '[{"name":"v","kind":"int64"}]']}
def schema_id(columns): return hashlib.sha256(columns.encode()).hexdigest()[:32]
for db, table, count in (('k', 'both', 4), ('k', 'far', 6), ('k', 'mixed', 2), ('gone', 'a', 2), ('gone', 'b', 9), ('spoke', 'db', 1), ('spoke', 'db/m', 1), ('aged', 't', 3)):
    if table == 'db/m':
        for key in files('db', 'spoke'): os.makedirs(os.path.dirname('%s/spoke/db/m/%s' % (data, key))); shutil.copy('%s/spoke/db/%s' % (data, key), '%s/spoke/db/m/%s' % (data, key))
    os.makedirs(os.path.dirname('%s/_arc_tiering/files/%s/%s' % (data, db, table)), exist_ok=True); entries = []
    for n, key in enumerate(files(table, db)[:count]):
        path = '%s/%s/%s/%s' % (data, db, table, key); body = open(path, 'rb').read()
        name = '%s/%s/%s-abcd1234.parquet' % (db, table, key[:-len('.parquet')])
        assert store.call('PUT', '/%s/%s/%s' % (BUCKET, PREFIX, name), body)[0] == 200
        # Another program's files, whose prefix starts with ours.
        assert store.call('PUT', '/%s/%sy/%s' % (BUCKET, PREFIX, name), b'not parquet')[0] == 200
        if n: os.remove(path)               # the first hot copy is left, as after a kill
        entries.append({'key': key, 'tag': 'abcd1234', 'state': 'cold', 'size': len(body), 'since': 0})
        if db == 'aged' and n < 2: entries[-1].update(rows=1, newest_us=1_700_000_000_000_000 + n * 3_600_000_000)
    listed = {'version': 1, 'files': entries, 'drop': []}
    if table in COLUMNS:
        listed['schemas'] = [{'id': schema_id(c), 'columns': json.loads(c)} for c in COLUMNS[table]]
        for e, c in zip(entries, COLUMNS[table]): e['schema'] = schema_id(c)
    json.dump(listed, open('%s/_arc_tiering/files/%s/%s.json' % (data, db, table), 'w'))

ALL = [[6, 6, 15]]
def count(table): return 'SELECT count(*), count(DISTINCT v), sum(v) FROM k.' + table
def whole():
    for table in ('both', 'far', 'near'): assert rows(count(table)) == ALL, (table, rows(count(table)))
    assert rows("SELECT v FROM k.both WHERE time >= '2023-11-15 00:00:00' AND time < '2023-11-15 01:00:00'") == [[2]]
def without(most=8, why='cold storage, which has files of this table, cannot be read', tables=('both', 'far')):
    """Local data is there, and the others are refused."""
    assert rows(count('near')) == ALL and ask('GET', '/health')[0] == 200 and ask('GET', '/ready')[0] == 200
    for table in tables:
        began = time.monotonic(); status, o = query(count(table)); took = time.monotonic() - began
        assert status == 503 and not o.get('data') and why in o['error'] and took < most, (table, status, o, took)

for what, env in [('no license', {**cold, **fixed, **tiering}), ('tiering off', {**cold, **fixed}), ('keys from the environment', {**cold, 'AWS_ACCESS_KEY_ID': KEY, 'AWS_SECRET_ACCESS_KEY': SECRET}),
                  ('keys from a service', {**cold, 'AWS_CONTAINER_CREDENTIALS_FULL_URI': 'http://127.0.0.1:%d/keys' % service.server_port})]:
    before = len(said()); start(env); whole(); until('the look', lambda: 'Cold storage answers' in said()[before:]); stop(); print('ok:', what)

# The store goes away, and comes back. Without the file cache each query needs it.
uncached = {'ARC_DATABASE_EXTERNAL_FILE_CACHE': 'false'}
start({**cold, **fixed, **uncached})
proxy.mode = 'refuse'; without(); proxy.mode = 'silent'
without(40, tables=('both',))
proxy.mode = 'pass'; until('the cold rows', lambda: query(count('far'))[0] == 200); whole()
# The end of the server does not wait for a store that hangs, nor for a query that does.
proxy.mode = 'silent'; held = len(proxy.held); threading.Thread(target=lambda: rows_or_end(count('far')), daemon=True).start()
time.sleep(1); assert len(proxy.held) > held, 'the query does not hang'; stop(45); print('ok: the store goes away and comes back')

# DuckDB asks once for size and ETag of an object, and not in each query, also in one that reads files on the disk too.
def asked(what):
    """The methods of the requests for data files during this."""
    before = len(proxy.paths); what(); return sorted({p.split(' ')[0] for p in proxy.paths[before:] if '.parquet' in p})
proxy.mode = 'pass'
def far_object(n): return '/%s/%s/k/far/%s-abcd1234.parquet' % (BUCKET, PREFIX, far_keys[n][:-len('.parquet')])
far_keys = [e['key'] for e in json.load(open(data + '/_arc_tiering/files/k/far.json'))['files']]; was = [store.call('GET', far_object(n))[1] for n in (0, 1)]
for cache in ('true', 'false'):
    start({**cold, **fixed, 'ARC_DATABASE_EXTERNAL_FILE_CACHE': cache}); first, again = asked(whole), asked(whole)
    assert 'HEAD' in first and again == ([] if cache == 'true' else ['GET']), (cache, first, again)
    # What somebody does by hand to an object goes unnoticed while DuckDB has the parts in memory. Without that it is an error, and then right.
    assert store.call('PUT', far_object(0), was[1])[0] == 200
    if cache == 'true': whole()
    else: without(tables=('far',)); assert rows(count('far')) == [[6, 5, 16]]
    assert store.call('DELETE', far_object(0))[0] == 204
    if cache == 'true': whole()
    else: without(tables=('far',), why='a file of this table is missing in cold storage')
    assert rows(count('both')) == ALL and store.call('PUT', far_object(0), was[0])[0] == 200
    until('the object', lambda: query(count('far'))[0] == 200); whole()
    # What is in memory needs no store.
    proxy.mode = 'refuse'
    if cache == 'true': whole()
    else: without()
    proxy.mode = 'pass'; until('the cold rows', lambda: query(count('far'))[0] == 200); stop()
# The next start knows nothing of it.
assert store.call('DELETE', far_object(0))[0] == 204; start({**cold, **fixed}); without(tables=('far',), why='a file of this table is missing in cold storage')
assert store.call('PUT', far_object(0), was[0])[0] == 200; until('the object', lambda: query(count('far'))[0] == 200); whole(); stop()
print('ok: a query that is repeated asks for no object again')

for mode in ('refuse', 'silent'):
    proxy.mode = mode; took = start({**cold, **fixed, **tiering}); assert took < 8, took; without(40, tables=('far',)); stop(45); print('ok: a start in %.1f s with a store that is %s' % (took, mode))
proxy.mode = 'pass'

# Whatever takes files away or copies them leaves these tables whole, and nothing in the store.
start({**cold, **fixed, 'ARC_DELETE_ENABLED': 'true', 'ARC_COMPACTION_ENABLED': 'true'})
as_json = {'content-type': 'application/json'}
def delete(where, table='both', **more): return (lambda a: (a[0], json.loads(a[1])))(ask('POST', '/api/v1/delete', json.dumps({'database': 'k', 'measurement': table, 'where': where, 'confirm': True, **more}), as_json))
# The columns of these files in cold storage are not recorded, so the condition could mean something else than in a query.
status, o = delete('v = 5'); assert status == 500 and 'column types' in o['error'], (status, o); whole(); stop()
path = data + '/_arc_tiering/files/k/both.json'; listed = json.load(open(path)); columns = '[{"name":"v","kind":"int64"}]'
name = schema_id(columns); listed['schemas'] = [{'id': name, 'columns': json.loads(columns)}]
for f in listed['files']: f['schema'] = name; f['rows'] = 1
json.dump(listed, open(path, 'w')); start({**cold, **fixed, 'ARC_DELETE_ENABLED': 'true', 'ARC_COMPACTION_ENABLED': 'true'})
# The rows with 4 and 5 are on the disk, the others are in the store, and one file of those also on the disk.
copy = [f for f in files('both') if f in [x['key'] for x in listed['files']]]; assert len(copy) == 1
for where, n, far in (('v = 5', 1, 0), ('v = 0', 1, 1), ('v < 5', 5, 4), ('v > 7', 0, 0)):
    status, o = delete(where, dry_run=True); assert status == 200 and o['success'] and (o['deleted_count'], len(o.get('cold_deleted_files', []))) == (n, far) and 'cold_not_examined' not in o, (where, status, o)
# While the store does not answer only the hot rows are found, and the answer says so.
for mode in ('refuse', 'silent'):
    proxy.mode = mode; began = time.monotonic(); status, o = delete('v < 5', dry_run=True); took = time.monotonic() - began
    assert status == 207 and o['deleted_count'] == 1 and not o['success'] and 'cannot be read' in o['cold_not_examined'] and took < 150, (mode, status, o, took); print('ok: a count with a store that is %s: %.0f s' % (mode, took))
proxy.mode = 'pass'; until('the cold rows', lambda: query(count('both'))[0] == 200); whole()
# A delete never goes by what a query has in memory: what it takes out cannot come back. Somebody replaces an object by hand, by one with the same row and another one.
only = [e for e in json.load(open(path))['files'] if e['state'] == 'cold' and e['key'] not in copy][-1]; there = '/%s/%s/k/both/%s-%s.parquet' % (BUCKET, PREFIX, only['key'][:-len('.parquet')], only['tag'])
old = store.call('GET', there)[1]; made = tempfile.mkdtemp(prefix='arc-cold-made-'); one = made + '/one.parquet'; open(one, 'wb').write(old)
def cli(sql): return subprocess.run([CLI, '-csv', '-noheader', '-c', "SET TimeZone = 'UTC'; " + sql], capture_output=True, text=True, check=True, timeout=60).stdout.strip()
v = cli("SELECT v FROM '%s'" % one)
for more, files_left in (('77', 1), (v, 0)):
    whole(); assert asked(whole) == []
    cli("COPY (SELECT * FROM '%s' UNION ALL SELECT * REPLACE (%s::BIGINT AS v) FROM '%s') TO '%s.new' (FORMAT parquet)" % (one, more, one, one)); assert store.call('PUT', there, open(one + '.new', 'rb').read())[0] == 200
    for dry in ({'dry_run': True}, {}):
        status, o = delete('v = ' + v, **dry); assert 'cold_deleted_files' not in o and o['deleted_count'] == 0 and len(o.get('cold_files', [])) == files_left, (more, dry, status, o)
        assert status == (200 if dry and files_left else 207), (more, dry, status, o)
    assert [e['state'] for e in json.load(open(path))['files'] if e['key'] == only['key']] == ['cold'] and store.call('GET', there)[1] != old
    # Queries still have the old one in memory: a delete reads under a name of its own, which the store never sees.
    assert asked(whole) == [] and not [p for p in proxy.paths if 'row-delete' in p or 'requester' in p]
    assert store.call('PUT', there, old)[0] == 200; until('the object', lambda: query(count('both'))[0] == 200); whole()
# The delete's own name for an object would make these take out what a query leaves out.
for where in ("v < 5 AND filename <> 'x'", 'v < 5 AND "FileName" IS NOT NULL'):
    status, o = delete(where); assert status == 400 and 'cannot use filename while' in o['error'], (where, status, o)
    proxy.mode = 'refuse'; status, o = delete(where); proxy.mode = 'pass'; assert status == 400, (where, status, o)
whole()
until('the cold rows', lambda: query(count('both'))[0] == 200); whole()
# What other queries have in memory stays there: a delete that looks at every file costs them nothing.
whole(); status, o = delete('v < 5', dry_run=True); assert status == 200 and len(o['cold_deleted_files']) == 4 and asked(whole) == [], (status, o)
shutil.rmtree(made); print('ok: a delete looks at the objects as they are now')
# One file there and one here. The first has a hot copy, which must not bring the row back.
status, o = delete('v IN (0, 5)'); assert status == 200 and o['deleted_count'] == 2 and len(o['cold_deleted_files']) == 1 and o['affected_files'] == 2, (status, o)
assert rows(count('both')) == [[4, 4, 10]] and [e['state'] for e in json.load(open(path))['files']].count('cold') == 3
stop(); start({**cold, **fixed, 'ARC_DELETE_ENABLED': 'true', 'ARC_COMPACTION_ENABLED': 'true'}); assert rows(count('both')) == [[4, 4, 10]]
# '10' and '100' come before '9', and 10 and 100 after 9. A query sees texts, except when its times leave the cold file out.
late = "v < '9' AND time >= '2023-11-15 01:00:00'"
assert rows("SELECT count(*) FROM k.mixed WHERE v < '9'") == [[2]] and rows('SELECT count(*) FROM k.mixed WHERE ' + late) == [[0]]
status, o = delete(late, 'mixed'); assert status == 200 and o['deleted_count'] == 0 and 'cold_not_examined' not in o, (status, o)
# A query fails because of a value, so nothing is deleted.
status, o = delete("CAST(v || 'x' AS INT) > 0", 'mixed'); assert status == 500 and 'Conversion Error' in o['error'], (status, o)
# These leave out only the text. With it, '10' and '100' would not be after '9'.
status, o = delete("v > '9' AND time >= '2023-11-15 00:00:00'", 'mixed', dry_run=True)
# 10, 100 and the 95 in cold storage. Its list does not say how many rows that file has, and then the file itself does.
assert status == 200 and o['deleted_count'] == 3 and len(o['cold_deleted_files']) == 1, (status, o)
status, o = delete("v < '9'", 'mixed'); assert status == 200 and o['deleted_count'] == 2, (status, o)
assert sorted(rows('SELECT v FROM k.mixed')) == [['9'], ['9'], ['95']]
# Also while the store does not answer.
proxy.mode = 'refuse'; status, o = delete('v = 4'); assert status == 207 and o['deleted_count'] == 1, (status, o); proxy.mode = 'pass'
for v in (0, 4, 5): assert ask('POST', '/api/v1/write/line-protocol', 'both v=%di %d\n' % (v, 1_700_000_000_000_000_000 + v * 3_600_000_000_000), {'x-arc-database': 'k'})[0] == 204
assert ask('POST', '/api/v1/write/line-protocol/flush')[0] == 200; until('the cold rows', lambda: query(count('both'))[0] == 200); whole()
# Retention takes old files out by what their list says, also of a table that is only there and while the store does not answer.
assert rows('SELECT v FROM aged.t ORDER BY v') == [[0], [1], [2]]
status, body = ask('POST', '/api/v1/retention', '{"name": "old", "database": "aged", "retention_days": 30, "buffer_days": 1, "is_active": true}', as_json); assert status == 201, (status, body)
proxy.mode = 'refuse'
for how in ('{"dry_run": true}', '{"confirm": true}'):
    status, body = ask('POST', '/api/v1/retention/%d/execute' % json.loads(ask('GET', '/api/v1/retention')[1])[0]['id'], how, as_json); o = json.loads(body)
    assert status == 200 and [o[x] for x in ('deleted_count', 'files_deleted', 'cold_files_deleted', 'cold_rows_deleted', 'cold_files_skipped', 'affected_measurements')] == [2, 2, 2, 2, 1, ['t']] and 'could not be checked' in o['cold_skipped_reason'], (status, o)
proxy.mode = 'pass'; until('the cold rows', lambda: query('SELECT v FROM aged.t')[0] == 200); assert rows('SELECT v FROM aged.t') == [[2]]
# The lists of names have what is only in cold storage, as SHOW has it, also without a directory and while the store does not answer.
# What goes with it is at most the hot copy of a file that was taken out.
shutil.rmtree(data + '/aged', ignore_errors=True); proxy.mode = 'refuse'
listed = {x['name']: x['measurement_count'] for x in json.loads(ask('GET', '/api/v1/databases')[1])['databases']}
assert listed['aged'] == 1 and sorted(listed) == sorted(r[0] for r in rows('SHOW DATABASES')), listed
for name in listed:
    status, body = ask('GET', '/api/v1/databases/%s/measurements' % name); shown = query('SHOW TABLES FROM ' + name)[1]
    assert status == 200 and sorted(x['name'] for x in json.loads(body)['measurements']) == sorted(r[shown['columns'].index('table_name')] for r in shown['data']), (name, body, shown)
    assert json.loads(ask('GET', '/api/v1/databases/' + name)[1])['measurement_count'] == len(json.loads(body)['measurements'])
proxy.mode = 'pass'
# A database goes with its files in cold storage, also while the store does not answer. Their lists stay until the objects are gone.
assert rows('SELECT count(*) FROM gone.a') == [[3]] and rows('SELECT count(*) FROM gone.b') == [[2]]; proxy.mode = 'refuse'
status, body = ask('DELETE', '/api/v1/databases/gone?confirm=true'); o = json.loads(body)
assert status == 200 and (o['cold_files_deleted'], o['hot_files_deleted']) == (4, 1) and '4 objects' in o['cold_cleanup'] and not os.path.exists(data + '/gone'), (status, o)
assert sum(len(json.load(open('%s/_arc_tiering/files/gone/%s.json' % (data, t)))['drop']) for t in ('a', 'b')) == 4
# Queries refuse the outer table, because the inner one has cold files. That must not keep its files out of the delete.
status, body = ask('DELETE', '/api/v1/databases/spoke?confirm=true'); o = json.loads(body)
assert status == 200 and (o['cold_files_deleted'], o['hot_files_deleted']) == (2, 0) and '2 objects' in o['cold_cleanup'], (status, o)
for t in ('db', 'db/m'): assert not [e for e in json.load(open('%s/_arc_tiering/files/spoke/%s.json' % (data, t)))['files'] if e['state'] == 'cold'], t
assert ask('GET', '/api/v1/databases/spoke')[0] == 404
assert ask('DELETE', '/api/v1/databases/gone?confirm=true')[0] == 404 and ask('GET', '/api/v1/databases/gone')[0] == 404
assert ask('POST', '/api/v1/databases', '{"name": "gone"}', as_json)[0] == 201
assert ask('POST', '/api/v1/write/line-protocol', 'a v="text" 1700000000000000000', {'x-arc-database': 'gone'})[0] == 204 and ask('POST', '/api/v1/write/line-protocol/flush')[0] == 200
assert rows('SELECT v FROM gone.a') == [['text']]; proxy.mode = 'pass'; until('the cold rows', lambda: query(count('both'))[0] == 200); whole()
# Some rows of a local file, which is written again on the disk and not in a store.
assert ask('POST', '/api/v1/write/line-protocol', 'split v=1i 1700000000000000000\nsplit v=2i 1700000001000000000\n', {'x-arc-database': 'k'})[0] == 204
assert ask('POST', '/api/v1/write/line-protocol/flush')[0] == 200
status, body = ask('POST', '/api/v1/delete', json.dumps({'database': 'k', 'measurement': 'split', 'where': 'v = 1', 'confirm': True}), as_json)[:2]
assert status == 200 and json.loads(body)['rewritten_files'] == 1 and rows('SELECT v FROM k.split') == [[2]], (status, body)
assert ask('POST', '/api/v1/compaction/trigger')[0] in (200, 202)
for path in ('/metrics', '/api/v1/logs', '/health'): assert ask('GET', path)[0] == 200, path
whole(); shown = len(heard)
# The place of a file is in its own column, as in Go Arc, for whoever may read the table. Nothing else of the store is.
assert rows('SELECT DISTINCT filename FROM k.far')[0][0].startswith('s3://%s/%s/k/far/' % (BUCKET, PREFIX)); del heard[shown:]
stop(); print('ok: deletes and compaction')

# With a certificate that only the settings know.
def openssl(*args): subprocess.run(['openssl', *args], cwd=d, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
openssl('req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '2', '-subj', '/CN=cold ca', '-keyout', 'ca.key', '-out', 'ca.pem')
openssl('req', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=localhost', '-keyout', 'key.pem', '-out', 'request.pem')
with open(d + '/names', 'w') as f: f.write('basicConstraints=CA:FALSE\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n')
openssl('x509', '-req', '-in', 'request.pem', '-CA', 'ca.pem', '-CAkey', 'ca.key', '-CAcreateserial', '-days', '2', '-extfile', 'names', '-out', 'cert.pem')
tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); tls.load_cert_chain(d + '/cert.pem', d + '/key.pem'); secure = Proxy(store.port, tls)
over = {**cold, **fixed, COLD + 'S3_ENDPOINT': 'https://127.0.0.1:%d' % secure.port}
before = len(said()); start({**over, COLD + 'S3_CA_CERT_FILE': d + '/ca.pem', 'ARC_MQTT_ENABLED': 'true'}); whole(); until('the look over TLS', lambda: 'Cold storage answers' in said()[before:])
# That certificate is for the store alone: a broker that has one of the same authority is not trusted.
broker, hands = socket.create_server(('127.0.0.1', 0)), []
def shake():
    while True:
        client = broker.accept()[0]
        try: tls.wrap_socket(client, server_side=True); hands.append('trusted')
        except OSError: hands.append('refused')
threading.Thread(target=shake, daemon=True).start()
status, text = ask('POST', '/api/v1/mqtt/subscriptions', json.dumps({'name': 'b', 'broker': 'ssl://localhost:%d' % broker.getsockname()[1], 'topics': ['t'], 'database': 'k', 'auto_start': True}), as_json)
del heard[-1]                               # it names the address that the client gave
until('the broker', lambda: hands); assert status == 201 and 'certificate was refused' in text and set(hands) == {'refused'}, (status, text, hands)
stop()
start(over); without(); stop(); print('ok: over TLS, with the certificate and without it, and a broker does not count as the store')

# Settings that cannot work: an error while tiering is on, a warning while it is off.
for what, env, text in [('no bucket', {COLD + 'S3_BUCKET': ''}, 'tiered_storage.cold.s3_bucket is empty'), ('half a key', {COLD + 'S3_SECRET_KEY': ''}, 'only one of tiered_storage.cold.s3_access_key'),
                        ('no such certificate', {COLD + 'S3_ENDPOINT': 'https://127.0.0.1:1', COLD + 'S3_CA_CERT_FILE': '/nowhere.pem'}, '/nowhere.pem'), ('azure', {COLD + 'BACKEND': 'azure'}, 'tiered_storage.cold.backend is')]:
    before = len(said()); spawn({**cold, **fixed, **tiering, **env}); assert live.wait(20) != 0 and text in said()[before:], (what, said()[before:])
    before = len(said()); start({**cold, **fixed, **env}); assert text in said()[before:], (what, said()[before:]); without(why='has none open'); stop()
print('ok: settings that cannot work')
# Keys that nobody gives, and a store that refuses them: local data does not wait for that.
asked = {'AWS_CONTAINER_CREDENTIALS_FULL_URI': 'http://127.0.0.1:%d/keys' % service.server_port}
for status, env in ((403, {**cold, **tiering, **asked}), (503, {**cold, **asked})):
    Service.status = status; took = start({**env, **uncached}); assert took < 12, took; without(); assert 'Arc keeps trying' in said() and 'refused to say' not in said()
    if status == 403: stop(); continue
    # They come later, without another start, and last for seconds.
    Service.status, Service.life = 200, 12; until('the cold rows', lambda: query(count('far'))[0] == 200, 45); whole()
    seen = Service.given; until('new keys', lambda: Service.given > seen + 1, 60); whole(); stop(); Service.life = 3600
Service.status = 503; spawn({**cold, **asked}); time.sleep(1.5); began = time.monotonic(); live.send_signal(signal.SIGTERM); live.wait(20); assert time.monotonic() - began < 3; Service.status = 200
start({**cold, COLD + 'S3_ACCESS_KEY': 'OTHERCANARY', COLD + 'S3_SECRET_KEY': SECRET}); without(); stop(); print('ok: no keys, and wrong keys')

# A file that is gone, and a wrong prefix.
start({**cold, **fixed, COLD + 'S3_PREFIX': 'arc'}); without(why='a file of this table is missing in cold storage'); stop()
print('ok: a wrong prefix')
text = said(); assert 'Cannot count the rows of files in cold storage' in text and 'row-delete' not in text
assert not [p for p in proxy.paths + secure.paths if not p.startswith(('GET ', 'HEAD '))], 'only reads'
for secret in ('CANARY',): assert secret not in text, text[max(0, text.find(secret) - 200):][:400]
for x in heard:
    for name in ('CANARY', 'row-delete', BUCKET, ':%d' % proxy.port, ':%d' % secure.port, 'abcd1234', '127.0.0.1'): assert name not in x, (name, x[:600])
print('ok: %d answers name no key, bucket or address' % len(heard))
