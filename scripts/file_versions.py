#!/usr/bin/env python3
"""What the server may keep of files on S3, and what not.

    python3 scripts/file_versions.py target/arc [auto|false [parts]]

The second argument is `database.external_file_cache`. With `parts` the table also has a file that is too large to be
read whole, so its queries run on the connections of the pool; without it on those that get files whole
(pkg/query/whole.blood).

A proxy before SeaweedFS (scripts/fetch-seaweedfs.sh) counts the requests for data. A query that is asked again sends none.
A file that somebody replaces, removes or brings back is read as it is now, and so is a schema file. This rests on
what DuckDB does not document (pkg/query/versions.blood), so it has to pass with every new version of DuckDB.
"""
import asyncio, atexit, http.client, json, os, re, signal, socket, subprocess, sys, tempfile, threading, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'conformance'))
import s3

BIN = os.path.abspath(sys.argv[1])
# With `false` DuckDB still keeps the footers.
CACHE = sys.argv[2] if len(sys.argv) > 2 else 'auto'
CLI = os.environ.get('DUCKDB') or os.path.join(os.path.dirname(BIN), 'duckdb-cli')
PARTS = sys.argv[3:] == ['parts']
# Which files DuckDB gets whole.
WHOLE = CACHE == 'auto' and not PARTS
signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))

def free_port():
    with socket.socket() as x: x.bind(('127.0.0.1', 0)); return x.getsockname()[1]

class Proxy:
    """Notes the method and the path of each request, with what stands behind the `?`, and whether DuckDB sent it."""
    def __init__(self, to):
        self.to, self.seen, self.before, up = to, [], None, threading.Event()
        async def main():
            server = await asyncio.start_server(self.serve, '127.0.0.1', 0, limit=1 << 22)
            self.port = server.sockets[0].getsockname()[1]; up.set(); await asyncio.Event().wait()
        threading.Thread(target=lambda: asyncio.run(main()), daemon=True).start(); up.wait()
    async def message(self, r, bodiless=False):
        head = await r.readuntil(b'\r\n\r\n')
        fields = {k.lower(): v.strip() for k, v in (x.split(b':', 1) for x in head.split(b'\r\n')[1:] if b':' in x)}
        if bodiless: return head
        if fields.get(b'transfer-encoding', b'').lower() != b'chunked': return head + await r.readexactly(int(fields.get(b'content-length', 0)))
        while True:
            size = await r.readline(); head += size + await r.readexactly(int(size.split(b';')[0], 16) + 2)
            if int(size.split(b';')[0], 16) == 0: return head
    async def serve(self, r, w):
        up = None
        try:
            ur, up = await asyncio.open_connection('127.0.0.1', self.to, limit=1 << 22)
            while True:
                asked = await self.message(r); method, path = asked.split(b' ', 2)[:2]; self.seen.append((method.decode(), path.decode(), b'\nuser-agent: duckdb/' in asked.lower()))
                refuse = self.before and self.before(path.decode())
                if refuse == 'close': return
                if refuse:
                    # As S3 does it: the text names the bucket and the key.
                    text = b'' if method == b'HEAD' else b'<Error><Code>Refused</Code><Message>No</Message><BucketName>versions</BucketName><Key>' + path + b'</Key><Resource>' + path + b'</Resource></Error>'
                    w.write(b'HTTP/1.1 %d No\r\nContent-Type: application/xml\r\nContent-Length: %d\r\n\r\n%b' % (refuse, len(text), text)); await w.drain(); continue
                up.write(asked); await up.drain(); w.write(await self.message(ur, method == b'HEAD')); await w.drain()
        except (asyncio.IncompleteReadError, OSError): pass
        finally:
            for x in (w, up):
                if x: x.close()

store = s3.Store(free_port); proxy = Proxy(store.port)
assert store.call('PUT', '/versions')[0] == 200
tmp = tempfile.TemporaryDirectory(prefix='arc-versions-'); d = tmp.name; port = free_port()
env = {'PATH': '/usr/bin:/bin', 'HOME': d, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_PORT': str(port), 'ARC_AUTH_ENABLED': 'false', 'ARC_STORAGE_BACKEND': 's3', 'ARC_STORAGE_S3_BUCKET': 'versions', 'ARC_STORAGE_S3_PREFIX': 'p',
       'ARC_STORAGE_S3_ENDPOINT': 'http://127.0.0.1:%d' % proxy.port, 'ARC_STORAGE_S3_PATH_STYLE': 'true', 'ARC_STORAGE_S3_ACCESS_KEY': s3.KEY, 'ARC_STORAGE_S3_SECRET_KEY': s3.SECRET, 'ARC_LOG_LEVEL': 'debug', 'ARC_COMPACTION_ENABLED': 'false', 'ARC_DELETE_ENABLED': 'true', 'ARC_DATABASE_EXTERNAL_FILE_CACHE': CACHE}
live = subprocess.Popen([BIN], cwd=d, env=env, stdin=subprocess.DEVNULL, stdout=open(d + '/log', 'wb'), stderr=subprocess.STDOUT)
atexit.register(live.kill)

def ask(method, path, body=None, headers={}):
    c = http.client.HTTPConnection('127.0.0.1', port, timeout=60)
    try: c.request(method, path, body, headers); r = c.getresponse(); return r.status, r.read().decode()
    finally: c.close()
def query(sql, want=200, starts=1):
    """The columns and the rows, and how many requests for data files the query sent. Of the schema file it gets the whole, once in each start."""
    proxy.seen.clear(); status, text = ask('POST', '/api/v1/query', json.dumps({'sql': sql}), {'content-type': 'application/json'})
    assert status == want or want is None and status >= 500, (sql, status, text)
    assert 's3_requester_pays' not in text or 'filename' in sql, text
    asked = [x for x in proxy.seen if x[1].split('?')[0].endswith('.parquet')]; schemas = [x for x in asked if '/_schema/' in x[1]]; 
    # The server itself can look at a file meanwhile.
    asked = [x for x in asked if x[2]]
    assert not schemas or len(schemas) == starts and {x[0] for x in schemas} == {'GET'}, schemas; assert not [x for x in proxy.seen if 'requester' in x[1]], proxy.seen
    heads = [x for x in asked if x[0] == 'HEAD']; assert not WHOLE or not heads, asked
    a = json.loads(text); return (a['columns'], a['data'], len(asked)) if want == 200 else text
def write(lines):
    status, text = ask('POST', '/api/v1/write/line-protocol', lines, {'x-arc-database': 'k'}); assert status == 204, (status, text)
    assert ask('POST', '/api/v1/write/line-protocol/flush')[0] == 200
def parquet(sql, more=''):
    out = d + '/made.parquet'; subprocess.run([CLI, '-bail'], input=("SET TimeZone='UTC'; COPY (%s) TO '%s' (FORMAT parquet%s);" % (sql, out, more)).encode(), check=True, capture_output=True, timeout=60)
    with open(out, 'rb') as f: return f.read()
def put(key, body): assert store.call('PUT', '/versions/' + key, body)[0] == 200

end = time.monotonic() + 60
while True:
    try:
        if ask('GET', '/ready')[0] == 200: break
    except OSError: pass
    assert live.poll() is None and time.monotonic() < end, open(d + '/log').read()[-2000:]
    time.sleep(0.1)

if PARTS:
    # No rows, and a footer of more than 1 MiB.
    put('p/k/m/2023/11/14/22/large.parquet', parquet("SELECT now() AS time, 0::DOUBLE AS v LIMIT 0", ", KV_METADATA {x: '%s'}" % ('0123456789abcdef' * 75_000)))
HOUR = 1_700_000_000 // 3600 * 3600 * 10**9
for i in range(3): write('m v=%d %d' % (i, HOUR + i))
keys = sorted(re.findall('<Key>(p/k/m/[^<]+)</Key>', store.call('GET', '/versions', query=[('list-type', '2')])[1].decode())); keys = [k for k in keys if 'large' not in k]; assert len(keys) == 3, keys

ALL = 'SELECT * FROM k.m ORDER BY v'
columns, rows, first = query(ALL); assert [r[columns.index('v')] for r in rows] == [0, 1, 2] and (first == 3 if WHOLE else first > 6), (rows, first)
KNOWN = CACHE == 'auto'
assert query(ALL)[:2] == (columns, rows) and (query(ALL)[2] == 0) == KNOWN, query(ALL)
assert query('SELECT sum(v) FROM k.m')[1] == [[3]]

# A new column: another schema file under its old name.
write('m v=3,w=7 %d' % (HOUR + 3)); columns, rows, n = query(ALL)
assert columns[-1] == 'w' and [r[-1] for r in rows] == [None, None, None, 7] and (n == (1 if WHOLE else 2) or not KNOWN), (columns, rows, n)
assert (query(ALL)[2] == 0) == KNOWN

# Somebody else replaces a file, with as many bytes and with more.
def made(v): return parquet("SELECT to_timestamp(%d)::TIMESTAMPTZ AS time, %d::DOUBLE AS v" % (HOUR // 10**9, v))
put(keys[0], made(100)); assert query('SELECT sum(v) FROM k.m')[1] == [[106]]
put(keys[0], made(200)); assert query('SELECT sum(v) FROM k.m')[1:][0] == [[206]]
put(keys[0], parquet("SELECT to_timestamp(%d)::TIMESTAMPTZ AS time, v::DOUBLE AS v FROM range(1000) t(v)" % (HOUR // 10**9))); assert query('SELECT sum(v), count(*) FROM k.m')[1] == [[499506, 1003]]
put(keys[0], made(200)); assert query('SELECT sum(v) FROM k.m')[1] == [[206]] and (query('SELECT sum(v) FROM k.m')[2] == 0) == KNOWN

# One that goes, and comes back with other rows.
assert store.call('DELETE', '/versions/' + keys[0])[0] == 204; assert query('SELECT sum(v) FROM k.m')[1] == [[6]]
put(keys[0], made(300)); assert query('SELECT sum(v) FROM k.m')[1] == [[306]]

# The column with the path of the file ends as before.
assert query("SELECT count(*) FROM k.m WHERE filename LIKE 's3://versions/p/k/m/%.parquet'")[1] == [[4]]

# A damaged file: only a query that needs it fails, and neither the answer nor the log shows how the server names files.
put('p/k/m/2023/11/15/00/x.parquet', b'PAR1 damaged, from the first byte to the last PAR1')
hour = time.strftime('%Y-%m-%d %H:00:00', time.gmtime(HOUR // 10**9)); after = time.strftime('%Y-%m-%d %H:00:00', time.gmtime(HOUR // 10**9 + 3600))
assert after < '2023-11-15'; within = "SELECT sum(v) FROM k.m WHERE time >= '%s' AND time < '%s'" % (hour, after)
assert query(within)[1] == [[306]]
print('a damaged file:', query('SELECT sum(v) FROM k.m', 500)[:300])
# A file that goes while its table is read again and again.
assert store.call('DELETE', '/versions/p/k/m/2023/11/15/00/x.parquet')[0] == 204; assert query('SELECT sum(v) FROM k.m')[1] == [[306]]

# A file that goes after it was listed, in front of the first request for it. The query begins again, without it.
def once(key, status=None):
    def before(path):
        if key not in path: return None
        if status: return status
        proxy.before = None; assert store.call('DELETE', '/versions/' + key)[0] == 204
    proxy.before = before
put('p/k/m/2023/11/14/22/y.parquet', made(50)); once('p/k/m/2023/11/14/22/y.parquet')
assert query('SELECT sum(v) FROM k.m', starts=2)[1] == [[306]] and proxy.before is None
# A store that refuses: neither the client nor the log learns the version, and the client nothing about the store.
for n, status in enumerate((403, 404, 500, 'close'), 1):
    put('p/k/m/2023/11/14/22/z.parquet', made(n)); once('/z.parquet', status); text = query('SELECT sum(v) FROM k.m', None, 3 if status == 404 else 1); proxy.before = None
    print('the store says %s:' % status, text[:300]); assert not re.search(r'127\.0\.0\.1|localhost|%d|versions/' % proxy.port, text), text
    assert query('SELECT sum(v) FROM k.m')[1] == [[306 + n]]
assert store.call('DELETE', '/versions/p/k/m/2023/11/14/22/z.parquet')[0] == 204

# A delete counts the rows of the file that is there now, and not of the one that an earlier count has read.
def delete(where, dry):
    status, text = ask('POST', '/api/v1/delete', json.dumps({'database': 'k', 'measurement': 'm', 'where': where, 'confirm': True, 'dry_run': dry}), {'content-type': 'application/json'})
    assert status == 200 and 's3_requester_pays' not in text, (status, text); return json.loads(text)['deleted_count']
assert delete('v = 555', True) == 0; put(keys[0], made(555)); assert delete('v = 555', True) == 1
put(keys[0], parquet("SELECT to_timestamp(%d)::TIMESTAMPTZ AS time, (v % 2 + 555)::DOUBLE AS v FROM range(1000) t(v)" .replace('%d', str(HOUR // 10**9)))); assert delete('v = 555', False) == 500
assert query('SELECT sum(v), count(*) FROM k.m')[1] == [[500 * 556 + 6, 503]]

# The copies of schema files belong to the server, are private, and go with it.
copies = [os.path.join(w, f) for w, _, fs in os.walk(d) for f in fs if 'arc_schemas' in w]
assert copies and all(os.stat(f).st_mode & 0o777 == 0o600 and os.stat(os.path.dirname(f)).st_mode & 0o777 == 0o700 for f in copies), copies
live.send_signal(signal.SIGTERM); assert live.wait(60) == 0
assert 's3_requester_pays' not in open(d + '/log', errors='replace').read() and not [f for f in copies if os.path.exists(f)]
print('passed: %d requests for the first query%s' % (first, ', 0 for the same one again' if KNOWN else ''))
