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
import asyncio, atexit, collections, http.client, json, os, re, signal, socket, subprocess, sys, tempfile, threading, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'conformance'))
import s3

BIN = os.path.abspath(sys.argv[1])
# With `false` DuckDB still keeps the footers.
CACHE = sys.argv[2] if len(sys.argv) > 2 else 'auto'
CLI = os.environ.get('DUCKDB') or os.path.join(os.path.dirname(BIN), 'duckdb-cli')
PARTS = sys.argv[3:] == ['parts']
# A large file among small ones that are enough to be read ahead: see `ahead` below.
AHEAD = sys.argv[3:] == ['ahead']
# Which files DuckDB gets whole.
WHOLE = CACHE == 'auto' and not PARTS and not AHEAD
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
if AHEAD: env |= {'ARC_DATABASE_THREAD_COUNT': '2', 'ARC_DATABASE_MEMORY_LIMIT': '128MB'}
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
    # The table of `ahead` gets its schema file only later, from the server.
    assert AHEAD or not schemas or len(schemas) == starts and {x[0] for x in schemas} == {'GET'}, schemas; assert not [x for x in proxy.seen if 'requester' in x[1]], proxy.seen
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

# Something happens in front of the first request for a file: it goes, or the store answers with `status`.
def once(key, status=None):
    def before(path):
        if key not in path: return None
        if status: return status
        proxy.before = None; assert store.call('DELETE', '/versions/' + key)[0] == 204
    proxy.before = before
if PARTS:
    # No rows, and a footer of more than 1 MiB.
    put('p/k/m/2023/11/14/22/large.parquet', parquet("SELECT now() AS time, 0::DOUBLE AS v LIMIT 0", ", KV_METADATA {x: '%s'}" % ('0123456789abcdef' * 75_000)))
HOUR = 1_700_000_000 // 3600 * 3600 * 10**9

def ahead():
    """One large file and small ones, which the server reads whole before the query: one request for each, for all columns."""
    place, sec = 'p/k/a/2023/11/14/22/', HOUR // 10**9
    def rows(v, n=1, more=''): return parquet("SELECT to_timestamp(%d)::TIMESTAMPTZ AS time, %d::DOUBLE AS v, 'x' || i AS t, i::BIGINT AS i FROM range(%d) r(i)" % (sec, v, n), more)
    def asked(part): return collections.Counter(m for m, p, duck in proxy.seen if duck and part in p)
    put(place + 'large.parquet', rows(1000, 1, ", KV_METADATA {x: '%s'}" % ('0123456789abcdef' * 75_000)))
    TOTAL, N = 'SELECT sum(v), count(*) FROM k.a', 20; small = [place + 's%02d.parquet' % i for i in range(N)]
    # Fewer than four for each of two threads are read in parts.
    for k in small[:7]: put(k, rows(1))
    assert query(TOTAL)[1] == [[1007, 8]] and asked('/s')['HEAD'] == 7, proxy.seen
    for k in small: put(k, rows(2))
    assert query(TOTAL)[1] == [[1040, 21]] and asked('/s') == {'GET': N} and not asked('large'), proxy.seen
    # No request for the same query, nor for other columns of the small files.
    assert query(TOTAL)[1:] == ([[1040, 21]], 0); assert query('SELECT max(t), sum(i) FROM k.a')[1] == [['x0', 0]] and not asked('/s'), proxy.seen
    # Replaced under its name, gone, and back with its old content.
    put(small[3], rows(500)); assert query(TOTAL)[1] == [[1538, 21]] and set(asked('/s')) <= {'HEAD', 'GET'} and not [p for _, p, duck in proxy.seen if duck and '/s' in p and 's03' not in p]
    assert store.call('DELETE', '/versions/' + small[3])[0] == 204; assert query(TOTAL)[1] == [[1038, 20]]
    # In another second than at first: the store tells its times in seconds, and with the same one it is the version that was read already.
    time.sleep(1.1); put(small[3], rows(2)); assert query(TOTAL)[1] == [[1040, 21]]
    # Files that come one at a time are read in parts. With the one that came back the seventh makes eight: those are read ahead, and only the new one is asked for.
    for i in range(12):
        put(place + 'z%02d.parquet' % i, rows(3)); assert query(TOTAL)[1] == [[1040 + 3 * (i + 1), 22 + i]]; n = asked('/z'); assert n == {'GET': 1} if i == 6 else n['HEAD'] == 1 and sum(n.values()) <= 3, (i, n)
    assert query('SELECT max(t), sum(i) FROM k.a WHERE v = 3')[1] == [['x0', 0]] and not [p for _, p, duck in proxy.seen if duck and re.search('/z0[0-6]', p)], proxy.seen
    for i in range(12): assert store.call('DELETE', '/versions/' + place + 'z%02d.parquet' % i)[0] == 204

    # Each `v` only once within a second: the same content with the same second is a version that the server has read already, and
    # when the second changes among these files, there can be too few new ones for an extra read.
    def fresh(v):
        for k in small: put(k, rows(v))
    def total(want):
        got = query(TOTAL)[1]; assert got == want and proxy.before is None, 'the answer is %s and not %s; the change has %shappened; the requests, of DuckDB or not: %s' % (
            got, want, '' if proxy.before is None else 'not ', [(m, p.split('?')[0].split('/')[-1], duck) for m, p, duck in proxy.seen])
    # One goes before the extra read comes to it: the query begins again without it.
    fresh(3); once(small[5]); total([[1057, 20]]); put(small[5], rows(3))
    # Another goes, or is replaced, after the extra read: the answer is that of the files as they were listed.
    for v, what in ((4, lambda: store.call('DELETE', '/versions/' + small[6])), (14, lambda: store.call('PUT', '/versions/' + small[6], rows(77)))):
        fresh(v); assert query('SELECT 1 AS x')[1] == [[1]]
        def before(path):
            if 'large' in path: proxy.before = None; what()
        put(place + 'large.parquet', rows(1000, 1, ", KV_METADATA {x: '%s'}" % ('%016x' % time.monotonic_ns() * 75_000)))
        proxy.before = before; total([[1000 + 20 * v, 21]]); fresh(v + 1); total([[1020 + 20 * v, 21]])
    # A store that refuses one of them: as without the extra read, the query fails, and the next one works.
    def sent(): return sum(1 for m, p, duck in proxy.seen if duck and '/s07.parquet' in p)
    for n, status in enumerate((403, 404, 500, 'close'), 6):
        fresh(n); once('/s07.parquet', status); t = time.monotonic(); text = query(TOTAL, None); n7 = sent(); t = time.monotonic() - t; proxy.before = None
        print('the store says %s: %.1f s, asked %d times, %s' % (status, t, n7, text[:200])); assert not re.search(r'127\.0\.0\.1|localhost|%d|versions/' % proxy.port, text), text
        # DuckDB itself asks four times after some errors, and a query begins three times when a file is gone. It did not go on to ask in parts.
        assert n7 == {403: 1, 404: 3, 500: 4, 'close': 4}[status] and not asked('/s')['HEAD'], proxy.seen
        # What was claimed is free again, so the next query reads ahead: no file is asked for in parts.
        assert query(TOTAL)[1] == [[1000 + 20 * n, 21]] and not asked('/s')['HEAD'], proxy.seen
    # A damaged column that the query does not need: it works, and the extra read is not tried again.
    def damaged(v):
        body = bytearray(parquet("SELECT to_timestamp(%d)::TIMESTAMPTZ AS time, %d::DOUBLE AS v, 'text ' || (i * 7919 %% 1000) AS t, i::BIGINT AS i FROM range(5000) r(i)" % (sec, v))); at = body.index(b'text '); body[at + 20:at + 420] = b'\xff' * 400; return bytes(body)
    fresh(1); put(small[8], damaged(2)); wrong = query('SELECT count(DISTINCT t) FROM k.a', None); print('a damaged column that is needed:', wrong[:160])
    fresh(2); put(small[8], damaged(1)); assert query(TOTAL)[1] == [[1000 + 19 * 2 + 5000, 5020]]; assert query(TOTAL)[1:] == ([[6038, 5020]], 0)
    # A subquery with GROUP BY below a LIMIT, a join without names, a statement that is only explained.
    fresh(3); assert query('SELECT * FROM (SELECT time, sum(v) AS s FROM k.a GROUP BY time) LIMIT 10')[1][0][1] == 1060
    fresh(4); assert query('SELECT count(*) FROM (SELECT DISTINCT i, t FROM k.a) x NATURAL JOIN k.a')[1] == [[21]]
    fresh(5); query('EXPLAIN ' + TOTAL); assert query(TOTAL)[1] == [[1100, 21]]
    # Several at once all have the right answer.
    fresh(11); got = []; proxy.seen.clear()
    def one(): got.append(ask('POST', '/api/v1/query', json.dumps({'sql': TOTAL}), {'content-type': 'application/json'}))
    all_ = [threading.Thread(target=one) for _ in range(8)]; [x.start() for x in all_]; [x.join() for x in all_]
    assert [(s, json.loads(t)['data']) for s, t in got] == [(200, [[1220, 21]])] * 8, got; n = asked('/s'); print('8 at once: ', dict(n)); assert n['GET'] >= N
    # DuckDB has dropped them from memory for other files, and the server does not know: the same answer, with requests.
    for i in range(4): put('p/k/b/2023/11/14/22/b%d.parquet' % i, parquet('SELECT to_timestamp(%d)::TIMESTAMPTZ AS time, random() AS v, random() AS w FROM range(3000000)' % sec))
    for _ in range(3): query('SELECT sum(v), sum(w) FROM k.b')
    assert query(TOTAL)[1] == [[1220, 21]]; n = asked('/s'); print('after 180 MB of other files with 128 MB of memory:', dict(n)); assert n['HEAD'], n
if AHEAD:
    ahead(); live.send_signal(signal.SIGTERM); assert live.wait(60) == 0
    log = open(d + '/log', errors='replace').read(); assert 's3_requester_pays' not in log and log.count('Small files could not be read ahead') == 2, log[-3000:]
    print('passed: one request for each small file beside a large one'); sys.exit()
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
