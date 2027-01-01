#!/usr/bin/env python3
"""file_times.py SERVER [SEED]: many small files in an hour, with other columns and types among them. A server that leaves files out by the times
of their rows must answer like one on a copy of the data that does not (query.file_time_pruning = false), and its DELETE must remove the same rows."""
import atexit, http.client, json, os, random, re, shutil, signal, socket, subprocess, sys, tempfile, time

BIN = os.path.abspath(sys.argv[1]); SEED = int(sys.argv[2]) if len(sys.argv) > 2 else 1; R = random.Random(SEED)
CLI = os.environ.get('DUCKDB') or 'target/duckdb-cli'
tmp = tempfile.TemporaryDirectory(prefix='arc-times-'); d = tmp.name
HOUR = 1_767_243_600; US = 10**6

class Server:
    def __init__(self, name, **more):
        self.dir = d + '/' + name; os.makedirs(self.dir, exist_ok=True); self.more = more; self.start()
    def start(self):
        with socket.socket() as s: s.bind(('127.0.0.1', 0)); self.port = s.getsockname()[1]
        env = {'PATH': '/usr/bin:/bin', 'HOME': self.dir, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_PORT': str(self.port), 'ARC_AUTH_ENABLED': 'false', 'ARC_STORAGE_LOCAL_PATH': self.dir + '/data',
               'ARC_LOG_LEVEL': 'debug', 'ARC_COMPACTION_ENABLED': 'false', 'ARC_DELETE_ENABLED': 'true', **self.more}
        self.p = subprocess.Popen([BIN], cwd=self.dir, env=env, stdin=subprocess.DEVNULL, stdout=open(self.dir + '/log', 'ab'), stderr=subprocess.STDOUT); atexit.register(self.p.kill)
        end = time.monotonic() + 60
        while True:
            try: assert self.ask('GET', '/health')[0] == 200; return
            except OSError: pass
            assert self.p.poll() is None and time.monotonic() < end, open(self.dir + '/log').read()[-2000:]; time.sleep(0.1)
    def stop(self): self.p.send_signal(signal.SIGTERM); assert self.p.wait(60) == 0
    def ask(self, method, path, body=None, headers={}):
        c = http.client.HTTPConnection('127.0.0.1', self.port, timeout=60)
        try: c.request(method, path, body, headers); r = c.getresponse(); return r.status, r.read().decode()
        finally: c.close()
    def write(self, lines):
        s, t = self.ask('POST', '/api/v1/write/line-protocol', '\n'.join(lines), {'x-arc-database': 'k'}); assert s == 204, (s, t)
        s, t = self.ask('POST', '/api/v1/write/line-protocol/flush'); assert s == 200, (s, t)
    def query(self, sql):
        """Status, columns, types and the rows in any order; of an error its text."""
        s, t = self.ask('POST', '/api/v1/query', json.dumps({'sql': sql}), {'content-type': 'application/json'}); a = json.loads(re.sub(r'/[^"\s]*?/data/|(?<=_rewrite_)\d+', '', t))
        if s != 200: return s, a['error']
        return s, a['columns'], a.get('types'), sorted(map(json.dumps, a['data']))
    def delete(self, where, dry):
        s, t = self.ask('POST', '/api/v1/delete', json.dumps({'database': 'k', 'measurement': 'm', 'where': where, 'dry_run': dry, 'confirm': True}), {'content-type': 'application/json'}); a = json.loads(t)
        return s, a.get('deleted_count'), a.get('affected_files'), a.get('error') and re.sub(r'/\S*/data/', '', a['error'])

def stamp(us): return time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime(us // US)) + '.%06d' % (us % US)

def fill(s):
    """Files of an hour and its neighbours: each has the rows of some seconds, sometimes of any, and one of several sets of columns."""
    at = HOUR * US; ends = []
    sets = ['v=%d.5', 'v=%d.5,w=%di', 'w=%di,v=%d.5', 'v=%d.5,note="n%d"', 'zone="x%d",v=1.5', 'ok=true,v=%d.5', 'late="y%d"']
    for i in range(70):
        at += R.randrange(20, 50) * US + R.randrange(US); first = at
        rows = [first + R.randrange(10 * US) for _ in range(R.randrange(1, 5))]
        if i % 9 == 4: rows.append(HOUR * US + R.randrange(3600 * US))
        if i % 11 == 5: rows.append((HOUR - 1) * US)
        f = R.choice(sets if i > 5 else sets[:2]); R.shuffle(rows)
        s.write(['m,host=h%d %s %d' % (R.randrange(3), f % ((i,) * f.count('%')), t * 1000) for t in rows]); ends += [min(rows), max(rows)]
    return ends

def foreign(s):
    """A file that the server does not know, with nanoseconds and a narrower type."""
    out = s.dir + '/data/k/m/2026/01/01/05/foreign.parquet'
    subprocess.run([CLI, '-bail', '-c', "COPY (SELECT make_timestamp_ns(%d::BIGINT) AS time, 7::INTEGER AS v, 'f' AS host) TO '%s' (FORMAT parquet)" % ((HOUR * US + 900 * US) * 1000 + 123, out)], check=True, capture_output=True, timeout=60)

def conditions(ends, n):
    for _ in range(n):
        a = R.choice(ends) + R.choice([-1, 0, 0, 1]); b = R.choice([a, a + R.randrange(600 * US), R.choice(ends)]); z = R.choice(['', 'Z', '+00:00'])
        yield R.choice(["time >= '%s'" % (stamp(a) + z), "time > '%s'" % stamp(a), "time = '%s'" % stamp(a), "time BETWEEN '%s' AND '%s'" % (stamp(a), stamp(b)),
            "time >= '%s' AND time < '%s'" % (stamp(a), stamp(b) + z), "time > '%s' AND time <= '%s'" % (stamp(a), stamp(b)), "time >= '%s' AND time < TIMESTAMP_NS '%s'" % (stamp(a - 300 * US), stamp(b) + '4'),
            "time >= '%s' AND host = 'h1'" % stamp(a), "(time >= '%s') AND (v > 20 OR v IS NULL)" % stamp(a)])

ASKED = ['SELECT * FROM k.m WHERE %s', 'SELECT count(*), sum(v), min(time), max(time) FROM k.m WHERE %s', 'SELECT host, count(*) FROM k.m WHERE %s GROUP BY ALL', "SELECT * FROM (SELECT * FROM k.m WHERE %s) x LIMIT 0",
         'SELECT time, v, row_number() OVER (ORDER BY time, v, host) FROM k.m WHERE %s', 'SELECT filename, file_index, v FROM k.m WHERE %s', 'SELECT COLUMNS(c -> c <> \'x\') FROM k.m WHERE %s',
         'SELECT a.v FROM k.m a JOIN k.m b USING (time) WHERE a.%s']

def compare(a, b, ends, n):
    for w in conditions(ends, n):
        for q in ASKED if R.random() < 0.3 else ASKED[:3]:
            x, y = a.query(q % w), b.query(q % w); assert x == y, (q % w, x, y)
        x, y = a.delete(w, True), b.delete(w, True); assert x == y, (w, x, y)

live = Server('a'); ends = fill(live)
shutil.copytree(live.dir + '/data', d + '/b/data', symlinks=True); off = Server('b', ARC_QUERY_FILE_TIME_PRUNING='false')
late = sorted(ends)[-4]; w = "time >= '%s'" % stamp(late)
def read(s):
    """How many files a query reads, from EXPLAIN ANALYZE."""
    got = s.ask('POST', '/api/v1/query', json.dumps({'sql': 'EXPLAIN ANALYZE SELECT count(v) FROM k.m WHERE ' + w}), {'content-type': 'application/json'}); assert got[0] == 200, got
    found = re.search(r'Files Read: *(\d+)', got[1])
    return int(found.group(1)) if found else 0  # the deletes can leave no row
few, many = read(live), read(off)
assert live.query('SELECT count(*), count(DISTINCT v) FROM k.m WHERE ' + w)[0] == 200
print('files of a query for the last rows: %d of %d' % (few, many)); assert few < 20 and many > 60, (few, many)
compare(live, off, ends, 40)
foreign(live); shutil.copy(live.dir + '/data/k/m/2026/01/01/05/foreign.parquet', off.dir + '/data/k/m/2026/01/01/05/'); compare(live, off, ends, 30)
# The same rows go, and what is left is the same.
for w2 in list(conditions(ends, 12)):
    x, y = live.delete(w2, False), off.delete(w2, False); assert x == y, (w2, x, y)
    assert live.query('SELECT * FROM k.m') == off.query('SELECT * FROM k.m'), w2
compare(live, off, ends, 15)
# After a start nothing is known, and the answers are the same.
live.stop(); live.start(); assert read(live) == read(off); compare(live, off, ends, 5)
live.stop(); off.stop(); print('passed: seed %d' % SEED)
