#!/usr/bin/env python3
"""Random tables and conditions: a DELETE removes exactly the rows that a query with the same WHERE returns.

    python3 scripts/delete_random.py target/arc 60 1        # tables, seed

A column has other types in some files than in others, and a query gives it the one that fits the files that it
reads. Those depend on the times in its condition. For each table the rows of the query, the numbers of the dry
run and of the DELETE, and the rows that are left have to agree.

With S3=1 the files are in SeaweedFS. With ANCHOR=off no table has a schema file.
"""
import collections, glob, http.client, json, os, random, shutil, signal, socket, subprocess, sys, tempfile, time
import lossy_store

BIN, TABLES, SEED = os.path.realpath(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
far = lossy_store.LossyStore(SEED) if os.environ.get('S3') else None
rnd = random.Random(SEED)
root = tempfile.mkdtemp(prefix='delete-random-')
with socket.socket() as s: s.bind(('127.0.0.1', 0)); port = s.getsockname()[1]
env = {**{k: v for k, v in os.environ.items() if not k.startswith('ARC_')}, 'HOME': root, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(port),
       'ARC_AUTH_ENABLED': 'false', 'ARC_DELETE_ENABLED': 'true', 'ARC_COMPACTION_ENABLED': 'false', 'ARC_QUERY_STABLE_SCHEMA': 'false' if os.environ.get('ANCHOR') == 'off' else 'true'}
if far:
    env.update(far.settings('here')); far.proxy.faults = False
DAY0 = 1_767_225_600    # 2026-01-01
VALUES = {
    'int': lambda: '%di' % rnd.choice([1, 5, 9, 10, 42, 100]),
    'float': lambda: '%.1f' % rnd.choice([0.5, 5, 9, 9.5, 10, 100]),
    'text': lambda: '"%s"' % rnd.choice(['1', '5', '9', '10', '42', '9.5', 'abc', '']),
    'bool': lambda: rnd.choice(['true', 'false']),
}
stats = collections.Counter()

line = http.client.HTTPConnection('127.0.0.1', port, timeout=60)     # one for all: thousands would use up the ports
def ask(path, body, db=None):
    line.request('POST', path, body, {'x-arc-database': 'd'} if db else {'Content-Type': 'application/json'})
    a = line.getresponse(); return a.status, a.read().decode(errors='replace')

def ids(table, where=None):
    """The sorted ids, or the error."""
    status, text = ask('/api/v1/query', json.dumps({'sql': 'SELECT id FROM d.%s%s' % (table, ' WHERE ' + where if where else '')}))
    o = json.loads(text)
    if status == 200 and o.get('success', True): return sorted(r[0] for r in o['data'] or [])
    return o.get('error') or text

def fill(table):
    """Files in several hours of four days, each with its own types. The ids in the copy that is in an odd place."""
    n = 0
    kinds = rnd.sample(list(VALUES), rnd.randint(1, 3))
    for _ in range(rnd.randint(2, 7)):
        at, kind, lines = DAY0 + rnd.randrange(4 * 24) * 3600, rnd.choice(kinds), []
        other = rnd.choice(kinds) if rnd.random() < 0.4 else None
        for i in range(rnd.randint(1, 4)):
            fields = ['id=%di' % n]; n += 1
            if rnd.random() < 0.9: fields.append('v=' + VALUES[kind]())
            if other: fields.append('w=' + VALUES[other]())
            lines.append('%s %s %d' % (table, ','.join(fields), (at + rnd.randrange(3600)) * 10**9 + i))
        assert ask('/api/v1/write/line-protocol', '\n'.join(lines), 'd')[0] == 204
        assert ask('/api/v1/write/line-protocol/flush', '')[0] == 200
    strange = collections.Counter()
    if not far and rnd.random() < 0.3:
        # A place where nothing of Arc writes. It can hold rows of another time than its path says.
        one = rnd.choice(glob.glob('%s/data/arc/d/%s/2026/*/*/*/*.parquet' % (root, table)))
        place = '%s/data/arc/d/%s/2026/01/0%d/%s' % (root, table, rnd.randint(1, 4), rnd.choice(['', 'other/', '05/', '05/sub/']))
        strange.subtract(ids(table))
        os.makedirs(place, exist_ok=True); shutil.copy(one, place + 'copied.parquet'); stats['odd places'] += 1
        strange.update(ids(table)); strange = +strange
    return strange

def moment(): return time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime(DAY0 + rnd.randrange(-6, 4 * 24 + 6) * rnd.choice([3600, 3600, 3599])))
def value():
    at = moment(); how = rnd.randrange(6)
    if how == 0: return "TIMESTAMP '%s'" % at
    if how == 1: return "'%sZ'" % at.replace(' ', 'T')
    if how == 2: return 'now() - INTERVAL %d HOUR' % ((time.time() - DAY0) // 3600 - rnd.randrange(4 * 24))
    return "'%s'" % at
def bounds():
    how = rnd.choice(['none', 'lower', 'lower', 'upper', 'both', 'both', 'between']); stats[how] += 1
    lower, upper = "time %s %s" % (rnd.choice(['>', '>=']), value()), "time %s %s" % (rnd.choice(['<', '<=']), value())
    if how == 'between': return ["time BETWEEN '%s' AND '%s'" % tuple(sorted([moment(), moment()]))]
    return {'none': [], 'lower': [lower], 'upper': [upper], 'both': [lower, upper]}[how]
def atom():
    c = rnd.choice(['v', 'v', 'v', 'w'])
    return rnd.choice([
        lambda: "%s %s '%s'" % (c, rnd.choice(['<', '>', '<=', '=', '<>']), rnd.choice(['5', '9', '10', '9.5'])), lambda: "%s %s '%s'" % (c, rnd.choice(['<', '>']), rnd.choice(['5', '9'])),
        lambda: '%s %s %s' % (c, rnd.choice(['<', '>', '=']), rnd.choice(['5', '9.5'])), lambda: '%s IS %sNULL' % (c, rnd.choice(['', 'NOT '])),
        lambda: "%s::VARCHAR LIKE '%s%%'" % (c, rnd.choice('19t')), lambda: "typeof(%s) = '%s'" % (c, rnd.choice(['BIGINT', 'VARCHAR', 'DOUBLE'])), lambda: 'length(%s::VARCHAR) > 1' % c, lambda: 'id %% 3 = %d' % rnd.randrange(3)])()
def condition():
    parts = [atom() if rnd.random() < 0.7 else '(%s OR %s)' % (atom(), atom()) for _ in range(rnd.choice([1, 1, 2]))] + bounds()
    rnd.shuffle(parts); text = ' AND '.join(parts)
    return text if rnd.random() < 0.95 else '%s OR (%s)' % (text, atom())

def check(table, strange):
    before = ids(table); assert isinstance(before, list), before
    where = condition(); wanted = ids(table, where)
    answers = []
    for dry in (True, False):
        status, text = ask('/api/v1/delete', json.dumps({'database': 'd', 'measurement': table, 'where': where, 'confirm': True, 'dry_run': dry})); o = json.loads(text)
        answers.append((status, o.get('deleted_count'), o.get('error'))); failed = o.get('failed_files')
    after = ids(table)
    # A table without any file has no columns.
    if not isinstance(after, list) and isinstance(wanted, list) and sorted(wanted) == before: after = []
    said = 'table %s, WHERE %s: the query %s, dry run and DELETE %s, before %s, after %s' % (table, where, wanted, answers, before, after)
    dry, real = answers
    if isinstance(wanted, str):
        # Nothing is removed that a query cannot name.
        assert after == before and all(not n for _, n, _ in answers), said
        stats['refused'] += 1; return
    if answers[1][0] == 207 and failed == ['copied.parquet']:
        # A DELETE changes no file in such a place, and says so. What it says to have deleted is gone, and nothing else.
        gone = collections.Counter(before); gone.subtract(after)
        assert dry[:2] == (200, len(wanted)) and min(gone.values()) >= 0 and gone.total() == real[1] and not gone - collections.Counter(wanted), said
        assert not collections.Counter(wanted) - gone - strange, said
        stats['odd places kept'] += 1; return
    if any(status != 200 for status, _, _ in answers):
        # DuckDB converts a text only for the rows that it looks at, and in a DELETE those can be others.
        assert real[0] != 200 and 'Conversion Error' in real[2] and (dry[0] == 200 and dry[1] == len(wanted) or 'Conversion Error' in (dry[2] or '')) and after == before, said
        stats['only the DELETE refused'] += 1; return
    assert [n for _, n, _ in answers] == [len(wanted)] * 2, said
    left = collections.Counter(before); left.subtract(wanted)
    assert after == sorted(left.elements()), said
    stats['compared'] += 1; stats['with rows'] += bool(wanted); stats['all rows'] += wanted == before

live = subprocess.Popen([BIN], cwd=root, env=env, stdout=open(root + '/log', 'ab'), stderr=subprocess.STDOUT)
try:
    end = time.time() + 40
    while True:
        assert live.poll() is None and time.time() < end, open(root + '/log').read()[-2000:]
        try:
            c = http.client.HTTPConnection('127.0.0.1', port, timeout=5); c.request('GET', '/ready')
            if c.getresponse().status == 200: break
        except OSError: pass
        time.sleep(0.05)
    for n in range(TABLES):
        strange = fill('t%d' % n)
        for _ in range(3):
            if not ids('t%d' % n) or isinstance(ids('t%d' % n), str): break
            check('t%d' % n, strange)
    assert stats['compared'] > 1.5 * TABLES and stats['with rows'] > TABLES / 2 and stats['only the DELETE refused'] < TABLES / 10, stats
    if far:
        # A query refuses the whole table for a name that DuckDB would take for a pattern, also outside of its times.
        for hour in (0, 50): assert ask('/api/v1/write/line-protocol', 'odd id=1i %d' % ((DAY0 + hour * 3600) * 10**9), 'd')[0] == 204 and ask('/api/v1/write/line-protocol/flush', '')[0] == 200
        first = [k for k in far.keys('here/') if k.startswith('d/odd/2026/01/01/')]; assert len(first) == 1
        assert far.store.call('PUT', '/%s/here/d/odd/2026/01/01/00/a[1].parquet' % far.bucket, far.get('here/' + first[0]))[0] == 200
        where = "time >= '2026-01-03'"; assert 'cannot be read from S3' in str(ids('odd', where)), ids('odd', where)
        for dry in (True, False):
            status, text = ask('/api/v1/delete', json.dumps({'database': 'd', 'measurement': 'odd', 'where': where, 'confirm': True, 'dry_run': dry}))
            assert status == 500 and 'no usable storage path' in text, (status, text)
    print('ok: a DELETE removes the rows of the query,', dict(stats))
except AssertionError:
    print('\n'.join(x for x in open(root + '/log').read().split('\n') if 'ERR' in x or 'error' in x)[-3000:]); raise
finally:
    live.send_signal(signal.SIGTERM)
    try: live.wait(40)
    except subprocess.TimeoutExpired: live.kill()
    shutil.rmtree(root, ignore_errors=True)
