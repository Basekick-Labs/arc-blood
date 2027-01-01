"""Kills a server that exports Iceberg tables, while rows are deleted, retention runs, and a database is dropped.

    blood build arc.with_export.main -o target/arc_export
    target/iceberg/python/bin/python scripts/export_kill.py target/arc_export target/duckdb-cli target/iceberg 12 1     # kills, seed

Each round writes rows, lets a delete, a retention run, a drop and more writes run side by side, and ends the server at a random moment:
mostly with a kill, sometimes with SIGTERM. Some rounds wait first until the new rows are exported, so that the kill meets a version that
names the files which go. After the next start PyIceberg and DuckDB must come to the rows that Arc gives, for each table. No row that
was flushed and that nobody deleted may be missing. A dropped database has no table left, and arc.db has no open drop and no note of missing files.
"""
import glob, http.client, json, os, random, shutil, signal, socket, sqlite3, subprocess, sys, tempfile, threading, time
import warnings; warnings.filterwarnings('ignore')
from pyiceberg.table import StaticTable

BIN, DUCK, EXT, KILLS, SEED = os.path.realpath(sys.argv[1]), os.path.realpath(sys.argv[2]), os.path.realpath(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5])
WAREHOUSE = ['', 'wh', 'a/b/wh'][SEED % 3]
rnd = random.Random(SEED)
root = tempfile.mkdtemp(prefix='export_kill_'); data = root + '/data'
s = socket.socket(); s.bind(('127.0.0.1', 0)); PORT = s.getsockname()[1]; s.close()
TOKEN = 'export-kill-0123456789-0123456789-abcd'
env = {'PATH': os.environ['PATH'], 'HOME': root, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_PORT': str(PORT), 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_AUTH_BOOTSTRAP_TOKEN': TOKEN,
    'ARC_STORAGE_LOCAL_PATH': data, 'ARC_AUTH_DB_PATH': data + '/arc.db', 'ARC_DATABASE_TEMP_DIRECTORY': root + '/tmp', 'ARC_COMPACTION_TEMP_DIRECTORY': root + '/jobs', 'ARC_BACKUP_ENABLED': 'false',
    'ARC_RETENTION_DB_PATH': data + '/arc.db', 'ARC_CONTINUOUS_QUERY_DB_PATH': data + '/arc.db', 'ARC_WAL_ENABLED': 'true', 'ARC_WAL_DIRECTORY': root + '/wal', 'ARC_SERVER_SHUTDOWN_TIMEOUT': '10', 'ARC_LOG_FORMAT': 'json',
    'ARC_DELETE_ENABLED': 'true', 'ARC_ICEBERG_ENABLED': 'true', 'ARC_ICEBERG_WAREHOUSE': f'{data}/{WAREHOUSE}' if WAREHOUSE else '', 'ARC_ICEBERG_INGEST_EXPORT_INTERVAL': '5', 'ARC_ICEBERG_RECONCILE_INTERVAL': '5'}
live, DAY = None, 86_400_000_000_000
stats = {'kills': 0, 'terms': 0, 'exported_before': 0, 'noted': 0, 'drops_taken_up': 0, 'reads': 0, 'failed_reads': 0, 'failed_while_stopping': 0, 'answered': 0, 'backlog': 0}

def ask(method, path, body='', db='db', limit=60):
    c = http.client.HTTPConnection('127.0.0.1', PORT, timeout=limit)
    try:
        c.request(method, path, body, {'Authorization': 'Bearer ' + TOKEN, 'Content-Type': 'application/json', 'x-arc-database': db}); r = c.getresponse()
        return r.status, r.read().decode()
    finally: c.close()

def must(want, *a, **k):
    status, body = ask(*a, **k); assert status in want, (a[:2], status, body[:500]); return body

def metric(name):
    found = [line.split()[1] for line in must((200,), 'GET', '/metrics').splitlines() if line.startswith(f'arc_iceberg_{name} ')]
    assert len(found) == 1, (name, found); return float(found[0])

def start():
    global live
    live = subprocess.Popen([BIN], cwd=root, env=env, stdout=open(root + '/log', 'ab'), stderr=subprocess.STDOUT)
    end = time.time() + 60
    while time.time() < end:
        assert live.poll() is None, 'the server ended at the start'
        try:
            if ask('GET', '/ready', limit=5)[0] == 200: return
        except OSError: pass
        time.sleep(.05)
    raise AssertionError('the server is not ready after 60 s')

def rows(table):
    db, name = table.split('.')
    status, body = ask('POST', '/api/v1/query', json.dumps({'sql': f'SELECT id FROM {name} ORDER BY id'}), db=db)
    got = json.loads(body)
    if got.get('success'): return [r[0] for r in got['data'] or []]
    # A table without files.
    assert 'No files found' in body or 'not exist' in body or 'no data' in body.lower(), body[:500]
    return []

def metadata(table):
    db, name = table.split('.')
    return f"{data}/{WAREHOUSE + '/' if WAREHOUSE else ''}arc_{db}.db/{name}/metadata"

def version(table):
    try: n = open(metadata(table) + '/version-hint.text').read().strip()
    except FileNotFoundError: return None
    return f'{metadata(table)}/v{n}.metadata.json'

def exported(table):
    at = version(table)
    if at is None: return []
    stats['reads'] += 1
    return sorted(StaticTable.from_metadata('file://' + at).scan(selected_fields=('id',)).to_arrow()['id'].to_pylist())

def by_duckdb(table):
    at = version(table)
    if at is None: return []
    sql = f"LOAD '{EXT}/avro.duckdb_extension'; LOAD '{EXT}/iceberg.duckdb_extension'; SELECT id FROM iceberg_scan('{at}') ORDER BY id"
    r = subprocess.run([DUCK, '-noheader', '-list', '-c', sql], capture_output=True, text=True, timeout=60); assert r.returncode == 0, r.stderr[-500:]
    return [int(x) for x in r.stdout.split()]

def in_db(sql):
    c = sqlite3.connect(f'file:{data}/arc.db?mode=ro', uri=True, timeout=20)
    try: return c.execute(sql).fetchall()
    finally: c.close()

def until(what, limit=60):
    """Waits until `what()` is no text any more."""
    end, why = time.time() + limit, ''
    while True:
        try: why = what()
        except Exception as e: why = f'{type(e).__name__}: {e}'[:600]
        if not why: return
        assert time.time() < end, why
        time.sleep(.25)

def same(table):
    want = rows(table)
    got = exported(table)
    if got != want: return f'{table}: Arc has {len(want)} rows, PyIceberg {len(got)}; missing {sorted(set(want) - set(got))[:5]}, more {sorted(set(got) - set(want))[:5]}, twice {len(got) - len(set(got))}'
    got = by_duckdb(table)
    return '' if got == want else f'{table}: Arc has {len(want)} rows, DuckDB {len(got)}'

ids = 0
def write(db, table, days_ago, host, count=20):
    """Returns the ids, once the rows are in files."""
    global ids
    first = ids; ids += count; now = time.time_ns()
    must((204,), 'POST', '/api/v1/write/line-protocol', '\n'.join(f'{table},host={host} id={i}i {now - int(days_ago * DAY) - i * 1000}' for i in range(first, first + count)), db=db)
    must((200,), 'POST', '/api/v1/write/line-protocol/flush', db=db)
    return set(range(first, first + count))

kept = {'db.cpu': set(), 'db.old': set()}
try:
    start()
    must((201,), 'POST', '/api/v1/retention', json.dumps({'name': 'p', 'database': 'db', 'measurement': 'old', 'retention_days': 30, 'buffer_days': 0, 'is_active': True}))
    policy = json.loads(must((200,), 'GET', '/api/v1/retention')); policy = (policy.get('policies') if isinstance(policy, dict) else policy)[0]['id']
    n = 0
    while stats['kills'] < KILLS:
        n += 1
        kept['db.cpu'] |= write('db', 'cpu', rnd.choice([0, 1]), 'stays')
        # Files of which every row goes, and files of which some do.
        write('db', 'cpu', 0, f'goes{n}'); mixed = write('db', 'cpu', 2, 'stays', 10); kept['db.cpu'] |= mixed
        kept['db.old'] |= write('db', 'old', 1, 'a')
        for d in (40, 41, 55): write('db', 'old', d, 'a')
        write('gone', 'm', 0, 'a'); write('gone', 'm2', 3, 'a')
        if rnd.random() < .6:
            until(lambda: same('db.cpu') or same('db.old') or same('gone.m')); stats['exported_before'] += 1
        first_in_race = ids
        end, ending, stopping, broken, sure, answers = threading.Event(), threading.Event(), threading.Event(), [], {'db.cpu': set()}, []
        def quiet(f, *a):
            try:
                got = f(*a)
                # An answer that comes before the end counts; a refusal means that the race tests nothing.
                if got: answers.append((a[:2], *got, ending.is_set()))
            except (OSError, http.client.HTTPException, AssertionError): pass
        def more():
            while not end.is_set(): sure['db.cpu'] |= write('db', 'cpu', 0, 'stays', 5); time.sleep(.02)
        def read():
            # An engine that is at work meanwhile. A read that began before a new version can meet a file that is gone, and the next one
            # works. When the version is still the same, files went without one: only after a stop signal, when nobody waits for it.
            while not end.is_set():
                before = version('db.old')
                try: exported('db.old')
                except Exception as e:
                    stats['failed_reads'] += 1
                    if version('db.old') == before:
                        stats['failed_while_stopping'] += stopping.is_set()
                        if not stopping.is_set(): broken.append(f'{type(e).__name__}: {e}'[:400])
        jobs = [(ask, 'POST', '/api/v1/delete', json.dumps({'database': 'db', 'measurement': 'cpu', 'where': f"host = 'goes{n}'", 'confirm': True})),
            (ask, 'POST', f'/api/v1/retention/{policy}/execute', '{"confirm":true}'), (ask, 'DELETE', '/api/v1/databases/gone?confirm=true'), (more,), (read,)]
        rnd.shuffle(jobs)
        work = [threading.Thread(target=quiet, args=j) for j in jobs]
        for t in work: t.start()
        time.sleep(rnd.random() ** 2 * 1.5)
        ending.set()
        if rnd.random() < .2:
            stopping.set(); live.send_signal(signal.SIGTERM); stats['terms'] += 1
            try: code = live.wait(60)
            except subprocess.TimeoutExpired: raise AssertionError('the server does not stop')
            assert code == 0, f'the stop ended with {code}'
        else: live.kill(); live.wait(); stats['kills'] += 1
        end.set()
        for t in work: t.join()
        kept['db.cpu'] |= sure['db.cpu']
        for call, status, body, late in answers: assert status == 200 or late and status >= 500, (call, status, body[:300])
        stats['answered'] += len(answers)
        assert not broken, ('the published version of db.old names files that are gone', len(broken), broken[0])
        stats['noted'] += bool(in_db('SELECT 1 FROM arc_iceberg_missing')); stats['drops_taken_up'] += bool(in_db('SELECT 1 FROM arc_iceberg_drops'))
        start()
        until(lambda: same('db.cpu') or same('db.old'))
        for table, want in kept.items(): assert want <= set(rows(table)), f'{table}: {len(want - set(rows(table)))} rows are gone that nobody deleted'
        until(lambda: 'an open drop' if in_db('SELECT 1 FROM arc_iceberg_drops') else 'a note of missing files' if in_db('SELECT 1 FROM arc_iceberg_missing') else '')
        # Nothing is left to do, and the status says so for both tables.
        def status():
            seen = json.loads(must((200,), 'GET', '/api/v1/iceberg/status'))
            good = {(t['database'], t['measurement']) for t in seen['tables'] if t['state'] == 'ok' and t['exported']}
            return '' if seen['status'] == 'ok' and seen['complete'] and {('db', 'cpu'), ('db', 'old')} <= good else f'the status: {seen}'[:900]
        until(status)
        # What this process writes is late by seconds, and then nothing waits. What was there before it counts apart.
        until(lambda: f"waiting for {waits} s" if (waits := metric('export_pending_seconds')) else '')
        stats['backlog'] += metric('export_backlog_files_total')
        before = metric('export_lag_seconds_count')
        kept['db.cpu'] |= write('db', 'cpu', 0, 'stays', 3)
        until(lambda: same('db.cpu'))
        until(lambda: '' if metric('export_lag_seconds_count') > before and metric('export_pending_seconds') == 0 else f"late files {before} -> {metric('export_lag_seconds_count')}, waiting for {metric('export_pending_seconds')} s")
        late = metric('export_lag_seconds_sum') / metric('export_lag_seconds_count'); assert 0 <= late < 60, late
        # The second time nothing is in the way.
        must((200, 404), 'DELETE', '/api/v1/databases/gone?confirm=true')
        until(lambda: f'a table of the dropped database: {left}' if (left := glob.glob(metadata('gone.*') + '/*')) or in_db("SELECT 1 FROM iceberg_tables WHERE table_namespace = 'arc_gone'") else '')
        must((200,), 'POST', '/api/v1/delete', json.dumps({'database': 'db', 'measurement': 'cpu', 'where': f"host = 'goes{n}'", 'confirm': True}))
        must((200,), 'POST', f'/api/v1/retention/{policy}/execute', '{"confirm":true}')
        # A write that got no answer may have stored its rows.
        kept['db.cpu'] |= {i for i in rows('db.cpu') if first_in_race <= i < ids}
        for table, want in kept.items(): assert rows(table) == sorted(want), f'{table}: {len(rows(table))} rows instead of {len(want)}'
        until(lambda: same('db.cpu') or same('db.old'))
    assert stats['answered'] and stats['exported_before'], 'nothing happened at the same time'
    assert stats['backlog'], 'no file of an earlier process was counted'
    print('ok', 'warehouse', repr(WAREHOUSE), stats)
    live.send_signal(signal.SIGTERM); assert live.wait(60) == 0
    shutil.rmtree(root)
except BaseException:
    print(''.join(open(root + '/log', errors='replace').readlines()[-40:])); print('kept:', root, 'seed', SEED, stats)
    raise
finally:
    if live and live.poll() is None: live.kill(); live.wait()
