"""A server whose Iceberg export is off deletes databases that an earlier server has exported.

    blood build arc.with_export.main -o target/arc_export && blood build arc.main -o target/arc
    target/iceberg/python/bin/python scripts/export_off.py target/arc_export target/arc target/duckdb-cli target/iceberg [ROUNDS [SEED]]

The first program makes the tables; Go Arc can do it too. The second has the export off. PyIceberg and DuckDB read what is there afterwards.
"""
import glob, http.client, json, os, random, shutil, signal, socket, sqlite3, subprocess, sys, tempfile, threading, time
import warnings; warnings.filterwarnings('ignore')
from pyiceberg.table import StaticTable

MAKER, ARC, DUCK, EXT = (os.path.realpath(p) for p in sys.argv[1:5])
ROUNDS = int(sys.argv[5]) if len(sys.argv) > 5 else 6
rnd = random.Random(int(sys.argv[6]) if len(sys.argv) > 6 else 1)
TOKEN = 'exportoff-0123456789-0123456789-abcdefg'
WAREHOUSE, PREFIX = rnd.choice([('', 'arc'), ('wh', 'arc'), ('a/wh', 'plant')])
root = os.path.realpath(tempfile.mkdtemp(prefix=os.environ.get('EXPORT_OFF_ROOT', 'export_off_'))); data = root + '/data'
s = socket.socket(); s.bind(('127.0.0.1', 0)); PORT = s.getsockname()[1]; s.close()
env = {'PATH': os.environ['PATH'], 'HOME': root, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(PORT), 'ARC_AUTH_BOOTSTRAP_TOKEN': TOKEN,
    'ARC_STORAGE_LOCAL_PATH': data, 'ARC_AUTH_DB_PATH': data + '/arc.db', 'ARC_ICEBERG_CATALOG_DB_PATH': data + '/arc.db', 'ARC_DATABASE_TEMP_DIRECTORY': root + '/tmp', 'ARC_COMPACTION_TEMP_DIRECTORY': root + '/jobs',
    'ARC_BACKUP_LOCAL_PATH': root + '/backups', 'ARC_RETENTION_DB_PATH': data + '/arc.db', 'ARC_CONTINUOUS_QUERY_DB_PATH': data + '/arc.db', 'ARC_DELETE_ENABLED': 'true',
    'ARC_ICEBERG_WAREHOUSE': f'{data}/{WAREHOUSE}' if WAREHOUSE else '', 'ARC_ICEBERG_NAMESPACE_PREFIX': PREFIX, 'ARC_ICEBERG_INGEST_EXPORT_INTERVAL': '5', 'ARC_ICEBERG_RECONCILE_INTERVAL': '5'}
live = None

def ask(method, path, body='', db='db', limit=60):
    c = http.client.HTTPConnection('127.0.0.1', PORT, timeout=limit)
    try:
        c.request(method, path, body, {'Authorization': 'Bearer ' + TOKEN, 'Content-Type': 'application/json', 'x-arc-database': db}); r = c.getresponse()
        return r.status, r.read().decode()
    finally: c.close()

def must(want, *a, **k):
    status, body = ask(*a, **k); assert status in want, (a[:2], status, body[:500]); return body

def start(program, exports, **other):
    global live
    live = subprocess.Popen([program], cwd=root, env={**env, 'ARC_ICEBERG_ENABLED': 'true' if exports else 'false', **other}, stdout=open(root + '/log', 'ab'), stderr=subprocess.STDOUT)
    end = time.time() + 60
    while time.time() < end:
        assert live.poll() is None, 'the server ended at the start'
        try:
            if ask('GET', '/ready', limit=5)[0] == 200: return
        except OSError: pass
        time.sleep(.05)
    raise AssertionError('the server is not ready after 60 s')

def stop():
    live.send_signal(signal.SIGTERM); assert live.wait(60) == 0, 'the stop failed'

def until(what, limit=60):
    """Waits until `what()` is no text any more."""
    end = time.time() + limit
    while (why := what()):
        assert time.time() < end, why
        time.sleep(.1)

def in_db(sql, *values):
    c = sqlite3.connect(data + '/arc.db', timeout=20)
    try:
        with c: return c.execute(sql, values).fetchall()
    finally: c.close()

def home(db, table): return f"{data}/{WAREHOUSE + '/' if WAREHOUSE else ''}{PREFIX}_{db}.db/{table}"

def version(db, table):
    try: return f"{home(db, table)}/metadata/v{open(home(db, table) + '/metadata/version-hint.text').read().strip()}.metadata.json"
    except FileNotFoundError: return None

def both_read(db, table):
    """What PyIceberg and DuckDB read, None without a table."""
    at = version(db, table)
    if at is None: return None
    one = sorted(StaticTable.from_metadata('file://' + at).scan(selected_fields=('id',)).to_arrow()['id'].to_pylist())
    r = subprocess.run([DUCK, '-noheader', '-list', '-c', f"LOAD '{EXT}/avro.duckdb_extension'; LOAD '{EXT}/iceberg.duckdb_extension'; SELECT id FROM iceberg_scan('{at}') ORDER BY id"], capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr[-500:]
    two = [int(x) for x in r.stdout.split()]
    assert one == two, (db, table, one[:9], two[:9]); return one

ids = 0
def write(db, table):
    global ids
    first = ids; ids += 20
    must((204,), 'POST', '/api/v1/write/line-protocol', '\n'.join(f'{table} id={i}i {time.time_ns() - i * 1000}' for i in range(first, ids)), db=db)
    must((200,), 'POST', '/api/v1/write/line-protocol/flush', db=db)
    return list(range(first, ids))

def make(tables):
    """The first program exports these tables. Returns their rows and ids."""
    start(MAKER, True)
    want = {t: write(*t) for t in tables}
    def differs():
        try: return '; '.join(f'{t} is not exported' for t in tables if (both_read(*t) or [])[-20:] != want[t])
        except Exception as e: return f'{type(e).__name__}: {e}'[:500]
    until(differs)
    stop()
    return {t: json.load(open(version(*t)))['table-uuid'] for t in tables}

def left_of(db, but=()):
    """What is still there of the exported tables of a database."""
    rows = [r[0] for r in in_db('SELECT table_name FROM iceberg_tables WHERE table_namespace = ?', PREFIX + '_' + db) if r[0] not in but]
    files = [f for f in glob.glob(home(db, '*') + '/metadata/*') if f.split('/')[-3] not in but]
    drops = in_db('SELECT space FROM arc_iceberg_drops')
    return f'rows {rows}, files {files[:3]}, drops {drops}' if rows or files or drops else ''

kills = {'before': 0, 'after': 0}
try:
    # A server that has never exported.
    start(ARC, False)
    write('db', 'cpu'); must((200,), 'DELETE', '/api/v1/databases/db?confirm=true'); stop()
    assert not in_db("SELECT name FROM sqlite_master WHERE name LIKE '%iceberg%'"), 'a server without an export has made tables for one'

    old = make([('db', 'cpu'), ('db', 'mem'), ('keep', 'cpu')]); kept = both_read('keep', 'cpu')
    # Somebody else's tables: one is elsewhere, one is where ours are.
    far = root + '/far/metadata/v1.metadata.json'; near = home('db', 'py') + '/metadata/00000-x.metadata.json'
    for name, at in (('far', far), ('py', near)):
        # Other programs do not set the properties of Arc's export.
        os.makedirs(os.path.dirname(at)); json.dump({**json.load(open(version('keep', 'cpu'))), 'properties': {}}, open(at, 'w'))
        in_db("INSERT INTO iceberg_tables (catalog_name, table_namespace, table_name, metadata_location) VALUES ('arc', ?, ?, ?)", PREFIX + '_db', name, 'file://' + at)
    start(ARC, False)
    began = time.time(); assert 'not of this server' in must((200,), 'DELETE', '/api/v1/databases/db?confirm=true'); assert time.time() - began < 5, 'the delete waited for passes that nobody runs'
    until(lambda: left_of('db', ('far', 'py')))
    assert os.path.exists(far) and os.path.exists(near) and len(in_db("SELECT 1 FROM iceberg_tables WHERE table_namespace = ?", PREFIX + '_db')) == 2, 'a table of somebody else is gone'
    log = open(root + '/log').read()
    for table in ('cpu', 'mem'): assert sum('was dropped with its database' in l and table in l for l in log.splitlines()) == 1, table
    for table in ('far', 'py'): assert f'{table} stays' in log, table
    assert both_read('keep', 'cpu') == kept
    in_db("DELETE FROM iceberg_tables WHERE table_namespace = ?", PREFIX + '_db'); shutil.rmtree(home('db', 'py'))
    # The same name again.
    write('db', 'cpu'); stop()
    new = make([('db', 'cpu')]); assert new['db', 'cpu'] != old['db', 'cpu'] and len(both_read('db', 'cpu')) == 40, both_read('db', 'cpu')

    # The catalog cannot be written while the database is deleted.
    start(ARC, False)
    lock = sqlite3.connect(data + '/arc.db', isolation_level=None); lock.execute('BEGIN IMMEDIATE')
    body = must((200,), 'DELETE', '/api/v1/databases/db?confirm=true'); assert 'iceberg_cleanup' in body and data not in body, body
    lock.execute('ROLLBACK'); lock.close()
    assert 'iceberg_cleanup' not in must((404,), 'DELETE', '/api/v1/databases/db?confirm=true')
    until(lambda: left_of('db')); stop()

    # Settings with which the server cannot tell where the tables are, or that name another catalog: they are named, and go once that is right.
    for other in ({'ARC_ICEBERG_WAREHOUSE': 's3://bucket/wh'}, {'ARC_ICEBERG_WAREHOUSE': '/elsewhere'}, 'another file'):
        make([('db', 'cpu'), ('db', 'mem')])
        if other == 'another file':
            shutil.copy(data + '/arc.db', root + '/other.db'); other = {'ARC_ICEBERG_CATALOG_DB_PATH': root + '/other.db'}
            held = in_db('SELECT * FROM iceberg_tables'); in_db('DELETE FROM iceberg_tables')
        else: held = None
        size = os.path.getsize(root + '/log'); start(ARC, False, **other)
        began = time.time(); body = must((200,), 'DELETE', '/api/v1/databases/db?confirm=true'); assert 'iceberg_cleanup' in body and time.time() - began < 5, body
        said = [l for l in open(root + '/log').read()[size:].splitlines() if 'stay' in l]
        assert len(said) == 2 and 'cpu, mem' in said[1], said
        assert version('db', 'cpu'); stop()
        if held: in_db(f"INSERT INTO iceberg_tables VALUES ({','.join('?' * len(held[0]))})", *held[0]); [in_db(f"INSERT INTO iceberg_tables VALUES ({','.join('?' * len(r))})", *r) for r in held[1:]]
        start(ARC, False)
        must((404,), 'DELETE', '/api/v1/databases/db?confirm=true'); until(lambda: left_of('db')); stop()

    # The first version was never published, as on a full disk.
    make([('db', 'cpu'), ('db', 'mem')])
    for f in glob.glob(home('db', 'cpu') + '/metadata/v*'): os.remove(f)
    start(ARC, False); assert 'iceberg_cleanup' not in must((200,), 'DELETE', '/api/v1/databases/db?confirm=true'); until(lambda: left_of('db')); stop()

    # A drop that cannot end, then a start that cannot tell where the tables are, then the right settings again.
    make([('db', 'cpu'), ('db', 'mem')]); start(ARC, False)
    os.chmod(home('db', 'cpu') + '/metadata', 0o500)
    assert 'iceberg_cleanup' in must((200,), 'DELETE', '/api/v1/databases/db?confirm=true'); stop()
    os.chmod(home('db', 'cpu') + '/metadata', 0o700)
    start(ARC, False, ARC_ICEBERG_WAREHOUSE='s3://bucket/wh'); time.sleep(1.5); stop()
    assert version('db', 'cpu') and in_db('SELECT 1 FROM arc_iceberg_drops'), 'a drop ended that this server could not end'
    start(ARC, False); until(lambda: left_of('db')); stop()

    # Two catalogs with tables, and one in another file that somebody holds locked at the start.
    for locked in (False, True):
        make([('db', 'cpu')]); shutil.copy(data + '/arc.db', root + '/two.db'); held = None
        if locked:
            held = sqlite3.connect(root + '/two.db', isolation_level=None); held.execute('PRAGMA journal_mode = DELETE'); held.execute('BEGIN EXCLUSIVE')
        start(ARC, False, ARC_ICEBERG_CATALOG_DB_PATH=root + '/two.db')
        if held: held.execute('ROLLBACK'); held.close()
        assert 'iceberg_cleanup' in must((200,), 'DELETE', '/api/v1/databases/db?confirm=true'), 'the other catalog was not named'
        until(lambda: left_of('db')); stop()

    # While the export is off, the warehouse counts as a database, as in Go Arc. Somebody deletes it during a drop.
    if WAREHOUSE:
        make([('db', 'cpu'), ('db', 'mem')]); start(ARC, False)
        must((200,), 'DELETE', '/api/v1/databases/db?confirm=true')
        must((200, 404), 'DELETE', f"/api/v1/databases/{WAREHOUSE.split('/')[0]}?confirm=true")
        until(lambda: left_of('db')); write('db', 'cpu'); stop()
        in_db('DELETE FROM iceberg_tables'); make([('db', 'cpu'), ('keep', 'cpu')]); kept = both_read('keep', 'cpu')

    # Kills. Either the database is as before, with its table, or nobody finds the table.
    for _ in range(ROUNDS):
        make([('db', 'cpu'), ('db', 'mem')])
        start(ARC, False)
        def delete():
            try: ask('DELETE', '/api/v1/databases/db?confirm=true')
            except (OSError, http.client.HTTPException): pass
        t = threading.Thread(target=delete); t.start()
        time.sleep(rnd.random() ** 2 * .15); live.kill(); live.wait(); t.join()
        begun = bool(in_db('SELECT 1 FROM arc_iceberg_drops')) or not in_db("SELECT 1 FROM iceberg_tables WHERE table_namespace = ?", PREFIX + '_db')
        kills['after' if begun else 'before'] += 1
        if not begun: assert both_read('db', 'cpu') and both_read('db', 'mem'), 'data is gone before the drop was written down'
        start(ARC, False)
        if begun: until(lambda: left_of('db'))
        must((200, 404), 'DELETE', '/api/v1/databases/db?confirm=true')
        until(lambda: left_of('db'))
        stop()
    assert both_read('keep', 'cpu') == kept
    print('ok', 'warehouse', repr(WAREHOUSE), 'kills before and after the drop was written down:', kills)
    shutil.rmtree(root)
except BaseException:
    print(''.join(open(root + '/log', errors='replace').readlines()[-30:])); print('kept:', root)
    raise
finally:
    if live and live.poll() is None: live.kill(); live.wait()
