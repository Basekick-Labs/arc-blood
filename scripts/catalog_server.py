"""The server exports what is written to it, and PyIceberg finds and reads the tables through its own catalog.

    blood build arc.with_export.main -o target/arc_export
    target/iceberg/python/bin/python scripts/catalog_server.py target/arc_export

Once with the warehouse in the root of the storage and the usual prefix, once with both changed. Then the catalog without the export,
which must not start, and the export without the catalog, which has no such routes.
"""
import http.client, json, os, shutil, signal, socket, subprocess, sys, tempfile, time
import warnings; warnings.filterwarnings('ignore')
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchTableError, UnauthorizedError

BIN = os.path.realpath(sys.argv[1])
TOKEN = 'catalog-0123456789-0123456789-abcdefgh'
HOUR = 1_767_225_600_000_000_000


class Arc:
    def __init__(self, **more):
        self.root = os.path.realpath(tempfile.mkdtemp(prefix='catalog_server_'))
        self.data = self.root + '/data'
        s = socket.socket(); s.bind(('127.0.0.1', 0)); self.port = s.getsockname()[1]; s.close()
        self.env = {'PATH': os.environ['PATH'], 'HOME': self.root, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(self.port),
            'ARC_AUTH_BOOTSTRAP_TOKEN': TOKEN, 'ARC_STORAGE_LOCAL_PATH': self.data, 'ARC_AUTH_DB_PATH': self.data + '/arc.db', 'ARC_DATABASE_TEMP_DIRECTORY': self.root + '/tmp',
            'ARC_COMPACTION_TEMP_DIRECTORY': self.root + '/jobs', 'ARC_BACKUP_LOCAL_PATH': self.root + '/backups', 'ARC_RETENTION_DB_PATH': self.data + '/arc.db',
            'ARC_CONTINUOUS_QUERY_DB_PATH': self.data + '/arc.db', 'ARC_ICEBERG_INGEST_EXPORT_INTERVAL': '5', 'ARC_DELETE_ENABLED': 'true'}
        self.env.update({k: v.replace('DATA', self.data) for k, v in more.items()})
        self.live = None

    def start(self):
        self.live = subprocess.Popen([BIN], cwd=self.root, env=self.env, stdout=open(self.root + '/log', 'ab'), stderr=subprocess.STDOUT)
        end = time.time() + 60
        while time.time() < end:
            if self.live.poll() is not None: return self.live.returncode
            try:
                if self.ask('GET', '/ready')[0] == 200: return None
            except OSError: pass
            time.sleep(.05)
        raise AssertionError('not ready after 60 s')

    def ask(self, method, path, body='', token=TOKEN, **headers):
        c = http.client.HTTPConnection('127.0.0.1', self.port, timeout=30)
        try:
            c.request(method, path, body, {**({'Authorization': 'Bearer ' + token} if token else {}), **headers}); r = c.getresponse()
            return r.status, r.read().decode()
        finally: c.close()

    def write(self, numbers):
        lines = '\n'.join(f'cpu,host=h{n % 3} v={n / 4},n={n}i {HOUR + n * 1_000_000_000}' for n in numbers)
        status, body = self.ask('POST', '/api/v1/write/line-protocol', lines, **{'x-arc-database': 'plant'})
        assert status == 204, (status, body)
        status, body = self.ask('POST', '/api/v1/write/line-protocol/flush')
        assert status == 200, (status, body)

    def catalog(self, token=TOKEN): return load_catalog('arc', type='rest', uri=f'http://127.0.0.1:{self.port}/iceberg', token=token)

    def stop(self):
        if self.live and self.live.poll() is None:
            self.live.send_signal(signal.SIGTERM); self.live.wait(60)

    def log(self): return open(self.root + '/log').read()


def until(what, want, get):
    end = time.time() + 60
    while True:
        try: got = get()
        except NoSuchTableError: got = None
        if got == want: return
        assert time.time() < end, f'{what}: got {str(got)[:300]}, want {str(want)[:300]}'
        time.sleep(.3)


def served(space, **more):
    arc = Arc(ARC_ICEBERG_ENABLED='true', ARC_ICEBERG_REST_CATALOG_ENABLED='true', **more)
    try:
        assert arc.start() is None, arc.log()
        assert 'Iceberg REST catalog enabled (read-only)' in arc.log()
        c = arc.catalog()
        numbers = lambda: sorted(c.load_table((space, 'cpu')).scan().to_arrow()['n'].to_pylist())
        arc.write(range(50)); until('the first rows', list(range(50)), numbers)
        assert c.list_namespaces() == [(space,)] and c.list_tables(space) == [(space, 'cpu')]
        assert c.load_table((space, 'cpu')).location().startswith('file://')
        # A table that is exported again is not answered from before.
        arc.write(range(50, 80)); until('the rows after them', list(range(80)), numbers)
        assert arc.ask('GET', '/iceberg/v1/config', token='')[0] == 401
        try: arc.catalog('no-such-token').list_namespaces(); raise AssertionError('a wrong token was let in')
        except UnauthorizedError: pass
        status, body = arc.ask('POST', '/api/v1/auth/tokens', json.dumps({'name': 'writer', 'permissions': ['write']}), **{'Content-Type': 'application/json'})
        assert status in (200, 201), (status, body)
        assert arc.ask('GET', '/iceberg/v1/namespaces/%s/tables/cpu' % space, token=json.loads(body)['token'])[0] == 403
        status, body = arc.ask('POST', '/iceberg/v1/namespaces', '{}')
        assert status == 406 and json.loads(body)['error']['type'] == 'UnsupportedOperationException', (status, body)
        arc.stop(); assert arc.live.returncode == 0, arc.log()[-2000:]
        assert arc.start() is None, arc.log()
        assert numbers() == list(range(80))
        # What the server deletes is gone from the catalog.
        status, body = arc.ask('DELETE', '/api/v1/databases/plant?confirm=true')
        assert status == 200, (status, body)
        until('no tables', [], lambda: [t for s in c.list_namespaces() for t in c.list_tables(s)])
    except BaseException:
        print(arc.log()[-4000:]); raise
    finally: arc.stop(); shutil.rmtree(arc.root)


served('arc_plant')
served('lake_plant', ARC_ICEBERG_WAREHOUSE='DATA/a/b/wh', ARC_ICEBERG_NAMESPACE_PREFIX='lake')

arc = Arc(ARC_ICEBERG_REST_CATALOG_ENABLED='true')
try:
    assert arc.start() not in (None, 0) and 'iceberg.rest_catalog_enabled=true requires iceberg.enabled=true' in arc.log(), arc.log()
finally: arc.stop(); shutil.rmtree(arc.root)
arc = Arc(ARC_ICEBERG_ENABLED='true')
try:
    assert arc.start() is None, arc.log()
    assert arc.ask('GET', '/iceberg/v1/config')[0] == 404
finally: arc.stop(); shutil.rmtree(arc.root)
# Without authentication everybody may read, as everywhere else in the server.
arc = Arc(ARC_ICEBERG_ENABLED='true', ARC_ICEBERG_REST_CATALOG_ENABLED='true', ARC_AUTH_ENABLED='false')
try:
    assert arc.start() is None, arc.log()
    assert arc.ask('GET', '/iceberg/v1/config', token='')[0] == 200
finally: arc.stop(); shutil.rmtree(arc.root)
print('ok: the catalog of the server serves what the server exports')
