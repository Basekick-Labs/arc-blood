#!/usr/bin/env python3
"""Starts the built server on logs of an older version, whose entries have no number, and counts the rows.

    python3 -B scripts/whole_entry.py target/arc

Each log has three entries over three hours: one in columns twice, and one in rows. The directory of the middle hour
cannot be made at first, so each flush stores some files and fails for the others, in every pass of the maintenance.
In the end each row has to be there once, and those of the equal entries once for each of them. Three cases:

- `blocked`: the server runs on until the hour works.
- `killed`: it is killed while the hour does not work, a few times.
- `small`: as `killed`, with `wal.recovery_batch_size` 1 and an entry of 2,001 rows.
"""
import http.client, json, os, shutil, signal, socket, struct, subprocess, sys, tempfile, time, zlib

BIN = os.path.abspath(sys.argv[1])
FIRST = 1_767_261_600_000_000  # 2026-01-01 10:00 UTC, in microseconds
NAME = 'arc-20260101_100000.000000001.wal'


def text(s): return bytes([0xA0 | len(s)]) + s.encode()
def number(x): return b'\xd3' + struct.pack('>q', x)
def array(v): return b'\xdc' + struct.pack('>H', len(v)) + b''.join(v)

def times(rows): return [FIRST + i % 3 * 3_600_000_000 + i for i in range(rows)]

def columns(rows):
    body = b'\x82' + text('m') + text('wide') + text('columns') + b'\x82' + text('time') + array([number(t) for t in times(rows)]) + text('n') + array([number(i) for i in range(rows)])
    return b'\x01' + struct.pack('>H', 2) + b'db' + body

def maps(rows):
    return array([b'\x84' + text('_database') + text('db') + text('_measurement') + text('long') + text('time') + number(t) + text('n') + number(i) for i, t in enumerate(times(rows))])

def entry(p): return struct.pack('>IQI', len(p), FIRST, zlib.crc32(p)) + p


def run(case):
    rows = 2001 if case == 'small' else 30
    root = os.path.realpath(tempfile.mkdtemp(prefix='whole_')); data, log = root + '/data', root + '/wal'; live = None
    os.makedirs(log, 0o700)
    with open(f'{log}/{NAME}', 'wb') as f: f.write(b'ARCW\0\1\1' + entry(columns(30)) * 2 + entry(maps(rows)))
    stops = [f'{data}/db/{m}/2026/01/01/11' for m in ('wide', 'long')]
    for s in stops:
        os.makedirs(os.path.dirname(s), 0o700)
        open(s, 'w').close()  # A file where a directory has to be.
    with socket.socket() as k: k.bind(('127.0.0.1', 0)); port = k.getsockname()[1]
    env = {'PATH': os.environ['PATH'], 'HOME': root, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(port),
        'ARC_AUTH_ENABLED': 'false', 'ARC_STORAGE_LOCAL_PATH': data, 'ARC_DATABASE_TEMP_DIRECTORY': root + '/tmp', 'ARC_COMPACTION_ENABLED': 'false',
        'ARC_BACKUP_ENABLED': 'false', 'ARC_WAL_ENABLED': 'true', 'ARC_WAL_DIRECTORY': log, 'ARC_WAL_RECOVERY_INTERVAL_SECONDS': '1',
        **{f'ARC_{k}_DB_PATH': data + '/arc.db' for k in ('AUTH', 'RETENTION', 'CONTINUOUS_QUERY')}, **({'ARC_WAL_RECOVERY_BATCH_SIZE': '1'} if case == 'small' else {})}

    def start():
        return subprocess.Popen([BIN], cwd=root, env=env, stdin=subprocess.DEVNULL, stdout=open(root + '/out', 'ab'), stderr=subprocess.STDOUT)

    def count(table):
        """For each hour the rows, and how many of them are different."""
        try:
            c = http.client.HTTPConnection('127.0.0.1', port, timeout=10)
            c.request('POST', '/api/v1/query', json.dumps({'sql': f"SELECT date_part('hour', time) h, count(*), count(DISTINCT n) FROM {table} GROUP BY 1 ORDER BY 1"}), {'Content-Type': 'application/json', 'x-arc-database': 'db'})
            return json.loads(c.getresponse().read()).get('data')
        except (OSError, ValueError, http.client.HTTPException): return None

    def until(hours, seconds=60):
        each = lambda n, copies: [[h, n * copies, n] for h in hours]
        want = {'wide': each(10, 2), 'long': each(rows // 3, 1)}; end = time.monotonic() + seconds
        while (got := {t: count(t) for t in want}) != want:
            assert live.poll() is None, ('the server ended', open(root + '/out').read()[-2000:])
            more = any(g and any(a[1] > b[1] for a in g for b in want[t] if a[0] == b[0]) for t, g in got.items())
            assert not more and time.monotonic() < end, (case, 'got', got, 'want', want, open(root + '/out').read()[-3000:])
            time.sleep(.1)

    try:
        live = start(); until([10, 12])
        for wait in ([.3, 1.1, 2.2] if case != 'blocked' else []):
            time.sleep(wait); live.kill(); live.wait(); live = start(); until([10, 12])
        time.sleep(3); until([10, 12], 10)  # Some passes of the maintenance.
        assert os.path.exists(f'{log}/{NAME}'), 'the log is gone before its rows are stored'
        for s in stops: os.remove(s)
        until([10, 11, 12])
        end = time.monotonic() + 30
        while os.path.exists(f'{log}/{NAME}'): assert time.monotonic() < end, 'the log stays'; time.sleep(.1)
        live.kill(); live.wait(); live = start(); until([10, 11, 12])
        live.send_signal(signal.SIGTERM); assert live.wait(60) == 0
        assert not [n for n in os.listdir(log) if n.endswith(('.wal', '.failed'))], os.listdir(log)
    finally:
        if live and live.poll() is None: live.kill(); live.wait()
        shutil.rmtree(root)


for case in ('blocked', 'killed', 'small'):
    run(case); print(case, 'ok', flush=True)
