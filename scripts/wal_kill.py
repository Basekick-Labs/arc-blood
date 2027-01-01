#!/usr/bin/env python3
"""Kills the built server again and again while clients write, and counts the rows that come back.

    python3 scripts/wal_kill.py target/arc ROUNDS [SEED]

Each round has a directory of its own and several lives. Two clients write rows with unique ids, one
in line protocol and one in MessagePack, and wait for each answer. Some lives end with SIGKILL, some
with SIGTERM, before or while the clients stop, and some with SIGKILL soon after SIGTERM. Some starts
are killed too, which can hit the recovery. What must hold at the end:

- `wal.ack_mode` `durable`: every row that was answered with 204 is there, once.
- `queued`: nothing is there twice, and what is missing of a life are the last rows of each client.
- A row that was not answered is there at most once.
- After a clean end the directory of the log has no file but the one that reserves space.
- Every write is answered with 204, or refused with 503.

After the rounds, with `queued`: many clients fill the queue of the log, SIGTERM comes, and SIGKILL at a
random moment of the end. Nothing may be there twice.
"""
import atexit, http.client, json, os, random, shutil, signal, socket, struct, subprocess, sys, tempfile, threading, time

BIN, ROUNDS = os.path.abspath(sys.argv[1]), int(sys.argv[2])
rnd = random.Random(int(sys.argv[3]) if len(sys.argv) > 3 else 1)


def text(s):
    return bytes([0xA0 | len(s)]) + s.encode()


def packed(i, n):
    """A columnar body with the ids `i` up to `i + n`."""
    def ints(v): return bytes([0xDC]) + struct.pack('>H', len(v)) + b''.join(b'\xd3' + struct.pack('>q', x) for x in v)
    ids = list(range(i, i + n))
    return b'\x82' + text('m') + text('mp') + text('columns') + b'\x82' + text('time') + ints([1_700_000_000_000 + x for x in ids]) + text('id') + ints(ids)


def lines(i, n):
    return '\n'.join('lp,host=h%d id=%di %d' % (x % 3, x, (1_700_000_000_000 + x) * 1_000_000) for x in range(i, i + n)).encode()


class Server:
    def __init__(self, root, env, killed_after=None):
        with socket.socket() as s:
            s.bind(('127.0.0.1', 0)); self.port = s.getsockname()[1]
        self.log = open(root + '/server.log', 'ab')
        self.p = subprocess.Popen([BIN], cwd=root, env={**env, 'ARC_SERVER_PORT': str(self.port)}, stdout=self.log, stderr=self.log)
        atexit.register(self.p.kill)  # Does nothing once it has ended.
        if killed_after is not None:
            time.sleep(killed_after); self.p.kill(); self.p.wait(); self.log.close()
            return
        end = time.time() + 30
        while True:
            try:
                if self.ask('GET', '/health')[0] == 200: return
            except OSError: pass
            assert self.p.poll() is None and time.time() < end, 'the server does not start'
            time.sleep(0.02)

    def ask(self, method, path, body=None, headers={}):
        c = http.client.HTTPConnection('127.0.0.1', self.port, timeout=30)
        try:
            c.request(method, path, body, headers); r = c.getresponse()
            return r.status, r.read()
        finally: c.close()

    def rows(self, table):
        status, body = self.ask('POST', '/api/v1/query', json.dumps({'sql': 'SELECT id, count(*) AS n FROM k.%s GROUP BY id' % table}), {'Content-Type': 'application/json'})
        assert status == 200, body
        return {i: n for i, n in json.loads(body)['data']}

    def end(self, sig):
        self.p.send_signal(sig)
        code = self.p.wait(60); self.log.close()
        return code


def client(server, table, first, acked, tried, stop, wrong):
    i = first
    while not stop.is_set():
        n = 1 + i % 4
        tried.append((i, n))
        try:
            if table == 'lp': status, body = server.ask('POST', '/api/v1/write/line-protocol', lines(i, n), {'x-arc-database': 'k'})
            else: status, body = server.ask('POST', '/api/v1/write/msgpack', packed(i, n), {'x-arc-database': 'k', 'Content-Type': 'application/msgpack'})
        except (OSError, http.client.HTTPException): return
        if status == 204: acked.append((i, n))
        elif status != 503: wrong.append((table, status, body)); return
        i += n
        time.sleep(0.002)


def expand(parts): return [x for i, n in parts for x in range(i, i + n)]


totals = dict(rows=0, killed=0, starts_killed=0, ended=0, missing_queued=0)
for r in range(ROUNDS):
    root = tempfile.mkdtemp(prefix='arc-wal-kill-')
    durable = r % 3 != 2
    age = rnd.choice(['20', '200', '5000'])
    env = {k: v for k, v in os.environ.items() if not k.startswith('ARC_')}
    env.update(ARC_TELEMETRY_ENABLED='false', ARC_AUTH_ENABLED='false', ARC_SERVER_HOST='127.0.0.1', ARC_WAL_ENABLED='true',
               ARC_WAL_ACK_MODE='durable' if durable else 'queued', ARC_WAL_MAX_SIZE_MB='1', ARC_WAL_RECOVERY_INTERVAL_SECONDS='1',
               ARC_INGEST_MAX_BUFFER_AGE_MS=age, ARC_INGEST_MAX_BUFFER_SIZE=str(rnd.choice([10, 1000])), ARC_SERVER_SHUTDOWN_TIMEOUT='30')
    # Every key of the log gets a value that is not its default in some rounds.
    env.update(ARC_WAL_SYNC_MODE=rnd.choice(['fsync', 'fdatasync', 'async']), ARC_WAL_SYNC_BYTES=rnd.choice(['1', '1048576']),
               ARC_WAL_ACK_TIMEOUT_SECONDS=rnd.choice(['0', '30']), ARC_WAL_MAX_AGE_SECONDS=rnd.choice(['1', '3600']),
               ARC_WAL_RECOVERY_BATCH_SIZE=rnd.choice(['1', '10000']), ARC_WAL_DIRECTORY=rnd.choice(['./data/wal', './logs/own wal']))
    if durable: env['ARC_WAL_BUFFER_SIZE'] = rnd.choice(['1', '10000'])
    wal = os.path.join(root, env['ARC_WAL_DIRECTORY'])
    print('round %d: %s, buffer age %s ms, %s' % (r + 1, 'durable' if durable else 'queued', age, root), flush=True)
    lives, next_id, wrong = [], 1, []
    for life in range(4):
        for _ in range(rnd.choice([0, 0, 1, 2])): Server(root, env, rnd.random() * 0.2); totals['starts_killed'] += 1
        s = Server(root, env)
        stop, runs = threading.Event(), {}
        for table in ('lp', 'mp'):
            acked, tried = [], []
            t = threading.Thread(target=client, args=(s, table, next_id, acked, tried, stop, wrong)); t.start()
            runs[table] = (t, acked, tried)
        time.sleep(rnd.choice([0.05, 0.3, 1.2]) * (0.5 + rnd.random()))
        how = rnd.choice(['kill', 'kill', 'kill', 'clean', 'busy', 'late kill'])
        if how == 'clean': stop.set(); [t.join() for t, _, _ in runs.values()]
        if how == 'late kill': s.p.send_signal(signal.SIGTERM); time.sleep(rnd.random() * 0.1)
        code = s.end(signal.SIGTERM if how in ('clean', 'busy') else signal.SIGKILL)
        # Whoever is killed late may have ended already.
        clean = how in ('clean', 'busy') or (how == 'late kill' and code == 0)
        stop.set(); [t.join() for t, _, _ in runs.values()]
        assert code == (0 if clean else -signal.SIGKILL), code
        if clean: assert not [f for f in os.listdir(wal) if f.endswith('.wal')], os.listdir(wal)
        totals['ended' if clean else 'killed'] += 1
        lives.append((clean, runs))
        next_id = 1 + max(i + n for _, _, tried in runs.values() for i, n in tried + [(next_id, 1)])
    assert not wrong, wrong[0]
    for table in ('lp', 'mp'): assert any(runs[table][1] for _, runs in lives), 'no write to %s was confirmed' % table
    s = Server(root, env)
    assert s.ask('POST', '/api/v1/write/line-protocol/flush')[0] == 200
    for table in ('lp', 'mp'):
        got = s.rows(table)
        twice = [i for i, n in got.items() if n > 1]
        assert not twice, ('twice', table, len(twice), sorted(twice)[:5])
        known = set()
        for clean, runs in lives:
            _, acked, tried = runs[table]
            known |= set(expand(tried))
            missing = [i for i in expand(acked) if i not in got]
            totals['rows'] += len(expand(acked)); totals['missing_queued'] += len(missing)
            if durable or clean: assert not missing, ('lost', table, len(missing), missing[:5])
            else: assert missing == expand(acked)[len(expand(acked)) - len(missing):], ('a gap', table, missing[:5])
        assert set(got) <= known, 'rows that nobody wrote'
    assert s.end(signal.SIGTERM) == 0
    assert set(os.listdir(wal)) <= {'.arc-wal-reserve', '.arc-server.lock'}, os.listdir(wal)
    shutil.rmtree(root)


def long_queue(wait):
    """`wait`: how long the server has for its end before it is killed."""
    root = tempfile.mkdtemp(prefix='arc-wal-kill-')
    env = {k: v for k, v in os.environ.items() if not k.startswith('ARC_')}
    env.update(ARC_TELEMETRY_ENABLED='false', ARC_AUTH_ENABLED='false', ARC_SERVER_HOST='127.0.0.1', ARC_WAL_ENABLED='true', ARC_WAL_ACK_MODE='queued',
               ARC_INGEST_MAX_BUFFER_AGE_MS='5000', ARC_INGEST_MAX_BUFFER_SIZE='10000',
               ARC_WAL_SYNC_MODE='fsync', ARC_WAL_SYNC_BYTES='1', ARC_WAL_BUFFER_SIZE='1000000')  # Slower than the buffer.
    s, stop, acked, wrong = Server(root, env), threading.Event(), [], []

    def write(first):
        c, i = http.client.HTTPConnection('127.0.0.1', s.port, timeout=30), first
        while not stop.is_set():
            c.request('POST', '/api/v1/write/line-protocol', lines(i, 1), {'x-arc-database': 'k'}); r = c.getresponse(); r.read()
            if r.status != 204: wrong.append(r.status); return
            acked.append(i); i += 1
        c.close()
    clients = [threading.Thread(target=write, args=(k * 10**6,)) for k in range(12)]
    [t.start() for t in clients]; time.sleep(3); stop.set(); [t.join() for t in clients]
    assert not wrong and acked, wrong
    s.p.send_signal(signal.SIGTERM)
    try: ended = s.p.wait(wait) == 0
    except subprocess.TimeoutExpired: ended = False; s.p.kill(); s.p.wait()
    s.log.close()
    s = Server(root, env)
    assert s.ask('POST', '/api/v1/write/line-protocol/flush')[0] == 200
    got = s.rows('lp')
    twice = sum(n > 1 for n in got.values())
    print('long queue: %d rows, %s, %d there, %d twice' % (len(acked), 'ended' if ended else 'killed after %.2f s' % wait, len(got), twice), flush=True)
    assert not twice and set(got) <= set(acked), root
    if ended: assert len(got) == len(acked), root
    assert s.end(signal.SIGTERM) == 0
    shutil.rmtree(root)


for i in range(4): long_queue(rnd.random() * (0.3 if i % 2 == 0 else 12))
print('ok', ROUNDS, 'rounds', totals)
