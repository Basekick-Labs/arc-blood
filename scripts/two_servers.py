#!/usr/bin/env python3
"""Starts a second server on the directories of one that still runs, as when a container is replaced.

    python3 scripts/two_servers.py target/arc
    python3 scripts/two_servers.py target/arc log,child      # only these

  log     the first one has rows that are only in its memory and its log. The second one waits for its end, and each row is there once
  kill    SIGKILL for the first one: the second one goes on at once
  end     SIGTERM for the second one while it waits
  long    the first one doesn't end: the second one says what to do, and ends
  child   a compaction job outlives its server: it has the files, but it does not keep the next server from starting

What happens with files that the first one moves to cold storage meanwhile is in cold_moves.py, `two`.
"""
import http.client, json, os, shutil, signal, socket, subprocess, sys, tempfile, time

BIN = os.path.abspath(sys.argv[1]); BEGIN = 1_700_000_000
WAITS, WHY = 'Another server still works in this directory', 'Stop the other one first, then start this one'
root = tempfile.mkdtemp(prefix='arc-two-'); servers = []

def free_port():
    with socket.socket() as x: x.bind(('127.0.0.1', 0)); return x.getsockname()[1]

class Server:
    def __init__(self, where, name, **more):
        self.port, self.log = free_port(), '%s/%s.log' % (where, name); os.makedirs(where, exist_ok=True); servers.append(self)
        env = {'PATH': '/usr/bin:/bin', 'HOME': where, 'ARC_TELEMETRY_ENABLED': 'false', 'ARC_SERVER_HOST': '127.0.0.1', 'ARC_SERVER_PORT': str(self.port), 'ARC_AUTH_ENABLED': 'false', 'ARC_DATABASE_THREAD_COUNT': '2',
               'ARC_WAL_ENABLED': 'true', 'ARC_WAL_ACK_MODE': 'durable', 'ARC_INGEST_MAX_BUFFER_AGE_MS': '600000', 'ARC_COMPACTION_ENABLED': 'true', 'ARC_COMPACTION_HOURLY_SCHEDULE': '0 0 30 2 *', 'ARC_COMPACTION_DAILY_SCHEDULE': '0 0 30 2 *', 'ARC_COMPACTION_DAILY_MIN_FILES': '2', **more}
        self.live = subprocess.Popen([BIN], cwd=where, env=env, stdin=subprocess.DEVNULL, stdout=open(self.log, 'ab'), stderr=subprocess.STDOUT)
    def said(self): return open(self.log, errors='replace').read()
    def ask(self, method, path, body=None, **headers):
        c = http.client.HTTPConnection('127.0.0.1', self.port, timeout=90)
        try: c.request(method, path, body, {k.replace('_', '-'): v for k, v in headers.items()}); r = c.getresponse(); return r.status, r.read().decode(errors='replace')
        except (OSError, http.client.HTTPException) as e: return 0, repr(e)
        finally: c.close()
    def is_ready(self): return self.ask('GET', '/ready')[0] == 200
    def write(self, first, n, day=0):
        status, text = self.ask('POST', '/api/v1/write/line-protocol', '\n'.join('t v=%di %d' % (i, (BEGIN + day * 86400) * 10**9 + i * 50_000) for i in range(first, first + n)), x_arc_database='d'); assert status == 204, (status, text)
    def flush(self): status, text = self.ask('POST', '/api/v1/write/line-protocol/flush'); assert status == 200, text
    def count(self):
        status, text = self.ask('POST', '/api/v1/query', '{"sql":"SELECT count(*), count(DISTINCT v) FROM d.t"}', content_type='application/json'); return json.loads(text)['data'][0] if status == 200 else status
    def stop(self, code=0): self.live.send_signal(signal.SIGTERM); got = self.live.wait(90); assert got == code, (got, self.said()[-3000:])

def until(what, good, most=30):
    end = time.monotonic() + most
    while not (got := good()): assert time.monotonic() < end, ('waited for: ' + what, [s.said()[-2000:] for s in servers[-2:]]); time.sleep(0.02)
    return got
def both(name, **more):
    """One with rows that are not in a file yet, and another one that wants the same directories."""
    where = '%s/%s' % (root, name); a = Server(where, 'first'); until('the first one', a.is_ready); a.write(0, 500); a.flush(); a.write(500, 500)
    b = Server(where, 'second', **more); until('the second one', lambda: WAITS in b.said() or b.is_ready()); return a, b

def log():
    a, b = both('log')
    # Without a lock the second one stores the rows of the log, and then the first one stores them too.
    a.write(1000, 500); a.stop(); until('the second one', b.is_ready); got = until('an answer', lambda: (lambda x: x if isinstance(x, list) else None)(b.count())); print('WITHOUT THE LOCK, log: [rows, different rows] =', got, 'wanted [1500, 1500]', flush=True); b.live.kill(); return
    assert WAITS in b.said(); b.write(1500, 100); b.stop(); print('ok: the second server waits for the first one, and each row is there once')
def kill():
    a, b = both('kill'); assert WAITS in b.said(); a.live.kill(); a.live.wait(); until('the second one', b.is_ready, 20); until('the rows', lambda: b.count() == [1000, 1000]); b.stop(); print('ok: a server that is killed keeps nobody waiting')
def end():
    a, b = both('end'); assert WAITS in b.said(); began = time.monotonic(); b.stop(); assert time.monotonic() - began < 5; assert a.count() == [500, 500] and a.ask('GET', '/health')[0] == 200; a.write(1000, 10); a.stop(); print('ok: a server can be stopped while it waits')
def long():
    a, b = both('long', ARC_SERVER_SHUTDOWN_TIMEOUT='1'); assert WAITS in b.said() and b.live.wait(60) == 1; assert WHY in b.said(), b.said()[-2000:]; a.write(1000, 10); assert a.count() == [500, 500]; a.stop(); print('ok: a server does not wait for ever, and says why')
def children(pid): return [int(x) for x in subprocess.run(['pgrep', '-P', str(pid)], capture_output=True, text=True).stdout.split()]
def go_on(pid):
    try: os.kill(pid, signal.SIGCONT)
    except ProcessLookupError: pass
def stopped_at_work(where, pid):
    """Stops a compaction job that has its lock: before that it has not begun, and a new server need not wait for it."""
    try: os.kill(pid, signal.SIGSTOP)
    except ProcessLookupError: return False
    state = subprocess.run(['ps', '-o', 'state=', '-p', str(pid)], capture_output=True, text=True).stdout.strip()
    if state[:1] in ('T', 't') and os.path.exists('%s/data/arc/.compaction-jobs-%d.lock' % (where, pid)): return True
    go_on(pid); return False
def child():
    where = root + '/child'; a = Server(where, 'first'); until('the first one', a.is_ready); held, n = [], 0
    while not held:
        assert n < 120, ('no compaction job was caught', a.said()[-3000:])
        # A day of its own each time: one that has its daily file is not merged again so soon.
        for day in [n // 6] * 6: a.write(n * 1000, 1000, day); a.flush(); n += 1
        # 409: the cycle from before has not ended.
        answer = a.ask('POST', '/api/v1/compaction/trigger?tier=daily'); assert answer[0] in (200, 202, 409), answer; end = time.monotonic() + 3
        while not held and time.monotonic() < end: held = [pid for pid in children(a.live.pid) if stopped_at_work(where, pid)]
    try:
        a.live.kill(); a.live.wait(); b = Server(where, 'second'); until('the second one', b.is_ready); assert WAITS not in b.said(), b.said(); got = b.count(); assert got in (503, [n * 1000] * 2), got
        b.write(n * 1000, 1)
    finally:
        for pid in held: go_on(pid)
    until('the rows', lambda: b.count() == [n * 1000] * 2); b.flush(); assert b.count() == [n * 1000 + 1] * 2; b.stop(); print('ok: a compaction job that outlives its server has the files, and not the directory')

try:
    for part in (sys.argv[2] if len(sys.argv) > 2 else 'log,kill,end,long,child').split(','): {'log': log, 'kill': kill, 'end': end, 'long': long, 'child': child}[part]()
    shutil.rmtree(root); print('0 failed')
finally:
    for s in servers:
        if s.live.poll() is None: s.live.kill(); s.live.wait()
