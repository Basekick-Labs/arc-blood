#!/usr/bin/env python3
"""Deletes a database after a recovery whose log had no space, and looks whether it comes back.

    python3 scripts/delete_full_disk.py target/arc SMALL

SMALL is a directory on a small file system of its own, such as a tmpfs of 96 MB; the test fills it.
Only the log is there. The rows of a flush are stored, and the log ends just before the checkpoint
that says so, as after a crash at that moment. The next start asks storage and finds the file, but
the log has no space for the checkpoint. A row of another database, which cannot be stored yet, keeps
the file of the log. Until the checkpoint is written, a delete must not succeed, because the rows
would come back at the next start.
"""
import http.client, json, os, shutil, signal, socket, struct, subprocess, sys, tempfile, time

BIN, SMALL, ROWS = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), 2000
root, small = tempfile.mkdtemp(prefix='arc-delete-full-'), tempfile.mkdtemp(prefix='arc-delete-full-', dir=SMALL)
wal, ballast, blocked = small + '/wal', small + '/ballast', root + '/data/arc/stay'
env = {k: v for k, v in os.environ.items() if not k.startswith('ARC_')}
env.update(ARC_TELEMETRY_ENABLED='false', ARC_AUTH_ENABLED='false', ARC_SERVER_HOST='127.0.0.1', ARC_WAL_ENABLED='true', ARC_WAL_ACK_MODE='queued',
           ARC_WAL_DIRECTORY=wal, ARC_WAL_RECOVERY_INTERVAL_SECONDS='1', ARC_DELETE_ENABLED='true', ARC_INGEST_MAX_BUFFER_AGE_MS='60000')


class Server:
    def __init__(self):
        with socket.socket() as s:
            s.bind(('127.0.0.1', 0)); self.port = s.getsockname()[1]
        self.log = open(root + '/server.log', 'ab')
        self.p = subprocess.Popen([BIN], cwd=root, env={**env, 'ARC_SERVER_PORT': str(self.port)}, stdout=self.log, stderr=self.log)
        end = time.time() + 30
        while True:
            try:
                if self.ask('GET', '/health')[0] == 200: return
            except OSError: pass
            assert self.p.poll() is None and time.time() < end, 'the server does not start'
            time.sleep(0.02)

    def ask(self, method, path, body=None, headers={}):
        c = http.client.HTTPConnection('127.0.0.1', self.port, timeout=60)
        try:
            c.request(method, path, body, headers); r = c.getresponse()
            return r.status, r.read()
        finally: c.close()

    def write(self, i, db):
        status, body = self.ask('POST', '/api/v1/write/line-protocol', b'm id=%di %d' % (i, (1_700_000_000_000 + i) * 1_000_000), {'x-arc-database': db})
        assert status == 204, body

    def flush(self): assert self.ask('POST', '/api/v1/write/line-protocol/flush')[0] == 200

    def rows(self, db):
        status, body = self.ask('POST', '/api/v1/query', json.dumps({'sql': 'SELECT id, count(*) FROM %s.m GROUP BY id' % db}), {'Content-Type': 'application/json'})
        return {i: n for i, n in json.loads(body)['data']} if status == 200 else {}

    def delete(self): return self.ask('DELETE', '/api/v1/databases/gone?confirm=true')

    def end(self, sig):
        self.p.send_signal(sig); code = self.p.wait(60); self.log.close()
        return code


def cut():
    """Ends the log before its first checkpoint of stored rows. The intent is a checkpoint too. The flush of the other database
    fails, and the server can begin a new file of the log for that between the intent and the checkpoint."""
    files, intent = [wal + '/' + n for n in sorted(os.listdir(wal)) if n.endswith('.wal')], False
    for n, path in enumerate(files):
        data = open(path, 'rb').read(); at = 7
        while at + 16 <= len(data):
            size = struct.unpack('>I', data[at:at + 4])[0]; payload = data[at + 16:at + 16 + size]
            if payload[:1] == b'\x02':
                if b'arc:intent:v1:' in payload: intent = intent or b'gone/' in payload
                elif intent:
                    os.truncate(path, at)
                    for later in files[n + 1:]: os.remove(later)
                    return '%d bytes of file %d and %d files after it' % (len(data) - at, n + 1, len(files) - n - 1)
            at += 16 + size
    raise AssertionError('the log has no intent with a checkpoint after it')


def fill():
    """Leaves two pages: the next start needs them for the new file of the log."""
    with open(ballast, 'wb', buffering=0) as f:
        for size in (1 << 20, 4096):
            try:
                while f.write(bytes(size)) == size: pass
            except OSError: pass
        os.truncate(ballast, f.tell() // 4096 * 4096 - 8192)


assert os.geteuid() != 0, 'root can write everywhere: run it as another user'
os.makedirs(blocked, 0o555)
s = Server()
try:
    s.write(ROWS, 'stay')
    for i in range(ROWS): s.write(i, 'gone')
    s.ask('POST', '/api/v1/write/line-protocol/flush'); s.end(signal.SIGKILL)
    print('cut off', cut()); fill()
    s = Server()
    full = s.delete()
    print('with a full log:', full[0], full[1][:200].decode())
    if full[0] != 200:
        os.remove(ballast); end = time.time() + 60
        while s.delete()[0] != 200:
            assert time.time() < end, 'space is back, and the delete is still refused'
            time.sleep(0.5)
    s.end(signal.SIGKILL)
    if os.path.exists(ballast): os.remove(ballast)
    os.chmod(blocked, 0o755)
    s = Server()
    s.flush(); time.sleep(2.5); s.flush()
    back, stay = s.rows('gone'), s.rows('stay')
    assert not back, '%d of %d rows of the deleted database came back' % (len(back), ROWS)
    assert stay == {ROWS: 1}, stay
    assert full[0] == 503, 'the test did not reach its case: the delete was not refused'
    assert s.end(signal.SIGTERM) == 0
    print('ok')
finally:
    os.chmod(blocked, 0o755)
    s.p.kill(); s.p.wait(); shutil.rmtree(small, ignore_errors=True)
    if sys.exc_info()[0] is None: shutil.rmtree(root, ignore_errors=True)
    else: print('left for a look:', root)
