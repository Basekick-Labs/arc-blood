#!/usr/bin/env python3
"""Kills the server at many moments of a row delete, with the write-ahead log on and while it takes rows.

    blood build arc.main -o target/arc
    python3 pkg/delete_crash/crash_log.py target/arc [kills]

The rows to delete are partly in files and partly only in the log and in memory. After every kill the
server starts again and reads its log. Then no row that was accepted and does not match is missing, the
rows that match are all there or, for each file, all gone, and none that a finished delete removed
comes back. No row is there twice, except one of a write or a flush that the kill interrupted. The
same delete then removes the rest.
"""
import collections, json, os, shutil, signal, socket, subprocess, sys, tempfile, threading, time, urllib.error, urllib.request

BIN = os.path.abspath(sys.argv[1]); KILLS = int(sys.argv[2]) if len(sys.argv) > 2 else 40
HOUR = 1_772_340_000_000_000_000

def free_port():
    with socket.socket() as s: s.bind(('127.0.0.1', 0)); return s.getsockname()[1]

class Server:
    def __init__(self, root, sync):
        self.port = free_port(); self.root = root
        env = dict(os.environ, ARC_TELEMETRY_ENABLED='false', ARC_AUTH_ENABLED='false', ARC_BACKUP_ENABLED='false', ARC_DELETE_ENABLED='true', ARC_WAL_ENABLED='true', ARC_WAL_SYNC_MODE=sync,
                   ARC_WAL_DIRECTORY=root + '/wal', ARC_SERVER_HOST='127.0.0.1', ARC_SERVER_PORT=str(self.port), ARC_STORAGE_LOCAL_PATH=root + '/data', ARC_AUTH_DB_PATH=root + '/arc.db',
                   ARC_COMPACTION_TEMP_DIRECTORY=root + '/tmp', ARC_COMPACTION_ENABLED='false')
        self.log = open(root + '/log', 'a')
        self.p = subprocess.Popen([BIN], env=env, cwd=root, stdout=self.log, stderr=subprocess.STDOUT)
        end = time.time() + 30
        while True:
            try:
                if self.query('SELECT 1 AS one')[0] == 200: break
            except OSError: pass
            assert self.p.poll() is None and time.time() < end, open(root + '/log').read()[-3000:]
            time.sleep(.02)

    def call(self, path, body, kind='application/json'):
        r = urllib.request.Request(f'http://127.0.0.1:{self.port}{path}', body, {'Content-Type': kind, **({'x-arc-database': 'db'} if 'write' in path else {})})
        try:
            with urllib.request.urlopen(r, timeout=60) as a: return a.status, a.read()
        except urllib.error.HTTPError as e: return e.code, e.read()

    def query(self, sql):
        status, body = self.call('/api/v1/query', json.dumps({'sql': sql}).encode())
        return status, json.loads(body)

    def ids(self):
        """How often each row is there."""
        end = time.time() + 30
        while True:
            status, r = self.query('SELECT id FROM db.cpu')
            if status == 200: return collections.Counter(int(x[0]) for x in r['data'])
            assert time.time() < end, r
            time.sleep(.05)

    def write(self, rows):
        text = '\n'.join(f'cpu id={i}i,gone={"true" if i % 3 == 0 else "false"} {HOUR + (i % 2) * 3_600_000_000_000 + i * 1000}' for i in rows)
        return self.call('/api/v1/write/line-protocol', text.encode(), 'text/plain')[0]

    def flush(self): return self.call('/api/v1/write/line-protocol/flush', b'')[0]

    def delete(self):
        """Until it is no longer told to try again."""
        end = time.time() + 60
        while True:
            status, body = self.call('/api/v1/delete', json.dumps({'database': 'db', 'measurement': 'cpu', 'where': 'gone', 'confirm': True}).encode())
            if status != 503 or time.time() > end: return status, body
            time.sleep(.05)

    def kill(self): self.p.kill(); self.p.wait(); self.log.close()

def one(base, n, wait, sync):
    root = f'{base}/{n}'; os.makedirs(root)
    s = Server(root, sync)
    try:
        for a in range(0, 60, 20):
            assert s.write(range(a, a + 20)) == 204
            assert s.flush() in (200, 204)
        assert s.write(range(60, 80)) == 204
        accepted, asked, stop, answers = set(range(80)), set(range(80)), threading.Event(), []
        def writer():
            at = 1000
            while not stop.is_set():
                rows = range(at, at + 5); asked.update(rows)
                try:
                    if s.write(rows) == 204: accepted.update(rows)
                except OSError: return
                at += 5; time.sleep(.004)
        def deleter():
            try: answers.append(s.delete())
            except OSError: pass
        w, d = threading.Thread(target=writer), threading.Thread(target=deleter)
        w.start(); d.start()
        if wait is None: d.join(); time.sleep(.02)
        else: time.sleep(wait)
        s.kill(); stop.set(); w.join(); d.join()
        finished = bool(answers) and answers[0][0] == 200
        assert not answers or finished, answers
        s = Server(root, sync)
        # The log is read in the background.
        end = time.time() + 30
        have = s.ids()
        while not accepted_kept(have, accepted) and time.time() < end: time.sleep(.1); have = s.ids()
        assert accepted_kept(have, accepted), ('rows are lost', n, sorted(i for i in accepted if i % 3 and i not in have))
        assert set(have) <= asked, n
        old = {i for i in range(80) if i % 3 == 0}
        back = old & set(have)
        assert not (finished and back), ('deleted rows are back', n, sorted(back))
        twice = sorted(i for i, c in have.items() if c > 1)
        assert all(i >= 60 for i in twice), ('rows of finished flushes count twice', n, twice)
        status, body = s.delete()
        assert status == 200, (n, status, body)
        time.sleep(.3)
        rest = s.ids()
        assert not [i for i in rest if i % 3 == 0] and accepted_kept(rest, accepted), (n, 'the second delete')
        s.kill()
        # And once more: the log that is left must not bring them back either.
        s = Server(root, sync); time.sleep(.5); last = s.ids()
        assert not [i for i in last if i % 3 == 0] and accepted_kept(last, accepted), (n, 'after the second delete')
        return ('finished' if finished else 'untouched' if back == old else 'in the middle'), len(twice)
    finally:
        if s.p.poll() is None: s.kill()
        shutil.rmtree(root, ignore_errors=True) if sys.exc_info()[0] is None else print('kept', root)

def accepted_kept(have, accepted): return all(i in have for i in accepted if i % 3)

def main():
    base = tempfile.mkdtemp(prefix='delete-crash-log-'); seen = collections.Counter(); doubled = 0
    root = base + '/time'; os.makedirs(root); s = Server(root, 'fsync')
    for a in range(0, 60, 20): s.write(range(a, a + 20)); s.flush()
    s.write(range(60, 80)); start = time.time(); assert s.delete()[0] == 200; took = time.time() - start; s.kill()
    for n in range(KILLS):
        end = n % 8 == 7
        state, twice = one(base, n, None if end else took * 1.6 * (n + 1) / KILLS, ('fsync', 'async')[n % 2])
        seen[state] += 1; doubled += bool(twice)
    assert seen['finished'] and seen['untouched'] and seen['in the middle'], ('the kills missed the delete', dict(seen))
    print(f'{KILLS} kills, one delete takes {took * 1000:.0f} ms: {dict(seen)}; {doubled} times a row of an interrupted flush was there twice')
    shutil.rmtree(base)

if __name__ == '__main__': main()
