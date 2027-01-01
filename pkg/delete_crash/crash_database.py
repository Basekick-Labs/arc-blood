#!/usr/bin/env python3
"""Kills the server at many moments of the deletion of a database, with the write-ahead log on and while it takes rows.

    blood build arc.main -o target/arc
    python3 pkg/delete_crash/crash_database.py target/arc [kills]

The rows of the database are partly in files and partly only in the log and in memory. After every kill the server starts
again and reads its log. Then no row comes back that was there before a finished deletion, every row that was accepted after
it is there, and another database has all of its rows. A deletion that was cut off leaves a database that is still listed, if
any row is left, and the same deletion then finishes it. After that and one more start no old row is there, and a column may
have another type.
"""
import collections, json, os, shutil, sys, tempfile, threading, time
sys.dont_write_bytecode = True
from crash_log import HOUR, KILLS, Server

OLD = 80

class Databases(Server):
    def put(self, db, rows, value=None):
        text = '\n'.join(f'cpu id={i}i,v={value or f"{i}i"} {HOUR + (i % 2) * 3_600_000_000_000 + i * 1000}' for i in rows)
        return self.ask('POST', '/api/v1/write/line-protocol', text.encode(), {'x-arc-database': db})[0]

    def ask(self, method, path, body=None, headers={}):
        import urllib.error, urllib.request
        try:
            with urllib.request.urlopen(urllib.request.Request(f'http://127.0.0.1:{self.port}{path}', body, headers, method=method), timeout=60) as a: return a.status, a.read()
        except urllib.error.HTTPError as e: return e.code, e.read()

    def rows(self, db):
        """How often each row is there. Without any file the table is unknown, and that is an error or no rows."""
        end = time.time() + 30
        while True:
            status, r = self.query(f'SELECT id FROM {db}.cpu')
            if status == 200 and r.get('success'): return collections.Counter(int(x[0]) for x in r['data'])
            if status != 503 and db not in self.listed(): return collections.Counter()
            assert time.time() < end, (status, r)
            time.sleep(.05)

    def listed(self):
        status, body = self.ask('GET', '/api/v1/databases'); assert status == 200, body
        return {d['name'] for d in json.loads(body)['databases']}

    def drop(self):
        """Until it is no longer told to try again."""
        end = time.time() + 60
        while True:
            status, body = self.ask('DELETE', '/api/v1/databases/db?confirm=true')
            if status not in (409, 503) or time.time() > end: return status, body
            time.sleep(.05)

def fill(s):
    for a in range(0, 60, 5):
        for db in ('db', 'other'): assert s.put(db, range(a, a + 5)) == 204
        assert s.flush() in (200, 204)
    for db in ('db', 'other'): assert s.put(db, range(60, OLD)) == 204

def one(base, n, wait, sync, marker):
    """`marker`: the time counts from the marker file, which the server writes right before it deletes the first file."""
    root = f'{base}/{n}'; os.makedirs(root)
    s = Databases(root, sync)
    try:
        fill(s)
        # For each accepted write: when it began, and when its answer came.
        other, writes, asked, stop, answers, begun = set(range(OLD)), {}, set(range(OLD)), threading.Event(), [], time.time()
        def writer():
            at = 1000
            while not stop.is_set():
                rows = range(at, at + 5); asked.update(rows)
                try:
                    began = time.time()
                    if s.put('db', rows) == 204: writes.update({i: (began, time.time()) for i in rows})
                    if s.put('other', rows) == 204: other.update(rows)
                except OSError: return
                at += 5; time.sleep(.004)
        def deleter():
            try: answers.append((*s.drop(), time.time()))
            except OSError: pass
        w, d = threading.Thread(target=writer), threading.Thread(target=deleter)
        w.start(); time.sleep(.01); begun = time.time(); d.start()
        if wait is None: d.join(); time.sleep(.05)
        else:
            while marker and d.is_alive() and not os.path.exists(root + '/data/db/.arc-database'): pass
            time.sleep(wait)
        s.kill(); stop.set(); w.join(); d.join()
        finished = bool(answers) and answers[0][0] == 200
        assert not answers or finished, answers
        gone = set(range(OLD)) | {i for i, (_, answered) in writes.items() if answered < begun}
        stays = {i for i, (began, _) in writes.items() if finished and began > answers[0][2]}

        s = Databases(root, sync)
        # The log is read in the background. When the other database has all of its rows, this one has had its turn too, or soon.
        end = time.time() + 30
        while not (other <= set(s.rows('other')) and stays <= set(s.rows('db'))) and time.time() < end: time.sleep(.1)
        time.sleep(.3)
        have = set(s.rows('db'))
        assert other <= set(s.rows('other')), ('rows of another database are lost', n, sorted(other - set(s.rows('other')))[:20])
        assert stays <= have, ('rows that came after the deletion are lost', n, sorted(stays - have)[:20])
        assert have <= asked, n
        assert not (finished and gone & have), ('deleted rows are back', n, sorted(gone & have)[:20])
        assert not have or 'db' in s.listed(), ('rows are left in a database that is not listed', n)
        status, body = s.drop()
        assert status in (200, 404), (n, status, body)
        assert not s.rows('db') and 'db' not in s.listed(), (n, 'after the second deletion')
        s.kill()
        # And once more: the log that is left must not bring them back either. Nothing knows the type of `v` any more.
        s = Databases(root, sync); time.sleep(.5)
        assert not s.rows('db') and 'db' not in s.listed(), (n, 'after another start', sorted(s.rows('db'))[:20])
        assert s.put('db', [5000], '"text"') == 204 and s.flush() in (200, 204), n
        status, r = s.query('SELECT id, v FROM db.cpu')
        assert status == 200 and [list(x) for x in r['data']] == [[5000, 'text']], (n, 'a new database of this name', status, r)
        assert other <= set(s.rows('other')), (n, 'the other database in the end')
        return 'finished' if finished else 'untouched' if set(range(OLD)) <= have else 'in the middle', len(stays), answers[0][2] - begun if finished else 0
    finally:
        if s.p.poll() is None: s.kill()
        shutil.rmtree(root, ignore_errors=True) if sys.exc_info()[0] is None else print('kept', root)

def main():
    base = tempfile.mkdtemp(prefix='delete-crash-database-'); seen = collections.Counter(); later = 0
    root = base + '/time'; os.makedirs(root); s = Databases(root, 'fsync'); fill(s)
    start = time.time(); assert s.drop()[0] == 200; took = time.time() - start; s.kill()
    for n in range(KILLS):
        # Every eighth one comes after the end, and says how long a deletion takes beside the writes.
        end, marker = n % 8 == 0, n % 2 == 1
        state, stays, lasted = one(base, n, None if end else took * (.3 if marker else 1.2) * n / KILLS, ('fsync', 'async')[n // 2 % 2], marker)
        if end: took = lasted
        seen[state] += 1; later += stays > 0
    assert seen['finished'] and seen['untouched'] and seen['in the middle'] and later, ('the kills missed the deletion', dict(seen), later)
    print(f'{KILLS} kills, one deletion takes {took * 1000:.0f} ms: {dict(seen)}; {later} times there were rows after it')
    shutil.rmtree(base)

if __name__ == '__main__': main()
