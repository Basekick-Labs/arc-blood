#!/usr/bin/env python3
"""Kills compaction jobs, or the server that started them, and counts every row afterwards.

    ./scripts/fetch-duckdb-cli.sh
    blood build compaction_crash.main -o target/compaction_crash
    python3 pkg/compaction_crash/crash.py target/compaction_crash steps          # at the 1st, 2nd, ... disk call
    python3 pkg/compaction_crash/crash.py target/compaction_crash frozen         # hangs there, and its server dies
    python3 pkg/compaction_crash/crash.py target/compaction_crash late           # hangs there until the time limit
    python3 pkg/compaction_crash/crash.py target/compaction_crash reads          # what a query sees meanwhile
    python3 pkg/compaction_crash/crash.py target/compaction_crash replace        # a DELETE that replaces a file
    python3 pkg/compaction_crash/crash.py target/compaction_crash engine         # whole cycles over both tiers
    python3 pkg/compaction_crash/crash.py target/compaction_crash remote 5       # the same on an object store, at every 5th call
    python3 pkg/compaction_crash/crash.py target/compaction_crash far            # `replace` on an object store
    python3 pkg/compaction_crash/crash.py target/compaction_crash ends           # signals, limits, a dead server
    python3 pkg/compaction_crash/crash.py target/compaction_crash child 100 1    # at random moments, seed 1
    python3 pkg/compaction_crash/crash.py target/compaction_crash server 100 1   # the server, with a new one at once

TEMP_ROOT puts the temporary directory elsewhere, such as on another file system. CI runs the
first six, `far`, `ends` and `remote 5`.
A kill does not lose what the system holds in memory: recovery_tests.blood simulates a power loss.
"""
import collections, fcntl, glob, json, os, random, select, shutil, signal, subprocess, sys, tempfile, time

BIN = os.path.abspath(sys.argv[1]); MODE = sys.argv[2]
ROUNDS = int(sys.argv[3]) if len(sys.argv) > 3 else 0
SEED = int(sys.argv[4]) if len(sys.argv) > 4 else 1
CLI = os.path.join(os.path.dirname(__file__), '..', '..', 'target', 'duckdb-cli')
PART = 'db/cpu/2026/03/01'
rnd = random.Random(SEED)
LOCKS = ('.compaction-jobs.lock', '.compaction-jobs-held.lock', '.arc-server.lock')
LOCKED = 1  # the first disk call opens the lock file
live = []; children = []

def sql(text):
    return json.loads(subprocess.run([CLI, '-json', '-c', text], check=True, capture_output=True, text=True, timeout=60).stdout or '[]')

def make(path, files, rows):
    """`files` files over 6 hours. Every row has its own id."""
    for i in range(files):
        hour = 5 + i % 6
        d = '%s/%s/%02d' % (path, PART, hour); os.makedirs(d, exist_ok=True)
        subprocess.run([CLI, '-c', "COPY (SELECT to_timestamp(%d + (hash(r) %% 3600000)::DOUBLE / 1000) AS time, "
            "'host-' || (r %% 50) AS host, random() AS v, (%d + r)::BIGINT AS id FROM range(%d) t(r)) TO '%s/cpu_%d.parquet' (FORMAT PARQUET)"
            % (1772323200 + hour * 3600, i * rows, rows, d, i)], check=True, capture_output=True, timeout=60)

class Case:
    def __init__(self, seed_dir, total):
        self.dir = tempfile.mkdtemp(prefix='compaction-crash-'); self.root = self.dir + '/data'; self.total = total
        shutil.copytree(seed_dir, self.root)
        self.inputs = len(self.parquet())
        self.temps = []
    def temp(self):
        base = os.environ.get('TEMP_ROOT')
        t = tempfile.mkdtemp(prefix='compaction-jobs-', dir=base or self.dir); self.temps.append(t); return t
    def start(self, temp, **env):
        p = subprocess.Popen([BIN, 'server', self.root, temp], env={**os.environ, **{k: str(v) for k, v in env.items()}},
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        live.append(p); return p
    def run(self, temp, **env):
        p = self.start(temp, **env); out, err = p.communicate(timeout=120)
        assert p.returncode == 0, (p.returncode, out, err)
        return out
    def parquet(self): return glob.glob(self.root + '/db/**/*.parquet', recursive=True)
    def manifests(self): return [f for f in glob.glob(self.root + '/_compaction_state/**/*', recursive=True) if os.path.isfile(f)]
    def window(self):
        """What is on disk at the moment of a kill."""
        now = self.parquet(); made = [f for f in now if '_daily' in os.path.basename(f)]
        left = len(now) - len(made)
        return 'manifest=%s output=%s inputs=%s' % ('yes' if self.manifests() else 'no', 'yes' if made else 'no',
            'all' if left == self.inputs else 'some' if left else 'none')
    def check(self, settled):
        n = sql("SELECT count(*) n, count(DISTINCT id) d, min(id) a, max(id) b FROM read_parquet('%s/db/**/*.parquet')" % self.root)[0]
        assert (n['n'], n['d'], n['a'], n['b']) == (self.total, self.total, 0, self.total - 1), n
        if settled:
            assert not self.manifests() and len(self.parquet()) == 1, (self.manifests(), self.parquet())
            # `Storage` leaves these when it is killed: a small probe directory, and the start of a manifest.
            odd = [f for f in [os.path.join(d, n) for d, _, names in os.walk(self.root) for n in names]
                   if not f.endswith('.parquet') and os.path.basename(f) not in LOCKS and '/.arc-namefold-' not in f
                   and not ('/_compaction_state/' in f and os.path.basename(f).startswith('.arc-') and f.endswith('.tmp'))]
            assert not odd, odd
    def check_rows(self):
        """On disk each row is there once or, while a job is open, in its output and an input."""
        n = sql("SELECT count(*) n, count(DISTINCT id) d FROM read_parquet('%s/db/**/*.parquet')" % self.root)[0]
        assert n['d'] == self.total and (self.manifests() or n['n'] == self.total), (n, self.manifests())
    def drop(self):
        for d in self.temps: shutil.rmtree(d, ignore_errors=True)
        shutil.rmtree(self.dir)

def verdicts(out):
    """A job that left a manifest is `open`, is not split, and nothing follows it."""
    ends = [l for l in out.splitlines() if l.startswith('end ')]
    for i, l in enumerate(ends):
        if 'open: true' in l: assert 'split=true' not in l and i == len(ends) - 1, out
    return ends

def pid_of(path, seconds=20):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        try: children.append(int(open(path).read())); return children[-1]
        except FileNotFoundError: time.sleep(0.001)
    raise SystemError('no child after %d s' % seconds)

def kill(pid):
    try: os.kill(pid, signal.SIGKILL)
    except ProcessLookupError: pass

seen = collections.Counter()

def steps(seed_dir, total):
    at = 0
    while True:
        at += 1
        c = Case(seed_dir, total); t = c.temp()
        out = c.run(t, CRASH_AT=at)
        ends = verdicts(out)
        if 'killed' not in out:
            c.check(True); c.drop(); break
        w = c.window(); seen[w] += 1
        if 'manifest=yes' in w: assert 'open: true' in ends[-1], (at, w, out)
        assert os.listdir(t) == [], ('left in the temporary directory', os.listdir(t))
        c.run(t); c.check(True); c.drop()
    # The server deletes the inputs, so the last windows are at its own disk calls.
    own = 0
    while True:
        own += 1
        c = Case(seed_dir, total); p = c.start(c.temp(), SERVER_CRASH_AT=own); out, err = p.communicate(timeout=120)
        if p.returncode == 0: c.check(True); c.drop(); break
        assert p.returncode == -signal.SIGKILL, (own, p.returncode, out, err)
        w = c.window(); seen[w] += 1; out = c.run(c.temp(), READ=1); c.check(True); c.drop()
        assert all(r == [str(total)] * 2 + ['sure=true'] for r in rows_read(out)) and rows_read(out), (own, w, out)
    for w in ('manifest=no output=no inputs=all', 'manifest=yes output=no inputs=all', 'manifest=yes output=yes inputs=all',
              'manifest=yes output=yes inputs=some', 'manifest=yes output=yes inputs=none', 'manifest=no output=yes inputs=none'):
        assert seen[w], ('no kill in the window', w, dict(seen))
    print('every disk call up to %d, and up to %d of the server' % (at - 1, own - 1))

def frozen(seed_dir, total):
    """The server dies while its child hangs in a disk call. A new server has to wait for the child."""
    at = named = 0
    while True:
        at += 1
        c = Case(seed_dir, total); pid = c.dir + '/pid'; hangs = c.dir + '/hangs'
        p = c.start(c.temp(), CRASH_PID=pid, CRASH_AT=at, CRASH_WAIT=hangs); child = pid_of(pid)
        while p.poll() is None and not os.path.exists(hangs): time.sleep(0.005)
        if p.poll() is not None: c.check(True); c.drop(); break
        p.kill(); p.communicate(); w = c.window()
        # Before the child has its lock it has not begun, and it gives up when it goes on.
        locked = at > LOCKED
        named += os.path.exists('%s/.compaction-jobs-%d.lock' % (c.root, child))
        new = c.start(c.temp()); time.sleep(0.25)
        if locked:
            assert new.poll() is None and not select.select([new.stdout], [], [], 0)[0], ('did not wait', at, w)
            seen[w] += 1
        os.remove(hangs)
        out, err = new.communicate(timeout=60); assert new.returncode == 0, (at, w, out, err)
        while alive(child): time.sleep(0.005)
        c.run(c.temp()); c.check(True); c.drop()
    assert len(seen) >= 3, dict(seen)
    assert named >= at - 4, ('children without a file for their process id', at, named)
    print('every disk call up to %d' % (at - 1))

def rows_read(out):
    return [l.split()[1:4] for l in out.splitlines() if l.startswith('read ')]

def reads(seed_dir, total):
    """A query sees every row once while the child hangs in a disk call, and after it was killed there."""
    at = 0
    while True:
        at += 1
        c = Case(seed_dir, total)
        out = c.run(c.temp(), CRASH_AT=at, CRASH_WAIT=c.dir + '/hangs', READ=1); c.check(True); c.drop()
        if len(rows_read(out)) == 1: break
        c = Case(seed_dir, total); c.run(c.temp(), CRASH_AT=at); w = c.window(); seen[w] += 1
        after = c.run(c.temp(), READ=1); c.check(True); c.drop()
        for o in (out, after): assert all(r == [str(total)] * 2 + ['sure=true'] for r in rows_read(o)), (at, w, o)
    assert len(seen) >= 3, dict(seen)
    print('every disk call up to %d' % (at - 1))

def late(seed_dir, total):
    """The time limit passes while the child hangs in a disk call, so the server kills it there."""
    at = 1; limit = 400
    while True:
        c = Case(seed_dir, total); hangs = c.dir + '/hangs'
        out = c.run(c.temp(), CRASH_AT=at, CRASH_WAIT=hangs, LIMIT_MS=limit)
        if not os.path.exists(hangs):
            if 'outcome=JobOutcome.Merged' in out and 'killed' not in out: c.check(True); c.drop(); break
            # On a slow machine the time was over before the child came to this call.
            assert limit < 30000, out
            c.run(c.temp()); c.check(True); c.drop(); limit *= 2; continue
        w = c.window(); seen[w] += 1; end = verdicts(out)
        want = 'open: true' if 'manifest=yes' in w else 'outcome=JobOutcome.Stopped'
        assert len(end) == 1 and want in end[0] and 'split=false' in end[0], (at, w, out)
        c.run(c.temp()); c.check(True); c.drop(); at += 1
    assert len(seen) >= 3, dict(seen)
    print('every disk call up to %d' % (at - 1))

def by_hand(c, temp, **more):
    """A job that somebody starts from a file: the end of the file is not the end of the server."""
    job = dict(database='db', measurement='cpu', partition_path=PART, tier='daily', temp_directory=temp, storage_type='local',
               files=sorted(os.path.relpath(f, c.root) for f in c.parquet() if '_daily' not in f), storage_config=json.dumps(dict(base_path=c.root)),
               partition_time='2026-03-01T00:00:00Z', sort_keys=['time'], **more)
    return subprocess.run([BIN, 'compact', '--job-stdin'], input=json.dumps(job), capture_output=True, text=True, timeout=120)

def replace(seed_dir, total, **env):
    """A server that dies at each disk call while it replaces a file. Afterwards there is the old file or
    the new one, never both and never none, and never the old one once the DELETE was answered."""
    first, other = (lambda f: (f[0], f[-1]))(sorted(glob.glob(seed_dir + '/db/**/*.parquet', recursive=True)))
    # One keeps the first 50 rows, the second has none left, and of the third not even the new file stays. There it needs
    # another file, or there would be no table.
    for keep, empty in ((50, 0), (0, 0), (0, 1)):
        names = [os.path.basename(f) for f in ([first, other] if empty else [first])]
        old, more = [sql("SELECT count(*) n FROM read_parquet('%s')" % f)[0]['n'] for f in (first, other)]; more *= empty
        before = str(old + more); after = str(keep + more)
        made = seed_dir + '/../made-%d.parquet' % keep
        subprocess.run([CLI, '-c', "COPY (SELECT * FROM read_parquet('%s') ORDER BY id LIMIT %d) TO '%s' (FORMAT PARQUET)" % (first, keep, made)], check=True, timeout=60)
        at = 0; again = 0; ends = collections.Counter()
        while True:
            at += 1
            c = Case(seed_dir, total); t = c.temp()
            for f in c.parquet():
                if os.path.basename(f) not in names: os.remove(f)
            shutil.copy(made, t + '/made.parquet')
            p = c.start(t, REPLACE=t + '/made.parquet', EMPTY=empty, SERVER_CRASH_AT=at, **env); out, err = p.communicate(timeout=120)
            answered = 'JobOutcome.Merged' in out
            assert all(r[0] == after for r in rows_read(out)), out
            if p.returncode == 0:
                assert answered and 'settled true' in out and not c.manifests() and len(c.parquet()) == 1, (out, c.parquet())
                c.drop(); break
            assert p.returncode == -signal.SIGKILL, (at, p.returncode, out, err)
            left = len(c.manifests()) == 1 and len(c.parquet()) == 2 + empty
            if answered and left and not again:
                # The next server dies as well, at each of its own disk calls. The rows stay the new ones.
                while True:
                    again += 1; d = Case(c.root, total)
                    q = d.start(d.temp(), STAY=1, SERVER_CRASH_AT=again, **env); text, err = q.communicate(timeout=120)
                    assert all(r[0] == after for r in rows_read(text)), (again, text)
                    if q.returncode == 0: d.drop(); break
                    assert q.returncode == -signal.SIGKILL, (again, q.returncode, text, err)
                    third = d.run(d.temp(), STAY=1, **env)
                    assert [r[0] for r in rows_read(third)] == [after] * 2 and not d.manifests() and len(d.parquet()) == 1, (again, third)
                    d.drop()
            now = c.run(c.temp(), STAY=1, **env); r = rows_read(now)
            assert len(r) == 2 and r[0][:3] == r[1][:3] and r[0][0] in (before, after) and r[0][0] == r[0][1] and r[0][2] == 'sure=true', (at, now)
            assert not (answered and r[0][0] == before), (at, out, now)
            files = c.parquet(); n = sql("SELECT count(*) n FROM read_parquet(%s)" % files)[0]['n']
            assert len(files) == (1 + empty if r[0][0] == before else 1) and str(n) == r[0][0] and not c.manifests(), (at, files, n, c.manifests())
            ends['old' if r[0][0] == before else 'new after the answer' if answered else 'new before the answer'] += 1
            c.drop()
        assert again > 1 and ends['old'] and ends['new after the answer'] and ends['new before the answer'], ends
        print('replaced by %s: every disk call up to %d, then up to %d of the next server: %s' % ('nothing' if empty else '%d rows' % keep, at - 1, again - 1, dict(ends)))

        if env: replace_unanswered(seed_dir, total, names, made, empty, before, after)

def replace_unanswered(seed_dir, total, names, made, empty, before, after):
    """The same on an object store where one change in turn gets no answer, or that is away for a while. What `replace_file`
    says is true: after `Merged` it is always the new file, and after a failure that is not `open` always the old one."""
    # At most 5 changes. The last kind is an upload that gets no answer and arrives later, with an outage at each of the calls after it.
    kinds = [('LOSE', dict(HOW=h), 7) for h in (0, 1, 2)] + [('LOSE', dict(HOW=2, AGAIN=1), 3), ('DOWN', {}, 60), ('DOWN', dict(LOSE=2, HOW=2), 40)]
    for who, more, last in kinds:
        ends = collections.Counter(); late = 0
        for at in range(1, last + 1):
            c = Case(seed_dir, total); t = c.temp()
            for f in c.parquet():
                if os.path.basename(f) not in names: os.remove(f)
            shutil.copy(made, t + '/made.parquet')
            p = c.start(t, REPLACE=t + '/made.parquet', EMPTY=empty, REMOTE=1, **{**more, who: at}); out, err = p.communicate(timeout=120)
            # An outage before the start of the job.
            assert p.returncode == 0 or p.returncode == 1 and 'replaced' not in out, (who, more, at, p.returncode, out, err)
            said = 'new' if 'JobOutcome.Merged' in out else 'open' if 'open: true' in out else 'old' if 'replaced' in out else 'none'
            may = dict(new=[after], old=[before], none=[before], open=[before, after])[said]
            if 'again' in out:
                assert 'again JobOutcome.Merged' in out and said == 'new', out
                may = [before, after]; said = 'again'; late += 'late 1' in out
            for _ in range(3):
                out += c.run(c.temp(), STAY=1, REMOTE=1)
                if not c.manifests(): break
            counts = [r[:2] for r in rows_read(out)]
            assert counts and all(n == d and n in may for n, d in counts), (who, more, at, said, out)
            # Once it is the new file it stays that.
            assert [n for n, _ in counts] == sorted((n for n, _ in counts), key=lambda n: n == after), (who, more, at, out)
            left = c.parquet(); n = sql("SELECT count(*) n FROM read_parquet(%s)" % left)[0]['n']
            assert not c.manifests() and str(n) == counts[-1][0] and len(left) == (1 + empty if str(n) == before else 1), (who, more, at, said, left, c.manifests(), out)
            assert said != 'again' or str(n) == after, (at, out)
            ends[said + (': new' if str(n) == after else ': old')] += 1
            c.drop()
        # A change that was made is found although its answer is lost. One that was not made fails the job.
        want = {'LOSE': [{'new: new'}, {'new: new', 'old: old'}, {'new: new', 'old: old'}][more.get('HOW', 0)], 'DOWN': {'open: old', 'open: new'}}[who]
        if 'AGAIN' in more: want = {'again: new'}; assert late, 'nothing arrived late'
        assert want <= set(ends) and (who == 'DOWN' or 'AGAIN' in more or want == set(ends)), (who, more, ends)
        print('  %s%s: what it said, and what it is in the end: %s' % (who, more or '', dict(ends)))

def remote(seed_dir, total):
    """Whole cycles on what plays an object store: killed as in `engine`, and with each change in turn that gets no answer, and with outages."""
    engine(seed_dir, total, ROUNDS or 1, REMOTE=1)

def engine(_seed_dir, _total, step=1, **env):
    """A whole cycle, two partitions at a time. The server dies at each of its own disk calls, and in other rounds every
    child at each of its. The next cycle leaves one file per day, with every row once. What a query sees is right at any time."""
    seed = tempfile.mkdtemp(prefix='compaction-crash-'); n = 0
    for day in (1, 2):
        for hour in (5, 6):
            d = '%s/data/db/cpu/2026/03/%02d/%02d' % (seed, day, hour); os.makedirs(d)
            for i in range(3):
                subprocess.run([CLI, '-c', "COPY (SELECT to_timestamp(%d + r) AS time, 'h' AS host, (%d + r)::BIGINT AS id FROM range(50) t(r)) TO '%s/cpu_%d.parquet' (FORMAT PARQUET)"
                    % (1772323200 + (day - 1) * 86400 + hour * 3600, n, d, i)], check=True, capture_output=True, timeout=60)
                n += 50
    def right(out, at):
        r = rows_read(out); assert r and all(x == [str(n)] * 2 + ['sure=true'] for x in r), (at, out)
    for who, more in [('SERVER_CRASH_AT', {}), ('CRASH_AT', {})] + ([('LOSE', dict(HOW=0)), ('LOSE', dict(HOW=1)), ('LOSE', dict(HOW=2)), ('DOWN', {})] if env else []):
        at = kills = 0
        while True:
            # A late answer does harm only at a few of the calls, so none is left out.
            at += 1 if more.get('HOW') == 2 else step
            c = Case(seed + '/data', n); p = c.start(c.temp(), ENGINE=1, **{**env, **more, who: at}); out, err = p.communicate(timeout=120)
            if who != 'SERVER_CRASH_AT':
                assert p.returncode == 0, (at, p.returncode, out, err)
                right(out, at)
            elif p.returncode: assert p.returncode == -signal.SIGKILL, (at, p.returncode, out, err)
            c.check_rows()
            # A deletion without an answer does not fail the cycle: its manifest stays, and the next one ends the job.
            whole = p.returncode == 0 and 'CycleStatus.Completed' in out and not (who in ('LOSE', 'DOWN') and (c.manifests() or len(c.parquet()) != 2))
            if not whole:
                # The background task may be at the last manifest when a cycle ends, and then the next server ends that job.
                kills += 1; right(c.run(c.temp(), ENGINE=1, **env), at); last = ''
                for _ in range(4 if env else 1):
                    last = c.run(c.temp(), ENGINE=1, **env); right(last, at); assert 'CycleStatus.Completed' in last, (at, last)
                    if not c.manifests() and len(c.parquet()) == 2: break
            assert p.returncode or not [d for d in os.listdir(c.temps[0]) if os.path.isdir(c.temps[0] + '/' + d)], ('left in the temporary directory', os.listdir(c.temps[0]))
            c.check_rows(); left = c.parquet()
            assert len(left) == 2 and all('_daily' in f for f in left) and not c.manifests(), (at, left, c.manifests(), out)
            c.drop()
            # A lost answer can leave a whole cycle behind, so there the end is a number that no change or call has.
            if whole if who not in ('LOSE', 'DOWN') else at > dict(LOSE=40, DOWN=200)[who]: break
        assert kills >= 10 // step, kills
        print('%s%s: up to %d, of which %d left something to do' % (who, more or '', at - 1, kills))
    shutil.rmtree(seed)

def random_kills(seed_dir, total):
    whole = 0
    for r in range(ROUNDS):
        c = Case(seed_dir, total); t = c.temp()
        if r == 0:
            s = time.monotonic(); c.run(t); whole = time.monotonic() - s; c.check(True); c.drop(); continue
        pid = c.dir + '/pid'
        if MODE == 'child':
            p = c.start(t, CRASH_PID=pid); child = pid_of(pid); time.sleep(rnd.uniform(0, whole))
            kill(child); seen[c.window()] += 1
            out, err = p.communicate(timeout=120); assert p.returncode == 0, (out, err)
            verdicts(out)
        else:
            p = c.start(t, CRASH_PID=pid); child = pid_of(pid); time.sleep(rnd.uniform(0, whole))
            p.kill(); w = c.window(); p.wait()
            # The new server has another temporary directory. The child of the old one may still be at work.
            seen[w + (' child=alive' if alive(child) else ' child=ended')] += 1
            t = c.temp(); c.run(t)
            assert not alive(child), 'the new server did not wait for the child'
        c.run(t); c.check(True); c.drop()

def ends(seed_dir, total):
    """The ways a job ends besides a crash."""
    def case(what, act, want, **env):
        c = Case(seed_dir, total); t = c.temp(); pid = c.dir + '/pid'
        p = c.start(t, CRASH_PID=pid, **env); act(p, pid_of(pid))
        out = p.communicate(timeout=120)[0]
        assert all(w in out for w in want), (what, out)
        verdicts(out)
        c.run(t); c.check(True); c.drop(); print(what)
    case('SIGTERM stops a job', lambda p, child: (time.sleep(0.1), os.kill(child, signal.SIGTERM)), ['split=false reason= outcome=JobOutcome.Stopped', 'reports=1'])
    case('the time limit stops a job', lambda p, child: None, ['split=false reason= outcome=JobOutcome.Stopped', 'reports=1'], LIMIT_MS=150)
    case('a job without enough memory is split', lambda p, child: None, ['split=true reason=memory_error', 'job depth=1 files=20', 'outcome=JobOutcome.Merged'], JOB_MEMORY='16MB')

    c = Case(seed_dir, total); t = c.temp(); pid = c.dir + '/pid'
    p = c.start(t, CRASH_PID=pid); child = pid_of(pid); time.sleep(0.1); p.kill(); p.communicate()
    while alive(child): time.sleep(0.01)
    assert c.window() == 'manifest=no output=no inputs=all', c.window()
    c.run(t); c.check(True); c.drop(); print('a job stops when its server is gone')

    c = Case(seed_dir, total); hangs = c.dir + '/hangs'
    p = c.start(c.temp(), CRASH_AT=14, CRASH_WAIT=hangs)
    while not os.path.exists(hangs): time.sleep(0.005)
    done = by_hand(c, c.temp())
    assert done.returncode == 1 and 'in use by a server' in done.stderr, done
    os.remove(hangs); assert p.wait(60) == 0
    c.check(True); c.drop()
    # Each lock alone: a server that has no child just now, and a child whose server is gone.
    c = Case(seed_dir, total)
    for name in LOCKS:
        with open(c.root + '/' + name, 'w') as f:
            fcntl.flock(f, fcntl.LOCK_SH); done = by_hand(c, c.temp())
        assert done.returncode == 1 and 'in use by a server' in done.stderr, (name, done)
    c.drop(); print('no job by hand next to a server at work')

    c = Case(seed_dir, total); deaf = c.dir + '/deaf'
    with open(deaf, 'w') as f: f.write('#!/bin/sh\nsleep 60\n')
    os.chmod(deaf, 0o700)
    for i in range(3000): open('%s/%s/05/empty_with_a_long_name_%d.parquet' % (c.root, PART, i), 'w').close()
    s = time.monotonic(); out = c.run(c.temp(), PROGRAM=deaf, LIMIT_MS=500)
    assert 'outcome=JobOutcome.Stopped' in out and time.monotonic() - s < 30, out
    c.drop(); print('the time limit counts while a child does not read')

    c = Case(seed_dir, total); out = c.run(c.temp(), READ=2); c.check(True); c.drop()
    assert [l for l in out.splitlines() if l.startswith('long ')] == ['long %d %d' % (total, total)] * 3 and 'outcome=JobOutcome.Merged' in out, out
    print('a job waits for a query that began before it')

    at = 0; w = ''
    while w != 'manifest=yes output=no inputs=all':
        at += 1; assert at < 40, w
        c = Case(seed_dir, total); c.run(c.temp(), CRASH_AT=at); w = c.window(); c.drop()
    c = Case(seed_dir, total); out = c.run(c.temp(), READ=4, CRASH_AT=at, CRASH_WAIT=c.dir + '/hangs'); c.check(True); c.drop()
    assert [l for l in out.splitlines() if l.startswith('long ')] == ['long %d %d' % (total, total)] * 3 and 'outcome=JobOutcome.Merged' in out, out
    print('a job waits for a query that began before its output was there')

    c = Case(seed_dir, total); p = c.start(c.temp(), READ=2)
    while not p.stdout.readline().startswith('long '): assert p.poll() is None
    p.kill(); p.communicate(); assert c.window() == 'manifest=yes output=yes inputs=all', c.window()
    out = c.run(c.temp(), READ=1); c.check(True); c.drop()
    assert rows_read(out) == [[str(total)] * 2 + ['sure=true']], out
    print('the server dies while a job waits for a query')

    # The log of the server can still need the old files, unless its directory is known to be empty.
    log = os.path.join(os.path.realpath(tempfile.gettempdir()), 'log-%d' % os.getpid()); os.makedirs(log)
    kept = log + '/arc-20260102_030405.000000000.wal'; open(kept, 'w').close()
    for more, why in [({}, 'does not name'), (dict(wal_directory=log), 'there are files in'), (dict(wal_directory=log + '/none'), 'cannot be read'), (dict(wal_directory='data/wal'), 'not an absolute path')]:
        c = Case(seed_dir, total); done = by_hand(c, c.temp(), **more)
        assert done.returncode == 0 and json.loads(done.stdout)['success'] and why in done.stderr and 'next start of the server' in done.stderr, (why, done)
        assert c.window() == 'manifest=yes output=yes inputs=all', c.window()
        c.run(c.temp()); c.check(True); c.drop()
    os.remove(kept)
    print('a job by hand leaves the old files when the log may need them')

    c = Case(seed_dir, total); done = by_hand(c, c.temp(), wal_directory=log)
    os.rmdir(log)
    answer = json.loads(done.stdout)
    assert done.returncode == 0 and done.stderr == '' and answer['success'] and answer['files_compacted'] == c.inputs, (done, answer)
    c.check(True)
    for args, body in (([], ''), (['--job-stdin'], 'not json')):
        done = subprocess.run([BIN, 'compact', *args], input=body, capture_output=True, text=True, timeout=30)
        assert done.returncode == 1 and done.stdout == '' and done.stderr.startswith('error: '), done
    c.drop(); print('a job by hand')

def alive(pid):
    try: os.kill(pid, 0); return True
    except ProcessLookupError: return False

base = tempfile.mkdtemp(prefix='compaction-seed-')
try:
    files, rows = (6, 200) if MODE in ('steps', 'frozen', 'late', 'reads', 'replace', 'far', 'engine', 'remote') else (40, 40000)
    make(base + '/data', files, rows)
    dict(steps=steps, frozen=frozen, late=late, reads=reads, ends=ends, replace=replace, far=lambda s, n: replace(s, n, REMOTE=1), engine=engine, remote=remote).get(MODE, random_kills)(base + '/data', files * rows)
    for w, n in sorted(seen.items()): print('%5d  %s' % (n, w))
    print('ok')
finally:
    for p in live:
        if p.poll() is None: p.kill()
    for pid in children[-1:]: kill(pid)
    shutil.rmtree(base)
