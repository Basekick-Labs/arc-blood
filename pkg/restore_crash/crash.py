#!/usr/bin/env python3
"""Kills a restore at every disk call, starts again, and looks at every file afterwards.

    ./scripts/fetch-duckdb-cli.sh
    blood build restore_crash.main -o target/restore_crash
    python3 pkg/restore_crash/crash.py target/restore_crash [EVERY]

For every kill and each mode: after the next start the files are those from before, or exactly those of a restore that nobody
stopped, and nothing of the restore is left. The same when that start is killed too, and when the operator asks to take the restore
back. When the restore starts, a compaction and a row delete are cut off. EVERY: only each such call, to save time.
A kill does not lose what the system holds in memory: `pkg/backup/swap_power_tests.blood` simulates a power loss.
"""
import collections, hashlib, json, os, shutil, signal, sqlite3, subprocess, sys, tempfile

BIN = os.path.abspath(sys.argv[1])
EVERY = int(sys.argv[2]) if len(sys.argv) > 2 else 1
CLI = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'target', 'duckdb-cli')
ID = 'backup-20260301-100000-0a1b2c3d'
HOUR = 'db/cpu/2026/03/01/10'
AT = '2026-03-01T10:00:00Z'

def rows(path, ids):
    """Each id is its own minute."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    subprocess.run([CLI, '-c', f"COPY (SELECT TIMESTAMP '2026-03-01 10:00:00' + INTERVAL (i) MINUTE AS time, i AS id FROM unnest({list(ids)}) t(i)) TO '{path}' (FORMAT PARQUET)"],
                   check=True, capture_output=True, timeout=60)

def put(path, value):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'w') as f: json.dump(value, f)

def job(data, name, output, inputs, **more):
    put(f'{data}/_compaction_state/daily/db/{name}.json', {
        'output_path': output, 'output_size': os.path.getsize(f'{data}/{output}'), 'input_files': inputs, 'database': 'db', 'measurement': 'cpu',
        'partition_path': 'db/cpu/2026/03/01', 'partition_time': AT, 'tier': 'daily', 'created_at': AT, 'job_id': name, **more})

def make(seed):
    data, kept = f'{seed}/data', f'{seed}/backups/{ID}/data'
    for name, ids in [('a', range(0, 3)), ('b', range(3, 6)), ('c', range(6, 9)), ('same', range(9, 12)), ('gone', range(12, 15))]: rows(f'{kept}/{HOUR}/{name}.parquet', ids)
    rows(f'{kept}/db/new/2026/03/01/10/n.parquet', range(0, 2))
    entries = []
    for d, _, names in os.walk(kept):
        for n in names:
            with open(f'{d}/{n}', 'rb') as f: body = f.read()
            entries.append({'path': os.path.relpath(f'{d}/{n}', kept), 'sha256': hashlib.sha256(body).hexdigest(), 'size_bytes': len(body), 'database': 'db'})
    put(f'{seed}/backups/{ID}/manifest-files.json', {'version': 1, 'from_cluster_manifest': False, 'files': entries})
    put(f'{seed}/backups/{ID}/manifest.json', {'backup_id': ID, 'total_files': len(entries), 'databases': [{'name': 'db', 'file_count': len(entries)}]})
    arc_db(f'{seed}/backups/{ID}/metadata/arc.db', 'restored'); arc_db(f'{seed}/db/arc.db', 'current')
    os.makedirs(f'{data}/{HOUR}')
    for n in 'a', 'b', 'c', 'same': shutil.copy(f'{kept}/{HOUR}/{n}.parquet', f'{data}/{HOUR}/{n}.parquet')
    # After the backup: `a` and `b` were compacted, one row of `c` was deleted, and both were cut off before the old files were gone.
    rows(f'{data}/db/cpu/2026/03/01/ab_daily.parquet', range(0, 6))
    job(data, 'compaction', 'db/cpu/2026/03/01/ab_daily.parquet', [f'{HOUR}/a.parquet', f'{HOUR}/b.parquet'])
    rows(f'{data}/{HOUR}/c_rewrite_1.parquet', range(7, 9))
    job(data, 'delete', f'{HOUR}/c_rewrite_1.parquet', [f'{HOUR}/c.parquet'], replaces=True)
    rows(f'{data}/{HOUR}/late.parquet', range(20, 22))
    rows(f'{data}/other/cpu/2026/03/01/10/o.parquet', range(0, 2))
    note = hashlib.sha256(f'{HOUR}/gone.parquet'.encode()).hexdigest()[:32]
    put(f'{data}/_delete_retired/{note}.json', {'v': 1, 'at': AT, 'path': f'{HOUR}/gone.parquet', 'replaced_by': ''})

def arc_db(path, name):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    db = sqlite3.connect(path)
    db.execute('CREATE TABLE api_tokens (id INTEGER PRIMARY KEY, name TEXT, token_hash TEXT, permissions TEXT, expires_at TIMESTAMP, enabled INTEGER)')
    db.execute("INSERT INTO api_tokens(name, token_hash, permissions, enabled) VALUES (?, 'h', 'admin', 1)", (name,))
    db.commit(); db.close()

def whose(path):
    """The token in it, or None without a file."""
    if not os.path.exists(path): return None
    db = sqlite3.connect(f'file:{path}?mode=ro', uri=True)
    try: return db.execute('SELECT group_concat(name) FROM api_tokens').fetchone()[0]
    finally: db.close()

def run(root, at, *args, db=None):
    """With `replace`, `arc.db` is restored too. A start always looks for one that waits."""
    own = db or ('' if 'append' in args else f'{root}/db/arc.db')
    p = subprocess.run([BIN, root, *args], env={**os.environ, 'CRASH_AT': str(at), 'ARC_DB': own}, capture_output=True, text=True, timeout=120)
    return p.returncode, p.stdout, p.stderr

def tree(root):
    out = {}
    for d, _, names in os.walk(f'{root}/data'):
        for n in names:
            # Its lock files are empty and stay.
            if n.startswith('compaction-jobs'): continue
            # Storage finds out at each start whether the file system ignores the case of letters; no reader looks there.
            if os.path.basename(d).startswith('.arc-namefold-'): continue
            with open(f'{d}/{n}', 'rb') as f: out[os.path.relpath(f'{d}/{n}', f'{root}/data')] = hashlib.sha256(f.read()).hexdigest()
    return out

def table(root, name):
    """The ids of a table, sorted, with repeats."""
    text = subprocess.run([CLI, '-noheader', '-list', '-c', f"SELECT coalesce(string_agg(id::VARCHAR, ' ' ORDER BY id), '') FROM read_parquet('{root}/data/db/{name}/**/*.parquet')"],
                          check=True, capture_output=True, text=True, timeout=60).stdout.strip()
    return [int(x) for x in text.split()]

def check_ends(root, before, after, seen, what):
    """`arc.db` goes with the files: the one of the backup, or the one from before."""
    now = tree(root)
    left = [d for d in ('_restore_staging', '_restore_old', '_restore_state') if os.path.lexists(f'{root}/data/{d}')]
    assert not left, (what, 'left', left)
    assert now in (before, after), (what, 'a mixture', sorted(set(now) ^ set(before)), sorted(set(now) ^ set(after)))
    want = 'restored' if now == after and what[0] == 'replace' else 'current'
    assert whose(f'{root}/db/arc.db') == want, (what, 'arc.db', whose(f'{root}/db/arc.db'), want)
    beside = sorted(n for n in os.listdir(f'{root}/db') if not n.startswith('arc.db.before-restore') and not n.endswith('unverified'))
    assert beside == ['arc.db'] and whose(f'{root}/db/arc.db.before-restore') == ('current' if want == 'restored' else None), (what, 'beside arc.db', os.listdir(f'{root}/db'))
    seen['after' if now == after else 'before'] += 1
    return now == after

def main():
    base = tempfile.mkdtemp(prefix='restore-crash-'); seed = f'{base}/seed'; make(seed)
    fresh = lambda name: shutil.copytree(seed, f'{base}/{name}') and f'{base}/{name}'
    try:
        root = fresh('start'); code, out, err = run(root, 0)
        assert code == 0 and 'start nothing' in out, (out, err)
        before = tree(root)
        assert table(root, 'cpu') == [*range(0, 6), 7, 8, *range(9, 12), 20, 21], table(root, 'cpu')
        for mode, says, rows_after in [('replace', 'restored 5 3 0 1', [*range(0, 15)]), ('append', 'restored 5 0 0 1', sorted([*range(0, 15), *range(0, 6), 7, 8, 20, 21]))]:
            root = fresh(mode); code, out, err = run(root, 0, ID, mode)
            assert code == 0 and says in out, (mode, out, err)
            assert run(root, 0)[1] == 'start nothing\n'
            after = tree(root)
            assert table(root, 'cpu') == rows_after and table(root, 'new') == [0, 1], (mode, table(root, 'cpu'))
            assert after['other/cpu/2026/03/01/10/o.parquet'] == before['other/cpu/2026/03/01/10/o.parquet'] and not any(k.startswith('_') for k in after), sorted(after)
            seen = collections.Counter(); starts = collections.Counter(); again = collections.Counter(); undone = collections.Counter()
            at = 1
            while True:
                root = fresh('run'); code, out, err = run(root, at, ID, mode)
                if code == 0: assert says in out and tree(root) == after, (mode, at, out); shutil.rmtree(root); break
                assert code == -signal.SIGKILL, (mode, at, code, out, err)
                answered = 'restored' in out
                shutil.copytree(root, f'{base}/second'); shutil.copytree(root, f'{base}/undo')
                begun = os.path.exists(f'{root}/data/_restore_state/journal')
                if begun and mode == 'replace':
                    # A start with another storage and the same arc.db must not take what belongs to the restore.
                    files = lambda: {n: open(f'{root}/db/{n}', 'rb').read() for n in os.listdir(f'{root}/db')}
                    there = files(); os.makedirs(f'{base}/wrong/data')
                    code, out, err = run(f'{base}/wrong', 0, db=f'{root}/db/arc.db')
                    assert code > 0 and 'has not ended' in err and ID in err and files() == there, (mode, at, 'another storage', code, out, err)
                    shutil.rmtree(f'{base}/wrong')
                # The next start.
                code, out, err = run(root, 0); assert code == 0, (mode, at, out, err)
                starts[out.strip()] += 1
                done = check_ends(root, before, after, seen, (mode, at))
                assert done == begun or done and not begun and 'start nothing' in out, (mode, at, begun, done)
                assert done or not answered, (mode, at, 'an answered restore is gone')
                # A start that is killed too, at another call each time, and the one after that.
                code, out, err = run(f'{base}/second', 1 + at * 7 % 40); assert code in (0, -signal.SIGKILL), (mode, at, out, err)
                code, out, err = run(f'{base}/second', 0); assert code == 0, (mode, at, out, err)
                assert check_ends(f'{base}/second', before, after, again, (mode, at, 'second')) == done, (mode, at)
                if begun:
                    open(f'{base}/undo/data/_restore_state/undo', 'w').close()
                    run(f'{base}/undo', 1 + at * 5 % 40)
                    code, out, err = run(f'{base}/undo', 0); assert code == 0, (mode, at, 'undo', out, err)
                    assert not check_ends(f'{base}/undo', before, after, undone, (mode, at, 'undo')), (mode, at, 'not taken back')
                for d in root, f'{base}/second', f'{base}/undo': shutil.rmtree(d)
                at += EVERY
            assert seen['before'] and seen['after'] and starts['start completed'] and undone['before'], (mode, seen, starts, undone)
            print(f'{mode}: killed at every {EVERY}. of {at - 1} disk calls: {dict(seen)}, next start: {dict(starts)}, taken back: {undone["before"]}')
    finally: shutil.rmtree(base, ignore_errors=True)

main()
