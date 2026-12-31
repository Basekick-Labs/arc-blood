#!/usr/bin/env python3
"""Kills a row delete at every disk call, and looks at every row afterwards.

    ./scripts/fetch-duckdb-cli.sh
    blood build delete_crash.main -o target/delete_crash
    python3 pkg/delete_crash/crash.py target/delete_crash

For every kill: each file has all of its rows, or exactly those that the delete leaves; the next start
finds the same rows as the one before it had when it was killed; and the same delete finishes the rest.
A kill does not lose what the system holds in memory: `pkg/compaction` simulates a power loss.
"""
import collections, glob, os, shutil, signal, subprocess, sys, tempfile

BIN = os.path.abspath(sys.argv[1])
CLI = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'target', 'duckdb-cli')
WHERE = 'gone'
# What each file holds: ids, and which of them the delete removes. `b` and `b_rewrite_7` have one
# family name, and a query reads both. `c` loses all, `d` none.
FILES = [('01/05/a', range(0, 6), {1, 4}), ('01/05/b', range(50, 54), {51}), ('01/05/b_rewrite_7', range(10, 16), {10, 15}), ('01/06/c', range(20, 23), {20, 21, 22}),
         ('01/07/d', range(30, 33), set()), ('01/e_daily', range(40, 44), {43})]
ALL = {i for _, ids, _ in FILES for i in ids}
LEFT = ALL - {i for _, _, gone in FILES for i in gone}

def make(root):
    for name, ids, gone in FILES:
        path = f'{root}/db/cpu/2026/03/{name}.parquet'; os.makedirs(os.path.dirname(path), exist_ok=True)
        rows = ', '.join(f"(TIMESTAMPTZ '2026-03-01 05:00:00+00', {i}::BIGINT, {'true' if i in gone else 'false'})" for i in ids)
        subprocess.run([CLI, '-c', f"COPY (SELECT * FROM (VALUES {rows}) t(time, id, gone)) TO '{path}' (FORMAT PARQUET)"], check=True, capture_output=True, timeout=60)

def run(root, temp, where='', at=0):
    p = subprocess.run([BIN, root, temp, where], env={**os.environ, 'CRASH_AT': str(at)}, capture_output=True, text=True, timeout=120)
    return p.returncode, p.stdout, p.stderr

def ids(line):
    text = line.split(' ', 1)[1]
    assert ':' not in text, line
    out = [int(x) for x in text.split(',')] if text != 'none' else []
    assert len(out) == len(set(out)), ('rows count twice', out)
    return set(out)

def found(out): return [ids(l) for l in out.splitlines() if l.startswith('rows ')]

def whole(rows):
    """Every file as it was, or done."""
    done = 0
    for name, have, gone in FILES:
        mine = {i for i in rows if i in have}
        assert mine in (set(have), set(have) - gone), (name, mine)
        done += bool(gone) and mine != set(have)
    assert rows <= ALL
    return done

def on_disk(root):
    """The rows of all files, once nothing is left to clean up."""
    text = subprocess.run([CLI, '-noheader', '-list', '-c', f"SELECT coalesce(string_agg(id::VARCHAR, ',' ORDER BY id), 'none') FROM read_parquet('{root}/db/cpu/**/*.parquet')"],
                          check=True, capture_output=True, text=True, timeout=60).stdout.strip()
    assert not [f for f in glob.glob(root + '/_compaction_state/**/*', recursive=True) if os.path.isfile(f)], 'a manifest is left'
    return ids('rows ' + text)

def main():
    base = tempfile.mkdtemp(prefix='delete-crash-'); make(base + '/seed')
    seen = collections.Counter(); at = littered = 0
    try:
        while True:
            at += 1
            root = f'{base}/{at}/data'; temp = f'{base}/{at}/temp'; os.makedirs(temp); shutil.copytree(base + '/seed', root)
            code, out, err = run(root, temp, WHERE, at)
            if code == 0:
                assert found(out) == [ALL, LEFT, LEFT] and on_disk(root) == LEFT, out
                assert 'answer 200' in out, out
                left = {os.path.relpath(f, root + '/db/cpu/2026/03') for f in glob.glob(root + '/db/**/*.parquet', recursive=True)}
                assert len(left) == 5 and not any(f.startswith('01/06/') for f in left), ('a file without rows stays', left)
                assert not os.listdir(temp) or os.listdir(temp) == ['spill'], os.listdir(temp)
                break
            assert code == -signal.SIGKILL, (at, code, out, err)
            answered = 'answer 200' in out
            littered += any(f.startswith('rewrite_') for f in os.listdir(temp))
            # The next start, and what it cleans up, must not change which rows there are.
            code, out, err = run(root, temp)
            assert code == 0, (at, out, err)
            first, last = found(out)
            assert not [f for f in os.listdir(temp) if f.startswith('rewrite_')], (at, 'rows are left in the temporary directory')
            assert first == last == on_disk(root), (at, first, last)
            done = whole(first); seen[done] += 1
            assert done == 5 or not answered, (at, 'an answered delete is undone', first)
            code, out, err = run(root, temp, WHERE)
            assert code == 0 and 'answer 200' in out, (at, out, err)
            assert found(out)[-1] == on_disk(root) == LEFT, (at, out)
            shutil.rmtree(f'{base}/{at}')
        for n in range(6): assert seen[n], ('no kill with so many files done', n, dict(seen))
        assert littered, 'no kill left temporary files'
        print('killed at every disk call up to %d; files done: %s' % (at - 1, dict(sorted(seen.items()))))
    finally: shutil.rmtree(base, ignore_errors=True)

main()
