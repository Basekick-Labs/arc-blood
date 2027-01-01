#!/usr/bin/env python3
"""Builds a server for scripts/cold_moves.py: one that takes licenses of a key that is made here and now.

    python3 scripts/build_moves_test.py        # target/moves/arc, target/moves/key.pem

Moving files needs a license, and no license and no key for one belongs into this repository. A normal build has no way to
take another key. So this copies the sources to target/moves/tree and changes the copy: the key, and the times of the
protocol for the cold store, all divided by 300, so that a start waits 3 s and not 15 minutes. Never give this server to anybody.
"""
import base64, glob, os, re, shutil, subprocess, sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = ROOT + '/target/moves'; TREE = OUT + '/tree'
if os.path.isdir(TREE): shutil.rmtree(TREE)
os.makedirs(TREE)
for f in subprocess.run(['git', 'ls-files', '-z', 'app', 'pkg', '*.blood', '*.lock'], cwd=ROOT, capture_output=True, check=True).stdout.decode().split('\0'):
    if f and os.path.isfile(ROOT + '/' + f):
        os.makedirs(os.path.dirname(TREE + '/' + f), exist_ok=True); shutil.copy2(ROOT + '/' + f, TREE + '/' + f)
# Blood reads no links to directories.
shutil.copytree(ROOT + '/pkg/duckdb/vendor', TREE + '/pkg/duckdb/vendor', copy_function=os.link, dirs_exist_ok=True)

def change(path, pattern, to):
    text = open(TREE + '/' + path).read(); new, n = re.subn(pattern, to, text, flags=re.M)
    if n != 1: sys.exit('%s: %d places for %s' % (path, n, pattern))
    open(TREE + '/' + path, 'w').write(new)

subprocess.run(['openssl', 'genrsa', '-out', OUT + '/key.pem', '2048'], check=True, capture_output=True)
public = subprocess.run(['openssl', 'rsa', '-in', OUT + '/key.pem', '-pubout', '-outform', 'DER'], check=True, capture_output=True).stdout
change('pkg/license/verify.blood', r'(ENTERPRISE_KEY: str = ")[^"]*', lambda m: m[1] + base64.b64encode(public).decode())
for name in ('RENEW_NS', 'RETRY_NS', 'PERMIT_NS', 'WATCH_NS'):
    change('pkg/tiering/owner.blood', r'^const %s: i64 = ([0-9_]+)$' % name, lambda m: 'const %s: i64 = %d' % (name, int(m[1].replace('_', '')) // 300))
# Until moves are switched on.
if 'const MOVES: bool = false' in open(TREE + '/app/main.blood').read():
    change('app/main.blood', 'const MOVES: bool = false', 'const MOVES: bool = true')
    change('app/units.blood', '^        tiering.FileColumns.None,$', '        tiering.FileColumns.OfIngest,')
# From scripts/fetch-httpfs.sh.
for f in glob.glob(ROOT + '/target/httpfs.duckdb_extension*'): shutil.copy2(f, OUT)
sys.exit(subprocess.run(['blood', 'build', 'arc.main', '-o', OUT + '/arc'], cwd=TREE).returncode)
