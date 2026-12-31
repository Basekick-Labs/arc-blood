#!/usr/bin/env python3
"""Kills wal_crash and checks that its WAL still holds every entry that was acknowledged.

    blood build wal_crash.main -o target/wal_crash
    python3 pkg/wal_crash/crash.py target/wal_crash 60 1          # at random moments, seed 1
    python3 pkg/wal_crash/crash.py target/wal_crash 80 1 steps    # at the 1st, 2nd, ... disk call

CI runs the second form with 40 rounds. Run the first one before a change to the WAL. A failure prints
the seed, the round and the kill points, and leaves the files (on a CI machine they are gone).

The files are parsed here from the description in docs/spec/wal.md, without code of the WAL. A kill
does not lose what the system holds in memory: the test for a power loss is in writer_tests.blood.
"""
import atexit, os, random, select, shutil, signal, struct, subprocess, sys, tempfile, time, zlib
BIN, ROUNDS, SEED = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
STEPS = len(sys.argv) > 4
rnd = random.Random(SEED)
now = {}

def explain(kind, error, trace):
    sys.__excepthook__(kind, error, trace)
    print('FAILED seed=%d %s' % (SEED, ' '.join('%s=%s' % i for i in now.items())), file=sys.stderr)
sys.excepthook = explain

def told_to_stop(*_): raise SystemError('stopped from outside, for example by a time limit')
signal.signal(signal.SIGTERM, told_to_stop)

def read_until_ack(p):
    """What the program printed up to its first acknowledgement. A slow machine only takes longer."""
    got, end = b'', time.monotonic() + 30
    while b'ack ' not in got:
        ready = select.select([p.stdout], [], [], max(0, end - time.monotonic()))[0]
        assert ready, 'nothing acknowledged in 30 s'
        part = os.read(p.stdout.fileno(), 65536)
        assert part, ('ended by itself', p.stderr.read())
        got += part
    return got

live = None
def end_live():
    if live and live.poll() is None: live.kill()
atexit.register(end_live)

def read(path):
    b = open(path, 'rb').read(); out = []; at = 7; torn = False
    if len(b) < 7: return [], len(b) > 0
    assert b[:7] == b'ARCW\x00\x01\x01', path
    while at < len(b):
        if len(b) - at < 16: torn = True; break
        n, _, crc = struct.unpack('>IQI', b[at:at + 16])
        p = b[at + 16:at + 16 + n]
        if len(p) < n: torn = True; break
        assert zlib.crc32(p) == crc, ('bad checksum', path, at)
        out.append(p); at += 16 + n
    return out, torn

stats = dict(acks=0, done=0, files=0, torn=0, headerless=0, lost_queued=0)
for r in range(ROUNDS):
    d = tempfile.mkdtemp(prefix='wal-crash-')
    durable = STEPS or r % 4 != 3
    now = dict(round=r + 1, files=d + '/wal', durable=durable, kills=[])
    size = rnd.choice([10, 1000, 100000, 3000000])
    if STEPS: size = 1000
    limit = 600 if STEPS else rnd.choice([1, 600, 50000, 5000000])
    acked, done = [], []
    # Three lives in one directory: later ones must not harm the files of earlier ones.
    for life in range(3):
        p = subprocess.Popen([BIN, d + '/wal', '1' if durable else '0', str(limit), str(size)] + ([str(r + 1)] if STEPS and life == 0 else []), stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        live, early = p, b''
        if STEPS and life == 0:
            try: p.wait(20)
            except subprocess.TimeoutExpired: p.kill(); p.communicate(); raise SystemError('did not die')
            finally: now['kills'].append('disk_call_%d' % (r + 1))
        else:
            wait = rnd.choice([0.005, 0.02, 0.05, 0.15]) * (0.5 + rnd.random())
            now['kills'].append('after_%.4fs' % wait)
            if STEPS: early = read_until_ack(p)
            time.sleep(wait)
        p.send_signal(signal.SIGKILL)
        out, err = p.communicate(timeout=20)
        out = early + out
        assert p.returncode == -9, (p.returncode, err)
        for line in out.decode().split('\n')[:-1]:
            k, v = line.split(' ', 1)
            assert k != 'refused', line
            (acked if k == 'ack' else done).append(v)
    seen, marked = set(), b''
    for f in sorted(os.listdir(d + '/wal')) if os.path.isdir(d + '/wal') else []:
        path = d + '/wal/' + f
        assert os.stat(path).st_mode & 0o777 == 0o600
        entries, torn = read(path)
        stats['files'] += 1; stats['torn'] += torn; stats['headerless'] += os.path.getsize(path) < 7
        for e in entries:
            if e[0] == 3: seen.add(e[1:17].hex())
            elif e[0] == 2: marked += e
    lost = [t for t in acked if t not in seen]
    if durable: assert not lost, (d, lost[:3], len(lost))
    else: stats['lost_queued'] += len(lost)
    assert all(t.encode() in marked for t in done), d
    stats['acks'] += len(acked); stats['done'] += len(done)
    shutil.rmtree(d)
# Without this, a program that does nothing would pass.
assert stats['acks'] >= ROUNDS * (2 if STEPS else 1), stats
print('ok', ROUNDS, 'rounds', stats)
