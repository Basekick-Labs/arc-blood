#!/usr/bin/env python3
"""Checks that a layer for object stores keeps what storage.Storage promises.

    store_promises.py target/store_probe          on a SeaweedFS that this starts
    store_promises.py target/store_probe azure    on the Azurite of AZURE_STORAGE_ENDPOINT, see azure_probe.py
"""
import os, signal, socket, subprocess, sys
from pathlib import Path


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def probe(**settings): return subprocess.run([os.path.abspath(sys.argv[1])], env={**os.environ, **settings}, timeout=150).returncode


if sys.argv[2:] == ["azure"]:
    import azure_probe as az
    if az.AT.scheme != "http": sys.exit("only for an emulator")
    at = dict(STORE_KIND="azure", STORE_ENDPOINT=az.ENDPOINT, STORE_BUCKET=az.BOX, STORE_KEY=az.ACCOUNT, STORE_SECRET=az.KEY)

    def start(act, name, text=""):
        return subprocess.Popen([os.path.abspath(sys.argv[1])], env={**os.environ, **at, "STORE_ACT": act, "STORE_NAME": name, "STORE_TEXT": text}, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)

    def end(p):
        try: return p.communicate(timeout=100)[0].strip()
        except subprocess.TimeoutExpired:
            p.kill()
            return "no end within 100 s"

    def between_processes():
        """What one process does to the uploads of another."""
        wrong = []
        for i, text in enumerate(("", "x" * 500)):
            for ended in (True, False):
                name = f"stall/{i}{ended}.parquet"
                p = start("stall", name, text)
                if p.stdout.readline() != "waiting\n": wrong.append(f"{name}: no upload"); p.kill(); continue
                if ended and (got := end(start("settle", name))) != "ok": wrong.append(f"{name}: settle: {got}")
                got, now = end(p), end(start("look", name))
                if now != ("nothing" if ended else "there") or not (got == "ok" or ended and "ObjectChanged" in got) or ended == (got == "ok"):
                    wrong.append(f"{name}: an upload of {len(text)} bytes, {'ended by another process' if ended else 'left alone'}: {got}, and then {now}")
        # Each of them replaces what the others wrote.
        for n in (2, 4, 8):
            for i in range(4):
                bad = [x for x in [end(p) for p in [start("write", f"race/{n}.{i}", str(k)) for k in range(n)]] if x != "ok"]
                if bad: wrong.append(f"{n} writers of one key: {len(bad)} failed, the first with {bad[0]}")
                if (now := end(start("read", f"race/{n}.{i}"))) not in map(str, range(n)): wrong.append(f"{n} writers of one key: it holds {now}")
        print(*wrong or ["ok between processes"], sep="\n")
        return len(wrong)

    sys.exit(az.own_container(lambda: (probe(**at) != 0) + between_processes()) and 1)

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "conformance"))
import s3

# So that a time limit from outside stops the store too.
signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))
store = s3.Store(free_port)
status = store.call("PUT", "/promises")[0]
assert status == 200, status
sys.exit(probe(STORE_ENDPOINT=f"http://127.0.0.1:{store.port}", STORE_BUCKET="promises", STORE_KEY=s3.KEY, STORE_SECRET=s3.SECRET))
