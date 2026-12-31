#!/usr/bin/env python3
"""Checks on SeaweedFS that S3Storage keeps what storage.Storage promises: store_promises.py target/store_probe"""
import os, signal, socket, subprocess, sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "conformance"))
import s3


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


# So that a time limit from outside stops the store too.
signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))
store = s3.Store(free_port)
status = store.call("PUT", "/promises")[0]
assert status == 200, status
env = {**os.environ, "STORE_ENDPOINT": f"http://127.0.0.1:{store.port}", "STORE_BUCKET": "promises", "STORE_KEY": s3.KEY, "STORE_SECRET": s3.SECRET}
sys.exit(subprocess.run([sys.argv[1]], env=env, timeout=150).returncode)
