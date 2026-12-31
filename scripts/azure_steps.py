#!/usr/bin/env python3
"""Calls the client for Azure Blob storage on a store, and compares what it says.

    AZURE_STORAGE_ACCOUNT=name AZURE_STORAGE_KEY=key python3 -B scripts/azure_steps.py target/azure_steps

As scripts/azure_probe.py, it works only in a container of its own with a random name, and deletes it at the end.
"""
import concurrent.futures, os, subprocess, sys
import azure_probe as az

WANT = """put: stored
put again: somebody else
head: 11 true
replace: true
replace the old one: somebody else
whole: hello Azure
piece: Azure of 11
piece from the end: 416 InvalidRange
read: hello Azure
read from 6: Azure
read the old one: 412 ConditionNotMet
read nothing: 404 BlobNotFound
read a void: 404 BlobNotFound
head of a void: missing
whole void: missing
read a void from 5: 404 BlobNotFound
piece of a void: 404 BlobNotFound
read an old void: 404 BlobNotFound
delete an old void: deleted
put over a void: stored
head of it: 5
put where a block is left: stored
put there again: somebody else
upload nothing: 0 true
replace it with nothing: 0 true
replace it: 4 true
put nothing where a block is left: stored
settle: done
settle: done
settle: done
list: [void/real, void/w], 10 bytes, 1 voids
list one level: 7 names from many/ to void/, 0 bytes, more than one page false
list new: [new/a b+c%é?#&.parquet], 11 bytes, 0 voids
list many: 5003 names from many/00000 to many/05002, 5003 bytes, more than one page true
delete the old one: 412 ConditionNotMet
delete: deleted
delete again: deleted
list new: [], 0 bytes, 0 voids
a wrong signature: 403
no container: 404 ContainerNotFound
""".splitlines()
# Azure documents 416. Azurite sends an empty part, which the client does not take.
EMULATOR = {"piece from the end: 416 InvalidRange": "piece from the end: 206 "}


def must(r, status):
    if r[0] != status: sys.exit(f"cannot prepare the store: {az.code(r)}")


def steps():
    must(az.call("PUT", "top", {}, b"", az.WHOLE), 201)
    must(az.call("PUT", "void/real", {}, b"whole", az.WHOLE), 201)
    for name in ("v", "w"): must(az.call("PUT", f"void/{name}", {}, b"-", {**az.WHOLE, "x-ms-meta-arcvoid": "1"}), 201)
    must(az.call("PUT", "open/k", {"comp": "block", "blockid": "QUJD"}, b"left"), 201)
    # Without a list of blocks, and with a block that somebody left open. Its id is as short as can be.
    large = b"".join(bytes([i]) * (8 << 20) for i in range(4)) + b"end"
    for name, data in (("large", large), ("empty", b"")):
        must(az.call("PUT", f"settle/{name}", {}, data, {**az.WHOLE, "x-ms-meta-own": "a"}), 201)
    for name in ("settle/large", "settle/empty", "settle/none", "open/empty"): must(az.call("PUT", name, {"comp": "block", "blockid": "QQ=="}, b"left"), 201)
    # More than fit into one answer.
    def fill(first):
        c = az.connect()
        try: return [az.call("PUT", f"many/{i:05}", {}, b"x", az.WHOLE, c) for i in range(first, 5003, 8)]
        finally: c.close()
    with concurrent.futures.ThreadPoolExecutor(8) as pool:
        for answers in pool.map(fill, range(8)):
            for r in answers: must(r, 201)
    env = {k: v for k, v in os.environ.items() if k.startswith("AZURE_STORAGE_")}
    r = subprocess.run([os.path.abspath(sys.argv[1])], env={**env, "CONTAINER": az.BOX}, capture_output=True, text=True, timeout=120)
    got = [next((want for want, other in EMULATOR.items() if az.AT.scheme == "http" and line == other), line) for line in r.stdout.splitlines()]
    for i in range(max(len(got), len(WANT))):
        g, w = (x[i] if i < len(x) else "nothing" for x in (got, WANT))
        print(("ok      " + g) if g == w else f"DIFFERS {g}\n   want {w}")
    print(r.stderr, end="")
    wrong = r.returncode != 0 or got != WANT
    for name, data, blocks in (("large", large, "5 committed, 0 open"), ("empty", b"", "0 committed, 0 open"), ("none", None, "404 BlobNotFound")):
        status, headers, body = az.call("GET", f"settle/{name}")
        good = (status == 404 if data is None else body == data and headers.get("x-ms-meta-own") == "a") and az.held(f"settle/{name}") == blocks
        print(f"{'ok      ' if good else 'DIFFERS '}settle/{name} afterwards: {status}, {len(body)} bytes, {az.held(f'settle/{name}')}")
        wrong |= not good
    return wrong


if __name__ == "__main__":
    sys.exit(az.own_container(steps))
