#!/usr/bin/env python3
"""Asks an Azure storage account what docs/spec/storage.md needs to know and its documentation does not say.

    AZURE_STORAGE_ACCOUNT=name AZURE_STORAGE_KEY=key python3 -B scripts/azure_probe.py

It makes one container with a random name, works only in that one, and deletes it at the end. It stores a few bytes.
AZURE_STORAGE_ENDPOINT is for an emulator: http://127.0.0.1:10000/devstoreaccount1.
"""
import base64, email.utils, hashlib, hmac, http.client, os, re, secrets, signal, sys, urllib.parse

ACCOUNT, KEY = os.environ.get("AZURE_STORAGE_ACCOUNT", ""), os.environ.get("AZURE_STORAGE_KEY", "")
ENDPOINT = os.environ.get("AZURE_STORAGE_ENDPOINT") or f"https://{ACCOUNT}.blob.core.windows.net"
# Checked here, because an exception of a library could repeat them.
if not re.fullmatch("[a-z0-9]{3,24}", ACCOUNT): sys.exit("AZURE_STORAGE_ACCOUNT is not the name of an account")
if not re.fullmatch("[A-Za-z0-9+/]{4,}={0,2}", KEY) or len(KEY) % 4: sys.exit("AZURE_STORAGE_KEY is not base64")
if not re.fullmatch(r"https?://[A-Za-z0-9._-]+(:[0-9]{1,5})?(/[A-Za-z0-9._-]+)*/?", ENDPOINT): sys.exit("AZURE_STORAGE_ENDPOINT is not http:// or https:// with a host, and if needed a port and a path")
AT = urllib.parse.urlsplit(ENDPOINT)
BOX = "arc-probe-" + secrets.token_hex(8)
NEW, WHOLE = {"if-none-match": "*"}, {"x-ms-blob-type": "BlockBlob"}
unexpected = 0


def connect(): return (http.client.HTTPSConnection if AT.scheme == "https" else http.client.HTTPConnection)(AT.netloc, timeout=30)


def call(method, key="", query={}, body=b"", headers={}, kept=None):
    """Over a connection of its own, or over `kept`, which stays open."""
    path = AT.path.rstrip("/") + "/" + BOX + ("/" + urllib.parse.quote(key) if key else "")
    h = {**headers, "x-ms-date": email.utils.formatdate(usegmt=True), "x-ms-version": "2023-11-03"}
    places = ["", "", str(len(body)) if body else "", "", h.get("content-type", ""), "", "", h.get("if-match", ""), h.get("if-none-match", ""), "", ""]
    own = "".join(f"{k}:{h[k]}\n" for k in sorted((k for k in h if k.startswith("x-ms-")), key=lambda k: (k.replace("-", "").replace("_", "!"), k)))
    text = "\n".join([method, *places]) + "\n" + own + f"/{ACCOUNT}{path}" + "".join(f"\n{k}:{query[k]}" for k in sorted(query))
    h["authorization"] = f"SharedKey {ACCOUNT}:" + base64.b64encode(hmac.new(base64.b64decode(KEY), text.encode(), hashlib.sha256).digest()).decode()
    c = kept or connect()
    try:
        c.request(method, path + ("?" + urllib.parse.urlencode(query) if query else ""), body, {**h, "content-length": str(len(body))})
        r = c.getresponse()
        return r.status, {k.lower(): v for k, v in r.getheaders()}, r.read()
    except (OSError, UnicodeError, http.client.HTTPException) as e:
        # As an answer, so that the other questions are still asked.
        return f"no answer ({type(e).__name__})", {}, b""
    finally:
        if not kept: c.close()


def code(r): return f"{r[0]} {r[1].get('x-ms-error-code', '')}".strip()
def block_id(n, digits=8): return base64.b64encode(f"{n:0{digits}}".encode()).decode()
def block(key, n, data=b"abc"): return code(call("PUT", key, {"comp": "block", "blockid": block_id(n)}, data))


def commit(key, blocks, headers={}, kind="Uncommitted"):
    names = "".join(f"<{kind}>{block_id(n)}</{kind}>" for n in blocks)
    return call("PUT", key, {"comp": "blocklist"}, f'<?xml version="1.0" encoding="utf-8"?><BlockList>{names}</BlockList>'.encode(), headers)


def held(key):
    """How many blocks are committed and open."""
    r = call("GET", key, {"comp": "blocklist", "blocklisttype": "all"})
    if r[0] != 200: return code(r)
    part = lambda n: len(re.findall(b"<Name>", (re.search(b"<" + n + b">(.*?)</" + n + b">", r[2], re.S) or [b"", b""])[1]))
    return f"{part(b'CommittedBlocks')} committed, {part(b'UncommittedBlocks')} open"


def fenced(key, late):
    """Stores the fence, deletes it, and then tries the late commit."""
    say("fence: block", block(key, 7, b"-"), "201")
    made = commit(key, [7], {**NEW, "x-ms-meta-void": "1"})
    say("fence: commit", code(made), "201")
    say("fence: delete", code(call("DELETE", key, {}, b"", {"if-match": made[1].get("etag", "none")})), "202")
    say("late commit after the fence", code(commit(key, late, NEW)), "400 InvalidBlockList")
    say("HEAD", code(call("HEAD", key)), "404 BlobNotFound")


def late_after_delete(key, whole):
    """Only to know it: the port does not rely on the answer."""
    if whole: call("PUT", key, {}, b"whole", WHOLE)
    before = block(key, 1), code(call("DELETE", key))
    return code(commit(key, [1], NEW)) if before == ("201", "202") else f"not asked, because of {before}"


def say(what, got, want=None):
    global unexpected
    bad = want is not None and got not in (want if isinstance(want, tuple) else (want,))
    unexpected += bad
    print(("DIFFERS " if bad else "        ") + f"{what}: {got}" + (f" (the port expects {want})" if bad else ""), flush=True)


def probe():
    print("A key that is not there, with an open block")
    say("block", block("a", 1), "201")
    say("HEAD", code(call("HEAD", "a")), "404 BlobNotFound")
    say("GET", code(call("GET", "a")), "404 BlobNotFound")
    say("Put Blob, if absent", code(call("PUT", "a2", {}, b"", {**WHOLE, **NEW})), "201")
    say("block of another key", block("a3", 1), "201")
    say("Put Blob on it, if absent", code(call("PUT", "a3", {}, b"", {**WHOLE, **NEW})))
    print("The fence: only a block of its own, if absent")
    say("block", block("a", 7, b"-"), "201")
    fence = commit("a", [7], {**NEW, "x-ms-meta-void": "1"})
    say("commit", code(fence), "201")
    say("blocks", held("a"), "1 committed, 0 open")
    say("late commit, if absent", code(commit("a", [1], NEW)), ("409 BlobAlreadyExists", "412 ConditionNotMet"))
    say("delete of that object", code(call("DELETE", "a", {}, b"", {"if-match": fence[1].get("etag", "none")})), "202")
    say("late commit after that", code(commit("a", [1], NEW)), "400 InvalidBlockList")
    say("late fence after that", code(commit("a", [7], NEW)), "400 InvalidBlockList")
    say("HEAD", code(call("HEAD", "a")), "404 BlobNotFound")
    print("The same when the commit was first")
    block("b", 1)
    done = commit("b", [1], {**NEW, "x-ms-meta-mark": "m"})
    say("commit", code(done), "201")
    say("the same commit again", code(commit("b", [1], {**NEW, "x-ms-meta-mark": "m"})), ("409 BlobAlreadyExists", "412 ConditionNotMet"))
    block("b", 7, b"-")
    say("fence", code(commit("b", [7], NEW)), ("409 BlobAlreadyExists", "412 ConditionNotMet"))
    say("content", call("GET", "b")[2], b"abc")
    print("A key that is there, with an open block")
    say("block", block("b", 9, b"late"), "201")
    say("a block with an id of another length", code(call("PUT", "b", {"comp": "block", "blockid": block_id(3, 16)}, b"x")), "400 InvalidBlobOrBlock")
    again = commit("b", [1], {"if-match": done[1].get("etag", "none"), "x-ms-meta-mark": "m"}, "Committed")
    say("its own list again", code(again), "201")
    say("blocks", held("b"), "1 committed, 0 open")
    say("content", call("GET", "b")[2], b"abc")
    say("mark", call("HEAD", "b")[1].get("x-ms-meta-mark"), "m")
    say("commit with the old version", code(commit("b", [1], {"if-match": done[1].get("etag", "none")}, "Committed")), "412 ConditionNotMet")
    say("block", block("b", 8, b"late"), "201")
    say("delete", code(call("DELETE", "b")), "202")
    print("  Whatever a late commit could do now, the fence ends it, also when no block is listed")
    say("blocks", held("b"))
    fenced("b", [8])
    say("late commit when nothing ended it", late_after_delete("h", whole=True))
    print("An object of one Put Blob")
    call("PUT", "c", {}, b"whole", WHOLE)
    say("block", block("c", 1), "201")
    say("blocks", held("c"), "0 committed, 1 open")
    say("Put Blob again", code(call("PUT", "c", {}, b"whole", WHOLE)), "201")
    say("blocks", held("c"))
    call("PUT", "e", {}, b"whole", WHOLE)
    block("e", 1)
    say("a block, and then its content as blocks", block("e", 2, b"whole"), "201")
    say("commit", code(commit("e", [2], {"if-match": call("HEAD", "e")[1].get("etag", "none")})), "201")
    say("blocks", held("e"), "1 committed, 0 open")
    print("Empty objects")
    say("block of 0 bytes", block("f", 1, b""))
    say("empty list, if absent", code(commit("g", [], NEW)))
    block("g2", 1, b"-")
    void = commit("g2", [1], {**NEW, "x-ms-meta-void": "1"})[1].get("etag", "none")
    say("empty list in place of another object", code(commit("g2", [], {"if-match": void})), "201")
    say("the same once more", code(commit("g2", [], {"if-match": void})), "412 ConditionNotMet")
    say("blocks", held("g2"), "0 committed, 0 open")
    say("content", call("GET", "g2")[2], b"")
    print("What an earlier refusal says about a later copy of the request")
    old = call("PUT", "l", {}, b"old", WHOLE)[1].get("etag", "none")
    block("l", 1)
    lease = call("PUT", "l", {"comp": "lease"}, b"", {"x-ms-lease-action": "acquire", "x-ms-lease-duration": "-1"})[1].get("x-ms-lease-id", "none")
    say("commit under a lease", code(commit("l", [1], {"if-match": old})), "412 LeaseIdMissing")
    say("release", code(call("PUT", "l", {"comp": "lease"}, b"", {"x-ms-lease-action": "release", "x-ms-lease-id": lease})), "200")
    say("the same commit again", code(commit("l", [1], {"if-match": old})))
    block("m", 1, b"-")
    void = commit("m", [1], {**NEW, "x-ms-meta-void": "1"})[1].get("etag", "none")
    say("Put Blob over a mark object", code(call("PUT", "m", {}, b"whole", {**WHOLE, "if-match": void})), "201")
    block("n", 1)
    commit("n", [1], NEW)
    say("a block with another length than the committed ones", code(call("PUT", "n", {"comp": "block", "blockid": block_id(3, 16)}, b"x")))
    print("Reading and listing")
    say("from the end on", code(call("GET", "c", {}, b"", {"x-ms-range": "bytes=5-"})))
    say("with another version", code(call("GET", "c", {}, b"", {"if-match": '"0x1"'})), "412 ConditionNotMet")
    block("open", 1)
    def names(q):
        r = call("GET", "", {"restype": "container", "comp": "list", **q})
        return re.findall(b"<Name>(.*?)</Name>", r[2]) if r[0] == 200 else code(r)

    say("a listing has the key with only an open block", (b"c" in n, b"open" in n) if isinstance(n := names({}), list) else n, ((True, False),))
    say("one that asks for them", b"open" in n if isinstance(n := names({"include": "uncommittedblobs"}), list) else n, True)
    say("delete of it", code(call("DELETE", "open")))
    say("blocks", held("open"))
    fenced("open", [1])
    say("late commit when nothing ended it", late_after_delete("i", whole=False))
    say("a name with other characters", code(call("PUT", "d/a b+c%é?#.parquet", {}, b"x", WHOLE)), "201")


def account():
    """A hierarchical namespace is refused, because its directories are listed as objects."""
    r = call("HEAD", "", {"restype": "account", "comp": "properties"})
    say("kind", f"{code(r)} {r[1].get('x-ms-sku-name')} {r[1].get('x-ms-account-kind')}, hierarchical namespace {r[1].get('x-ms-is-hns-enabled')}")


def own_container(work):
    """Runs `work` with a container that is made for it and deleted afterwards. True when something was wrong."""
    for s in (signal.SIGTERM, signal.SIGHUP): signal.signal(s, lambda *_: sys.exit("stopped"))
    print(f"container {BOX}", flush=True)
    made, gone, wrong = "not asked", "", True
    try:
        # Without an answer it can be there all the same, so it is deleted then too.
        made = code(call("PUT", "", {"restype": "container"}))
        if made == "201": wrong = work()
    finally:
        for s in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP): signal.signal(s, signal.SIG_IGN)
        # A refusal means that nothing was made, or that the name is taken: by somebody, or by a request that was repeated.
        refused = made.startswith("4")
        gone = "not asked" if refused else code(call("DELETE", "", {"restype": "container"}))
        print(f"container made: {made}, deleted: {gone}")
        if gone != "202" and (not refused or made[:3] in ("408", "409")): print(f"look for {BOX} in the account and delete it by hand if it is there")
    return wrong or made != "201" or gone != "202"


def main():
    def ask():
        account()
        probe()
        print(f"{unexpected} answers differ from what the port expects")
        return unexpected > 0
    sys.exit(own_container(ask))


if __name__ == "__main__":
    main()
