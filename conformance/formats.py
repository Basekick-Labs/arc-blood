"""MessagePack and Arrow IPC for the harness, standard library only."""
import base64, json, math, struct


# ----------------------------------------------------------------- MessagePack

def mp_spans(b):
    """Decode one MessagePack value. Returns it as JSON data, and the span of
    every scalar as (path, start, end, value)."""
    spans = []
    ints = {0xcc: ">B", 0xcd: ">H", 0xce: ">I", 0xcf: ">Q", 0xd0: ">b", 0xd1: ">h", 0xd2: ">i", 0xd3: ">q"}
    sizes = {0xc4: 1, 0xc5: 2, 0xc6: 4, 0xd9: 1, 0xda: 2, 0xdb: 4, 0xdc: 2, 0xdd: 4, 0xde: 2, 0xdf: 4, 0xc7: 1, 0xc8: 2, 0xc9: 4}

    def take(i, n):
        if i + n > len(b):
            raise ValueError("MessagePack value is cut short")
        return b[i:i + n]

    def value(i, path):
        start, t = i, take(i, 1)[0]
        i, n = i + 1, None
        if t in sizes:
            n = int.from_bytes(take(i, sizes[t]), "big")
            i += sizes[t]
        if 0x90 <= t <= 0x9f or t in (0xdc, 0xdd):
            out = []
            for k in range(t & 15 if n is None else n):
                v, i = value(i, path + (str(k),))
                out.append(v)
            return out, i
        if 0x80 <= t <= 0x8f or t in (0xde, 0xdf):
            out = {}
            for _ in range(t & 15 if n is None else n):
                key, i = value(i, None)
                if not isinstance(key, str) or key in out:
                    raise ValueError(f"bad or repeated map key {key!r}")
                out[key], i = value(i, None if path is None else path + (key,))
            return out, i
        if t < 0x80 or t >= 0xe0:
            v = t if t < 0x80 else t - 256
        elif t in (0xc0, 0xc2, 0xc3):
            v = {0xc0: None, 0xc2: False, 0xc3: True}[t]
        elif t in ints:
            size = struct.calcsize(ints[t])
            v, i = struct.unpack(ints[t], take(i, size))[0], i + size
        elif t in (0xca, 0xcb):
            size = 4 if t == 0xca else 8
            v, i = struct.unpack(">f" if t == 0xca else ">d", take(i, size))[0], i + size
            if not math.isfinite(v):
                v = {"$float": str(v)}
        elif 0xa0 <= t <= 0xbf or t in (0xd9, 0xda, 0xdb):
            n = t & 31 if n is None else n
            v, i = take(i, n).decode(), i + n
        elif t in (0xc4, 0xc5, 0xc6):
            v, i = {"$bin": take(i, n).hex()}, i + n
        elif t in (0xc7, 0xc8, 0xc9) or 0xd4 <= t <= 0xd8:
            n = 1 << (t - 0xd4) if n is None else n
            v, i = {"$ext": struct.unpack(">b", take(i, 1))[0], "data": take(i + 1, n).hex()}, i + 1 + n
        else:
            raise ValueError(f"unused MessagePack type byte {t:#x}")
        if path is not None:
            spans.append((path, start, i, v))
        return v, i

    v, end = value(0, ())
    if end != len(b):
        raise ValueError(f"{len(b) - end} bytes after the MessagePack value")
    return v, spans


def mp_encode(v):
    if v is None: return b"\xc0"
    if v is True: return b"\xc3"
    if v is False: return b"\xc2"
    if isinstance(v, int):
        if 0 <= v < 128: return struct.pack("B", v)
        if -32 <= v < 0: return struct.pack("b", v)
        if v >= 0:
            for lim, tag, f in ((1 << 8, b"\xcc", ">B"), (1 << 16, b"\xcd", ">H"),
                                (1 << 32, b"\xce", ">I"), (1 << 64, b"\xcf", ">Q")):
                if v < lim: return tag + struct.pack(f, v)
        for lim, tag, f in ((1 << 7, b"\xd0", ">b"), (1 << 15, b"\xd1", ">h"),
                            (1 << 31, b"\xd2", ">i"), (1 << 63, b"\xd3", ">q")):
            if -lim <= v: return tag + struct.pack(f, v)
    if isinstance(v, float): return b"\xcb" + struct.pack(">d", v)
    if isinstance(v, str):
        b = v.encode()
        n = len(b)
        head = (bytes([0xa0 | n]) if n < 32 else b"\xd9" + struct.pack(">B", n) if n < 256
                else b"\xda" + struct.pack(">H", n) if n < 65536 else b"\xdb" + struct.pack(">I", n))
        return head + b
    if isinstance(v, list):
        n = len(v)
        head = bytes([0x90 | n]) if n < 16 else b"\xdc" + struct.pack(">H", n) if n < 65536 else b"\xdd" + struct.pack(">I", n)
        return head + b"".join(map(mp_encode, v))
    if isinstance(v, dict):
        if set(v) == {"$bin"}:                      # {"$bin": "00ff"} -> msgpack bin
            b = bytes.fromhex(v["$bin"])
            return b"\xc4" + struct.pack(">B", len(b)) + b
        n = len(v)
        head = bytes([0x80 | n]) if n < 16 else b"\xde" + struct.pack(">H", n)
        return head + b"".join(mp_encode(k) + mp_encode(x) for k, x in v.items())
    raise ValueError(f"cannot encode {v!r}")


# ------------------------------------------------------------------- Arrow IPC

class Table:
    """A FlatBuffers table. It checks what the FlatBuffers verifier of other
    readers checks: they refuse a message that is laid out wrongly."""

    def __init__(self, b, at):
        self.b, self.at = b, at
        self.vt = at - self.u("i", at)
        self.slots, self.size = self.u("H", self.vt), self.u("H", self.vt + 2)
        if self.slots < 4 or self.slots % 2 or self.size < 4 or self.vt + self.slots > len(b) or at + self.size > len(b):
            raise ValueError("bad FlatBuffers table")

    def u(self, f, at):
        size = struct.calcsize("<" + f)
        if at < 0 or at + size > len(self.b):
            raise ValueError("FlatBuffers offset outside the message")
        if at % size:
            raise ValueError("misaligned FlatBuffers value")
        return struct.unpack_from("<" + f, self.b, at)[0]

    def pos(self, n, size=1):
        off = self.u("H", self.vt + 4 + 2 * n) if 4 + 2 * n < self.slots else 0
        if off and (off < 4 or off + size > self.size):
            raise ValueError("FlatBuffers field outside its table")
        return self.at + off if off else None

    def get(self, n, f, default=0):
        p = self.pos(n, struct.calcsize("<" + f))
        return default if p is None else self.u(f, p)

    def ref(self, n):
        p = self.pos(n, 4)
        if p is not None and not self.u("I", p):
            raise ValueError("FlatBuffers offset is zero")
        return None if p is None else p + self.u("I", p)

    def table(self, n):
        p = self.ref(n)
        return None if p is None else Table(self.b, p)

    def count(self, p, size):
        n = self.u("I", p)
        if p + 4 + n * size > len(self.b):
            raise ValueError("FlatBuffers vector is longer than its message")
        if n and (p + 4) % min(size, 8):
            raise ValueError("misaligned FlatBuffers vector")
        return n

    def text(self, n):
        p = self.ref(n)
        if p is None:
            return None
        end = p + 4 + self.count(p, 1)
        if self.b[end:end + 1] != b"\0":
            raise ValueError("FlatBuffers string without its final zero")
        return self.b[p + 4:end].decode()

    def tables(self, n):
        p = self.ref(n)
        return [] if p is None else [Table(self.b, q + self.u("I", q)) for q in range(p + 4, p + 4 + 4 * self.count(p, 4), 4)]

    def structs(self, n, f):
        p = self.ref(n)
        size = struct.calcsize("<" + f)
        return [] if p is None else [struct.unpack_from("<" + f, self.b, p + 4 + size * i) for i in range(self.count(p, size))]

    def metadata(self, n):
        return [[t.text(0), t.text(1)] for t in self.tables(n)]


MAX_ROWS = 1 << 20       # a wrong count must fail, not run for minutes
TYPES = {1: "null", 2: "int", 3: "float", 4: "binary", 5: "utf8", 6: "bool", 7: "decimal", 8: "date", 9: "time",
         10: "timestamp", 11: "interval", 12: "list", 13: "struct", 14: "union", 16: "fixed_list", 15: "fixed_binary", 17: "map", 18: "duration",
         19: "large_binary", 20: "large_utf8", 21: "large_list"}


def arrow_field(f, depth=0):
    t, kind = f.table(3), TYPES.get(f.get(2, "B"))
    if kind is None or t is None or depth > 8:
        raise ValueError(f"field {f.text(0)!r}: type {f.get(2, 'B')} is unknown to the harness, absent or nested too deeply")
    out = {"name": f.text(0), "nullable": bool(f.get(1, "B")), "type": kind}
    if kind == "int":
        out["int"] = [t.get(0, "i"), bool(t.get(1, "B"))]
    elif kind == "decimal":
        out["decimal"] = [t.get(0, "i"), t.get(1, "i"), t.get(2, "i", 128)]
    elif kind in ("float", "date", "interval", "duration"):
        out["unit"] = t.get(0, "h", 1 if kind in ("date", "duration") else 0)
    elif kind == "time":
        out["unit"], out["bits"] = t.get(0, "h", 1), t.get(1, "i", 32)
    elif kind == "timestamp":
        out["unit"], out["zone"] = t.get(0, "h"), t.text(1)
    elif kind == "map":
        out["sorted"] = bool(t.get(0, "B"))
    elif kind in ("fixed_binary", "fixed_list"):
        out["width"] = t.get(0, "i")
    elif kind == "union":
        out["dense"], out["codes"] = bool(t.get(0, "h")), [c for c, in t.structs(1, "i")]
    if f.pos(4) is not None:
        d = f.table(4)
        index = d.table(1)
        out["dictionary"] = {"id": d.get(0, "q"), "index": [index.get(0, "i"), bool(index.get(1, "B"))] if index else [32, True],
                             "ordered": bool(d.get(2, "B"))}
    if f.metadata(6):
        out["metadata"] = f.metadata(6)
    if f.tables(5):
        out["children"] = [arrow_field(c, depth + 1) for c in f.tables(5)]
    return out


def arrow_messages(b):
    """Yield (header type, header table, body, version); ends at the end marker."""
    at = 0
    while True:
        if at + 8 > len(b) or b[at:at + 4] != b"\xff\xff\xff\xff":
            raise ValueError(f"no Arrow message or end marker at byte {at}")
        size = struct.unpack_from("<i", b, at + 4)[0]
        at += 8
        if size == 0:
            if at != len(b):
                raise ValueError("bytes after the Arrow end marker")
            return
        if size < 0 or at + size > len(b):
            raise ValueError("Arrow message is cut short")
        head = b[at:at + size]          # offsets count from here
        m = Table(head, struct.unpack_from("<I", head)[0])
        if m.pos(4, 4) is not None and m.metadata(4):
            raise ValueError("Arrow message with custom metadata")
        body = m.get(3, "q")
        if size % 8 or body % 8 or body < 0 or at + size + body > len(b):
            raise ValueError("Arrow message is misaligned or cut short")
        yield m.get(1, "B"), m.table(2), b[at + size:at + size + body], m.get(0, "h")
        at += size + body


def xxh32(b):
    p1, p2, p3, p4, p5, m = 2654435761, 2246822519, 3266489917, 668265263, 374761393, 0xFFFFFFFF
    rot = lambda x, r: (x << r | x >> 32 - r) & m
    at, h = 0, p5
    if len(b) >= 16:
        v = [(p1 + p2) & m, p2, 0, -p1 & m]
        while at + 16 <= len(b):
            v = [rot((x + w * p2) & m, 13) * p1 & m for x, w in zip(v, struct.unpack_from("<4I", b, at))]
            at += 16
        h = sum(rot(x, r) for x, r in zip(v, (1, 7, 12, 18)))
    h = (h + len(b)) & m
    while at + 4 <= len(b):
        h, at = rot((h + struct.unpack_from("<I", b, at)[0] * p3) & m, 17) * p4 & m, at + 4
    for c in b[at:]:
        h = rot((h + c * p5) & m, 11) * p1 & m
    h = (h ^ h >> 15) * p2 & m
    h = (h ^ h >> 13) * p3 & m
    return h ^ h >> 16


def lz4_frame(b, size):
    """One LZ4 frame that holds exactly size bytes, its checksums included."""
    if not 0 <= size <= 1 << 26:
        raise ValueError(f"LZ4 length {size}")
    if b[:4] != b"\x04\x22\x4d\x18" or b[4] >> 6 != 1 or b[4] & 1:
        raise ValueError("not an LZ4 frame")
    flags, at, out = b[4], 6, bytearray()
    if flags & 8:
        if struct.unpack_from("<Q", b, at)[0] != size:
            raise ValueError("LZ4 frame declares another length")
        at += 8
    if b[at] != xxh32(b[4:at]) >> 8 & 255:
        raise ValueError("LZ4 header checksum")
    at += 1
    while True:
        n = struct.unpack_from("<I", b, at)[0]
        at += 4
        if not n:
            break
        raw, n = n >> 31, n & 0x7FFFFFFF
        block, at = b[at:at + n], at + n
        if len(block) != n:
            raise ValueError("LZ4 block is cut short")
        if flags & 16:
            if struct.unpack_from("<I", b, at)[0] != xxh32(block):
                raise ValueError("LZ4 block checksum")
            at += 4
        if raw:
            out += block
        else:
            lz4_block(block, out, size, 0 if not flags & 32 else len(out))
        if len(out) > size:
            raise ValueError("LZ4 frame is longer than it says")
    if flags & 4:
        if struct.unpack_from("<I", b, at)[0] != xxh32(bytes(out)):
            raise ValueError("LZ4 content checksum")
        at += 4
    if at != len(b) or len(out) != size:
        raise ValueError("LZ4 frame has another length than it says")
    return bytes(out)


def lz4_block(b, out, limit, first):
    at = 0

    def length(n):
        nonlocal at
        while n >= 15:
            c = b[at]
            at, n = at + 1, n + c
            if c != 255:
                break
        return n

    while True:
        token = b[at]
        at += 1
        n = length(token >> 4)
        if at + n > len(b):
            raise ValueError("LZ4 literals are cut short")
        out += b[at:at + n]
        at += n
        if at == len(b):
            return
        back = struct.unpack_from("<H", b, at)[0]
        at += 2
        n = length(token & 15) + 4
        if not 0 < back <= len(out) - first or len(out) + n > limit:
            raise ValueError("bad LZ4 match")
        for _ in range(n):
            out.append(out[-back])


def arrow_columns(fields, batch, body, dictionaries):
    codec, spans = None, batch.structs(2, "qq")
    if any(off % 8 or off < 0 or size < 0 or off + size > len(body) for off, size in spans):
        raise ValueError("Arrow buffer is misaligned or outside the body")
    parts = [body[off:off + size] for off, size in spans]
    if batch.pos(3) is not None:
        codec = {0: "lz4", 1: "zstd"}[batch.table(3).get(0, "b")]
        if batch.table(3).get(1, "b") or batch.pos(4) is not None and batch.count(batch.ref(4), 8):
            raise ValueError("Arrow compression method or buffer counts of a later version")
        if any(0 < len(p) < 8 for p in parts):
            raise ValueError("compressed Arrow buffer without its length")
        sizes = [struct.unpack_from("<q", p)[0] if p else 0 for p in parts]
        if codec == "zstd":                 # not in the standard library: sizes only
            if any(size > 0 and p[8:12] != b"\x28\xb5\x2f\xfd" for p, size in zip(parts, sizes)):
                raise ValueError("Arrow buffer is not zstd")
            nodes = batch.structs(1, "qq")
            if fields and (not nodes or nodes[0][0] != batch.get(0, "q")):
                raise ValueError("Arrow column length differs from the batch length")
            return {"codec": codec, "nodes": nodes, "sizes": sizes}
        parts = [p[8:] if size == -1 else lz4_frame(p[8:], size) if p else p for p, size in zip(parts, sizes)]
    nodes, buffers = iter(batch.structs(1, "qq")), iter(parts)

    def buf():
        return next(buffers)

    def ints(data, bits, signed, n):
        return struct.unpack_from(f"<{n}" + {8: "b", 16: "h", 32: "i", 64: "q"}[bits].upper() if not signed
                                  else f"<{n}" + {8: "b", 16: "h", 32: "i", 64: "q"}[bits], data) if n else ()

    def offsets(kind, n):                   # none at all is fine for no values
        data = buf()
        return ints(data, 64 if "large" in kind else 32, True, n + 1) if data or n else ()

    def pieces(data, offs):
        if offs and (offs[0] < 0 or offs[-1] > len(data) or any(a > z for a, z in zip(offs, offs[1:]))):
            raise ValueError("Arrow offsets are not in order or point outside the data")
        return [data[a:z] for a, z in zip(offs, offs[1:])]

    def column(f, use_dictionary=True):
        n, nulls = next(nodes)
        if not 0 <= n <= MAX_ROWS:
            raise ValueError(f"column {f['name']}: {n} values")
        kind = f["type"]
        if kind == "null" and "dictionary" not in f:
            return [None] * n
        if kind == "union":                 # no bitmap of its own
            if f["dense"] or nulls:
                raise ValueError(f"column {f['name']}: a dense union or one with NULLs of its own")
            codes, members = ints(buf(), 8, True, n), [column(c) for c in f["children"]]
            if any(len(m) != n for m in members) or len(members) != len(f["codes"]):
                raise ValueError("Arrow union members differ in length or number")
            for code, m, c in zip(f["codes"], members, f["children"]):
                if c["type"] != "union" and any(v is not None and code != now for v, now in zip(m, codes)):
                    raise ValueError("a value in an Arrow union member that is not the one of its row")
            return [[c, members[f["codes"].index(c)][i]] for i, c in enumerate(codes)]
        valid = buf()
        ok = [not valid or bool(valid[i >> 3] >> (i & 7) & 1) for i in range(n)]
        if ok.count(False) != nulls:
            raise ValueError(f"column {f['name']}: null count {nulls}, bitmap says {ok.count(False)}")
        if use_dictionary and "dictionary" in f:
            words = dictionaries[f["dictionary"]["id"]]
            index = ints(buf(), *f["dictionary"]["index"], n)
            if any(o and not 0 <= k < len(words) for o, k in zip(ok, index)):
                raise ValueError(f"column {f['name']}: index outside the dictionary")
            values = [words[k] if o else None for o, k in zip(ok, index)]
        elif kind == "bool":
            data = buf()
            values = [bool(data[i >> 3] >> (i & 7) & 1) for i in range(n)]
        elif kind in ("utf8", "binary", "large_utf8", "large_binary"):
            offs, data = offsets(kind, n), buf()
            values = [(v.decode() if "utf8" in kind else v.hex()) if o else None for v, o in zip(pieces(data, offs), ok)]
        elif kind in ("list", "map", "large_list"):
            offs = offsets(kind, n)
            child = column(f["children"][0])
            values = pieces(child, offs)
        elif kind == "fixed_list":
            child, width = column(f["children"][0]), f["width"]
            if len(child) != n * width:
                raise ValueError("Arrow fixed-size list with another number of values")
            values = [child[i * width:(i + 1) * width] for i in range(n)]
        elif kind == "struct":
            children = [column(c) for c in f["children"]]
            if any(len(c) != n for c in children):
                raise ValueError("Arrow struct members differ in length")
            values = [list(row) for row in zip(*children)] if n else []
        elif kind == "float":
            values = [v if math.isfinite(v) else str(v) for v in struct.unpack_from(f"<{n}" + "efd"[f["unit"]], buf())]
        elif kind in ("decimal", "fixed_binary") or (kind == "interval" and f["unit"]):
            data = buf()
            size = f["decimal"][2] // 8 if kind == "decimal" else f["width"] if kind == "fixed_binary" else {1: 8, 2: 16}[f["unit"]]
            values = [data[i * size:(i + 1) * size] for i in range(n)]
            values = [int.from_bytes(v, "little", signed=True) if kind == "decimal" else v.hex() for v in values]
        else:
            bits, signed = {"int": lambda: f["int"], "date": lambda: (64 if f["unit"] else 32, True), "time": lambda: (f["bits"], True),
                            "interval": lambda: (32, True)}.get(kind, lambda: (64, True))()
            values = list(ints(buf(), bits, signed, n))
        return [v if o else None for v, o in zip(values, ok)]

    out = [column(f) for f in fields]
    if next(nodes, None) or next(buffers, None):
        raise ValueError("unused Arrow nodes or buffers")
    if any(len(c) != batch.get(0, "q") for c in out):
        raise ValueError("Arrow column length differs from the batch length")
    return out if codec is None else {"codec": codec, "values": out}


def every_field(fields):
    """The fields and those inside of them."""
    for f in fields:
        yield f
        yield from every_field(f.get("children", []))


def arrow_stream(b):
    """An Arrow IPC stream as JSON data: fields, and each batch's columns."""
    out, dictionaries = None, {}
    for kind, head, body, version in arrow_messages(b):
        if out and version != out["version"]:
            raise ValueError("Arrow messages with different versions")
        if kind == 1 and out is None:
            if head.get(0, "h"):
                raise ValueError("Arrow stream is big-endian")
            out = {"version": version, "fields": [arrow_field(f) for f in head.tables(1)], "batches": []}
            if head.metadata(2):
                out["metadata"] = head.metadata(2)
        elif kind == 2 and out:
            ident, words = head.get(0, "q"), head.table(1)
            field = next((f for f in every_field(out["fields"]) if f.get("dictionary", {}).get("id") == ident), None)
            if field is None:
                raise ValueError(f"dictionary {ident} belongs to no column")
            values = arrow_columns([{k: v for k, v in field.items() if k != "dictionary"}], words, body, {})
            delta = bool(head.get(2, "B"))
            out["batches"].append({"dictionary": ident, "delta": delta, "words": values})
            values = values.get("values", [[]]) if isinstance(values, dict) else values
            dictionaries[ident] = dictionaries.get(ident, []) + values[0] if delta else values[0]
        elif kind == 3 and out:
            out["batches"].append({"rows": head.get(0, "q"), "columns": arrow_columns(out["fields"], head, body, dictionaries)})
        else:
            raise ValueError(f"unexpected Arrow message type {kind}")
    if out is None:
        raise ValueError("Arrow stream has no schema")
    return out


def arrow_schema(b64):
    """The fields inside Parquet's ARROW:schema value."""
    b = base64.b64decode(b64, validate=True)
    at = 8 if b[:4] == b"\xff\xff\xff\xff" else 4
    b = b[at:]
    m = Table(b, struct.unpack_from("<I", b)[0])
    return [arrow_field(f) for f in m.table(2).tables(1)]


def compact(v):
    return json.dumps(v, ensure_ascii=False, separators=(",", ":"))
