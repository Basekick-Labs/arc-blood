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
         10: "timestamp", 11: "interval", 12: "list", 13: "struct", 15: "fixed_binary", 17: "map", 18: "duration",
         19: "large_binary", 20: "large_utf8", 21: "large_list"}


def arrow_field(f):
    t, kind = f.table(3), TYPES.get(f.get(2, "B"), f"type {f.get(2, 'B')}")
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
    elif kind == "fixed_binary":
        out["width"] = t.get(0, "i")
    if f.pos(4) is not None:
        d = f.table(4)
        index = d.table(1)
        out["dictionary"] = {"id": d.get(0, "q"), "index": [index.get(0, "i"), bool(index.get(1, "B"))] if index else [32, True]}
    if f.metadata(6):
        out["metadata"] = f.metadata(6)
    if f.tables(5):
        out["children"] = [arrow_field(c) for c in f.tables(5)]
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


def arrow_columns(fields, batch, body, dictionaries):
    if batch.pos(3) is not None:            # no zstd in the standard library: sizes only
        codec = {0: "lz4", 1: "zstd"}[batch.table(3).get(0, "b")]
        buffers = batch.structs(2, "qq")
        if any(off % 8 or off + size > len(body) or 0 < size < 8 for off, size in buffers):
            raise ValueError("Arrow buffer is misaligned, outside the body or too short")
        magic = {"lz4": b"\x04\x22\x4d\x18", "zstd": b"\x28\xb5\x2f\xfd"}[codec]
        sizes = [struct.unpack_from("<q", body, off)[0] if size else 0 for off, size in buffers]
        for (off, _), size in zip(buffers, sizes):
            if size > 0 and body[off + 8:off + 12] != magic:
                raise ValueError(f"Arrow buffer is not {codec}")
        return {"codec": codec, "nodes": batch.structs(1, "qq"), "sizes": sizes}
    nodes, buffers = iter(batch.structs(1, "qq")), iter(batch.structs(2, "qq"))

    def buf():
        off, size = next(buffers)
        if off % 8 or off + size > len(body):
            raise ValueError("Arrow buffer is misaligned or outside the body")
        return body[off:off + size]

    def ints(data, bits, signed, n):
        return struct.unpack_from(f"<{n}" + {8: "b", 16: "h", 32: "i", 64: "q"}[bits].upper() if not signed
                                  else f"<{n}" + {8: "b", 16: "h", 32: "i", 64: "q"}[bits], data) if n else ()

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
        valid = buf()
        ok = [not valid or bool(valid[i >> 3] >> (i & 7) & 1) for i in range(n)]
        if ok.count(False) != nulls:
            raise ValueError(f"column {f['name']}: null count {nulls}, bitmap says {ok.count(False)}")
        if use_dictionary and "dictionary" in f:
            words = dictionaries[f["dictionary"]["id"]]
            values = [words[k] if o else None for o, k in zip(ok, ints(buf(), *f["dictionary"]["index"], n))]
        elif kind == "bool":
            data = buf()
            values = [bool(data[i >> 3] >> (i & 7) & 1) for i in range(n)]
        elif kind in ("utf8", "binary", "large_utf8", "large_binary"):
            offs, data = ints(buf(), 64 if "large" in kind else 32, True, n + 1), buf()
            values = pieces(data, offs)
            values = [v.decode() if "utf8" in kind else v.hex() for v in values]
        elif kind in ("list", "map", "large_list"):
            offs = ints(buf(), 64 if "large" in kind else 32, True, n + 1)
            child = column(f["children"][0])
            values = pieces(child, offs)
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
    return out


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
            field = next(f for f in out["fields"] if f.get("dictionary", {}).get("id") == ident)
            values = arrow_columns([{k: v for k, v in field.items() if k != "dictionary"}], words, body, {})[0]
            dictionaries[ident] = dictionaries.get(ident, []) + values if head.get(2, "B") else values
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
