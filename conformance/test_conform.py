#!/usr/bin/env python3
"""Tests of the harness itself: it must notice differences, not only pass.

Needs no server and no DuckDB: it damages the recorded answers and checks that
each damage is reported. Run: python3 test_conform.py
"""
import argparse, contextlib, copy, datetime, email.utils, gzip, io, json, re, shutil, socket, sqlite3, struct, tempfile, threading, time, unittest, unittest.mock
from pathlib import Path

import conform as c
import formats as f
import prom

def recorded_steps(doc):
    """Its steps; those of all phases for a swap case."""
    return doc["steps"] if "steps" in doc else [s for phase in doc["phases"].values() for s in phase["steps"]]


GOLDEN = sorted((Path(__file__).parent / "golden").glob("*/*.json"))


def now(offset=0, fmt="%Y-%m-%dT%H:%M:%S"):
    return (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=offset)).strftime(fmt)


class Normalise(unittest.TestCase):
    def norm(self, text, **rules):
        return c.normalise_json(text, rules)

    def test_masks_only_the_value(self):
        self.assertEqual(self.norm('{"b": 1.50,"uptime_sec":0.5 ,"a":"\\u003c"}'),
                         '{"b": 1.50,"uptime_sec":"<uptime>" ,"a":"\\u003c"}')

    def test_wrong_form_stays(self):
        for v in (f'"{now()}.123Z"', f'"{now()}+00:00"', f'"{now(-7200)}Z"', f'"{now(19800)}Z"', "5", "null", '""',
                  '"\\u0032' + now()[1:] + 'Z"', f'"{now()[:11]}25:00:00Z"'):
            text = f'{{"time":{v}}}'
            self.assertEqual(self.norm(text), text)
        self.assertEqual(self.norm(f'{{"time":"{now()}Z"}}'), '{"time":"<now_s>"}')

    def test_number_is_not_a_string_or_negative(self):
        for v in ('"1"', "-1", "true", "null", "Infinity", "1e1", "1.50", "0", "99999"):
            text = f'{{"uptime_sec":{v}}}'
            self.assertEqual(self.norm(text), text)

    def test_duration(self):
        for v, ok in (("177.909583ms", 1), ("1.5s", 1), ("2m3.25s", 1), ("812µs", 1), ("99999999ms", 0), ("1.50s", 0), ("75s", 0),
                      ("0:00:01", 0), ("1.5", 0), ("3h0m0s", 0)):
            self.assertEqual("<go_duration>" in self.norm(json.dumps({"uptime": v}, ensure_ascii=False)), bool(ok), v)

    def test_milliseconds_are_whole(self):
        for v, ok in (("3", 1), ("0", 1), ("3.5", 0), ("3.0", 0), ("99999999", 0)):
            self.assertEqual("<ms>" in self.norm(f'{{"execution_time_ms":{v}}}'), bool(ok), v)

    def test_file_size(self):
        clock = c.Clock(sizes={719})
        for v, ok in ((719 / 1048576, 1), (720 / 1048576, 0), (777777, 0)):
            self.assertEqual("<file_mb>" in c.normalise_json(json.dumps({"m": v}), {"m": "file_mb"}, clock), bool(ok))

    def test_stored_times_are_exact(self):
        text = f'{{"created_at":"{now(-5)}Z"}}'
        self.assertEqual(c.normalise_json(text, {}, c.Clock(since=time.time() - 2)), text)
        old = '{"created_at":"2020-01-02T03:04:05Z"}'
        self.assertEqual(c.normalise_json(old, {}), old)
        self.assertIn("<now_s>", c.normalise_json(old, {}, c.Clock([1577934245])))

    def test_local_time_is_a_different_form(self):
        zone = f'{{"created_at":"{now(19800)}.5{c.ZONE_OFFSET}"}}'
        self.assertEqual(self.norm(zone), '{"created_at":"<now_local>"}')

    def test_flush_stamp(self):
        name = "m_%s_123456789.parquet"
        self.assertEqual(c.mask_stamp(name % now(fmt="%Y%m%d_%H%M%S"), c.Clock()), "m_<flush>.parquet")
        for stamp in ("99999999_999999", now(19800, "%Y%m%d_%H%M%S")):
            self.assertEqual(c.mask_stamp(name % stamp, c.Clock()), name % stamp)

    def test_days_ago(self):
        for off, want in ((-86400 * 30, '{"a":"<days_ago>"}'), (-86400 * 30 + 7200, None), (0, None), (86400, None)):
            text = '{"a":"%sZ"}' % now(off)
            self.assertEqual(self.norm(text, a="days_ago"), want or text)

    def test_offset(self):
        rule = {"e": "now_s+86400"}
        self.assertIn("<now_s", self.norm(f'{{"e":"{now(86400)}Z"}}', **rule))
        self.assertNotIn("<now_s", self.norm(f'{{"e":"{now()}Z"}}', **rule))

    def test_query_cells_are_not_masked_by_name(self):
        text = f'{{"columns":["time"],"data":[["{now()}Z"]]}}'
        self.assertEqual(self.norm(text), text)

    def test_wildcard_and_nesting(self):
        self.assertEqual(self.norm('{"d":[[1,2],[3,4]]}', **{"d.*.1": "uptime"}), '{"d":[[1,"<uptime>"],[3,"<uptime>"]]}')

    def test_not_json(self):
        for text in ("", "plain", '{"time":1', '{"a":1} x', "[1,]"):
            self.assertEqual(self.norm(text), text)


class Damage(unittest.TestCase):
    """Every golden answer, damaged in one way at a time."""

    def each(self, damage):
        tried = 0
        for path in GOLDEN:
            doc = json.loads(path.read_text())
            self.assertEqual(c.compare_steps(recorded_steps(doc), recorded_steps(doc)), [])
            for i, s in enumerate(recorded_steps(doc)):
                if "response" not in s:
                    continue
                steps = copy.deepcopy(recorded_steps(doc))
                if damage(steps[i]["response"]) is False:
                    continue
                tried += 1
                self.assertTrue(c.compare_steps(recorded_steps(doc), steps), f"{path.name} step {i + 1}")
        self.assertGreater(tried, 50)

    def test_status(self):
        self.each(lambda r: r.update(status=r["status"] + 1))

    def test_reason(self):
        self.each(lambda r: r.update(reason="Other"))

    def test_missing_header(self):
        self.each(lambda r: r["headers"].pop() and None)

    def test_extra_header(self):
        self.each(lambda r: r["headers"].append(["server", "x"]))

    def test_repeated_header(self):
        self.each(lambda r: r["headers"].append(list(r["headers"][0])))

    def test_header_value(self):
        self.each(lambda r: r["headers"][0].__setitem__(1, "other"))

    def test_trailer(self):
        self.each(lambda r: r["trailers"].append(["arc-stream-truncated", "1"]))

    def test_body_byte(self):
        self.each(lambda r: r.update(body=r["body"] + "\n") if "body" in r else False)

    def test_member_order(self):
        def swap(r):
            try:
                v = json.loads(r.get("body", ""))
            except ValueError:
                return False
            if not isinstance(v, dict) or len(v) < 2:
                return False
            r["body"] = json.dumps(dict(reversed(v.items())), separators=(",", ":"), ensure_ascii=False)
        self.each(swap)

    def test_no_answer(self):
        def lose(steps):
            return steps[:-1]
        for path in GOLDEN:
            steps = recorded_steps(json.loads(path.read_text()))
            self.assertTrue(c.compare_steps(steps, lose(steps)))

    def test_disk(self):
        seen = 0
        for path in GOLDEN:
            disk = c.without_empty_notes(json.loads(path.read_text()).get("disk") or [])
            if not disk:
                continue
            self.assertEqual(c.compare_disk(disk, disk), ([], []))
            self.assertTrue(c.compare_disk(disk, disk[1:])[0])
            for i, f in enumerate(disk):
                for key in f:
                    if key == "path":
                        continue
                    bad = copy.deepcopy(disk)
                    bad[i][key] = "damaged"
                    diffs, notes = c.compare_disk(disk, bad)
                    self.assertTrue(notes if key == "info" else diffs)
                    seen += 1
        self.assertGreater(seen, 50)


class Exceptions(unittest.TestCase):
    E = [{"id": 0, "case": "x", "step": 1, "go": "bad 'b'", "blood": "wrong \"b\""}]

    def steps(self, body, status=400):
        return [{"request": {"method": "GET", "path": "/"},
                 "response": {"status": status, "reason": "", "headers": [], "trailers": [], "body": body}}]

    def test_only_the_listed_words_in_an_error(self):
        want = self.steps('{"error":"Invalid: bad \'b\'","m":"bad \'b\'"}')
        used = set()
        good = self.steps('{"error":"Invalid: wrong \\"b\\"","m":"bad \'b\'"}')
        self.assertEqual(c.compare_steps(want, good, "", self.E, used), [])
        self.assertEqual(used, {0})
        self.assertTrue(c.compare_steps(want, good))
        self.assertTrue(c.compare_steps(want, good, "", [{**self.E[0], "step": 2}]))
        for body in ('{"error":"Other: wrong \\"b\\"","m":"bad \'b\'"}', '{"error":"Invalid: wrong \\"b\\"","m":"wrong \\"b\\""}'):
            self.assertTrue(c.compare_steps(want, self.steps(body), "", self.E))
        self.assertTrue(c.compare_steps(want, self.steps(good[0]["response"]["body"], 500), "", self.E))

    def test_only_the_listed_metadata_in_a_file(self):
        tags, other = {"key": "arc:tags", "value": "host"}, {"key": "k", "value": "v"}
        e = {"id": "m", "case": "x", "file": "f", "key": "arc:tags", "value": "host"}

        def f(*kv, path="f", rows=1):
            return {"path": path, "rows": rows, "key_value": list(kv) or None}

        def ok(want, got, e=e):
            used = set()
            return not c.compare_disk(want, got, [e], used)[0], used == {"m"}
        self.assertEqual(ok([f(other)], [f(tags, other)]), (True, True))
        self.assertEqual(ok([f(other)], [f(other)]), (True, False))
        # Files with one name are matched by content, which the entry must not change.
        two = [f(other, rows=1), f(other, rows=2)]
        self.assertEqual(ok(two, c.in_order([f(other, rows=1), f(tags, other, rows=2)])), (True, True))
        for got in ([f({"key": "arc:tags", "value": "x"}, other)], [f(tags, tags, other)], [f(tags)], [f(tags, other, rows=2)], [f(tags, other, path="g")]):
            self.assertFalse(ok([f(other, path=got[0]["path"])], got)[0])
        self.assertEqual(ok([f(tags)], [f()]), (False, False))
        # In a live run the file can be older. It is still the same file on both sides.
        young, old, flushed = "a_<compacted>_b1.parquet", "a_<compacted-2d>_b1.parquet", "a_<flush-2d>_b1.parquet"
        for name, good in ((young, True), (old, True), (flushed, False)):
            self.assertEqual(ok([f(other, path=name)], [f(tags, other, path=name)], {**e, "file": young}), (good, good))
        self.assertFalse(ok([f(other, path=young)], [f(tags, other, path=old)], {**e, "file": young})[0])
        # Go Arc writes the entry into one of two files with the same name.
        two = c.in_order([f(tags, rows=1), f(rows=2)])
        self.assertEqual(ok(two, [f(tags, rows=1), f(tags, rows=2)]), (True, True))
        self.assertEqual(ok(two, [f(rows=1), f(tags, rows=2)])[0], False)
        self.assertEqual(ok([f(tags)], [f(tags)]), (True, False))
        self.assertTrue(c.compare_disk([f(other)], [f(tags, other)])[0])
        # A file without any metadata, one with another value for the key, and one with other writer info.
        self.assertEqual(ok([f()], [f(tags)]), (True, True))
        self.assertFalse(ok([f()], [f(tags, other)])[0])
        zone = {"key": "arc:tags", "value": "zone"}
        self.assertFalse(ok([f(zone)], [f(tags, zone)])[0])
        self.assertEqual(ok([{**f(), "info": 1}], [{**f(tags), "info": 2}]), (True, True))
        # Each recorded file counts once, and every file that needs the entry gets it.
        self.assertEqual(ok(c.in_order([f(), f(tags)]), [f(tags), f(tags)]), (True, True))
        self.assertFalse(ok([f(tags), f(tags)], c.in_order([f(), f(tags)]))[0])
        self.assertEqual(ok([f(rows=1), f(rows=2)], [f(tags, rows=1), f(tags, rows=2)]), (True, True))
        used = set()
        self.assertEqual(c.compare_disk([f(), f(path="g")], [f(tags), f(tags, path="g")], [e, {**e, "id": "n", "file": "g"}], used)[0], [])
        self.assertEqual(used, {"m", "n"})

    def test_a_check_uses_the_entries_of_its_case(self):
        tags = {"key": "arc:tags", "value": "host"}
        want, got = ([{"path": "f", "key_value": kv}] for kv in (None, [tags]))
        entry = {"case": "u/x", "file": "f", "key": "arc:tags", "value": "host", "id": "m"}
        phase = {"steps": [], "disk": want}
        plain = {"env": {}, "steps": [], "disk": want, "cross": phase, "recorded_at": 0}
        swap = {"env": {}, "seed": True, "empty": [], "recorded_at": 0, "phases": {k: phase for k in c.PHASES}}
        case = {"name": "u/x", "unit": "u", "id": "x", "disk": True, "step": [], "cross": [{}], "status": "pass"}
        same, extra = ({"steps": [], "problems": [], "disk": d} for d in (want, got))
        real = c.run_case, c.run_cross, c.run_swap, c.load_exceptions, c.load_cases
        try:
            with tempfile.TemporaryDirectory() as d:
                root = Path(d)
                (root / "u/x.data").mkdir(parents=True)

                def check(doc, case, first, later, e=entry, go=None, by_go=None, reference=False):
                    (root / "u/x.json").write_text(json.dumps(doc))
                    c.run_cross = lambda case, binary, *a, **k: by_go if binary == "go" else later

                    def run(case, binary, rig, cli, record, kept=None):
                        if kept:
                            kept.mkdir()
                        return first
                    c.run_case = run
                    c.run_swap = lambda *a, **k: {c.PHASES[0]: same, "cross": first, "back": later}
                    c.load_exceptions, c.load_cases = (lambda _: [e]), (lambda _: [])
                    args = argparse.Namespace(golden=root, bin="b", go=go, live=False, reference=reference, jobs=1, duckdb="", strict=True,
                                              verbose=False, results=str(root / "out"))
                    with contextlib.redirect_stdout(io.StringIO()) as out:
                        return c.cmd_check(args, [case]), out.getvalue()
                back = {**case, "back": [{}], "live": "todo"}
                for doc, one in ((plain, case), (swap, back)):
                    for first, later in ((extra, same), (same, extra)):
                        self.assertEqual(check(doc, one, first, later)[0], 0)
                        self.assertEqual(check(doc, one, first, later, {**entry, "case": "u/y"})[0], 1)
                    code, out = check(doc, one, same, same)
                    self.assertEqual((code, "UNUSED" in out), (1, True))
                # Only for what Go Arc reads: nowhere else, and not missed when it does not run.
                e = {**entry, "go_reads": True}
                self.assertEqual(check(plain, case, same, same, e)[0], 0)
                self.assertEqual(check(plain, case, same, same, e, "go", extra)[0], 0)
                self.assertEqual(check(plain, case, same, same, {**entry, "case": "u/y"}, "go", extra)[0], 1)
                code, out = check(plain, case, same, same, e, "go", same)
                self.assertEqual((code, "UNUSED" in out), (1, True))
                for first, later in ((extra, same), (same, extra)):
                    self.assertEqual(check(plain, case, first, later, e)[0], 1)
                    self.assertEqual(check(plain, case, first, later, e, "go", extra)[0], 1)
                    self.assertEqual(check(swap, back, first, later, e)[0], 1)
                    # The live half compares runs of its own, so its phases need the same answers.
                    self.assertEqual(check(swap, {**back, "live": "pass"}, first, later, entry, "go")[0], 0)
                    self.assertEqual(check(swap, {**back, "live": "pass"}, first, later, e, "go")[0], 1)
                # The entries of all phases count for Go Arc too, and Go Arc itself has none.
                self.assertEqual(check(plain, case, same, extra, entry, "go", extra)[0], 0)
                self.assertEqual(check(plain, case, same, same, e, "go", extra, reference=True)[0], 1)
        finally:
            c.run_case, c.run_cross, c.run_swap, c.load_exceptions, c.load_cases = real

    def test_tables_of_the_list(self):
        good = 'case = "wal/recover"\nfile = "f"\nkey = "arc:tags"\nvalue = "host"\nspec = "docs/spec/wal.md"\nreason = "r"\n'
        cases, here = [{"name": "wal/recover", "cross": [{}]}, {"name": "wal/off"}, {"name": "wal/plain"}, {"name": "wal/swap", "cross": [{}], "half": "live"}], c.HERE
        with tempfile.TemporaryDirectory() as d:
            root = Path(d).resolve()
            (root / "docs/spec").mkdir(parents=True)
            (root / "conformance").mkdir()
            (root / "docs/spec/wal.md").write_text("wal/recover, wal/plain and wal/swap write arc:tags")
            c.HERE = root / "conformance"
            try:
                for text, fine in ((f"[[metadata]]\n{good}", True), (f"[[metadata]]\n{good}go_reads = true\n", True), (f"[[metadata]]\n{good}go_reads = false\n", False),
                                   (f"[[metadata]]\n{good}go_reads = 1\n", False), (f"[[metadata]]\n{good}".replace("wal/recover", "wal/plain"), True),
                                   *((f"[[metadata]]\n{good}go_reads = true\n".replace("wal/recover", x), False) for x in ("wal/plain", "wal/swap")),
                                   (f"[[metadata]]\n{good}other = true\n", False), (f"[[metdata]]\n{good}", False), (f"[[exception]]\n{good}", False),
                                   ("[[metadata]]\n" + good.replace("arc:tags", "arc:other"), False), ("[[metadata]]\n" + good.replace("wal/recover", "wal/x"), False),
                                   ("[[metadata]]\n" + good.replace("wal/recover", "wal/off"), False)):
                    (c.HERE / "exceptions.toml").write_text(text)
                    if fine:
                        self.assertEqual([e["id"] for e in c.load_exceptions(cases)], ["metadata #1"])
                    else:
                        self.assertRaises(SystemExit, c.load_exceptions, cases)
            finally:
                c.HERE = here


class Golden(unittest.TestCase):
    def test_every_case_is_recorded(self):
        want = {case["name"] for case in c.load_cases([])}
        self.assertEqual(want, {f"{p.parent.name}/{p.stem}" for p in GOLDEN})

    def test_no_local_paths_or_tokens(self):
        for p in (Path(__file__).parent / "golden").rglob("*"):
            if not p.is_file():
                continue
            data = p.read_bytes()
            for bad in (b"/Users/", b"/home/", b"/private/", b"/var/folders", b"/tmp/", b"arc-conf-"):
                self.assertNotIn(bad, data, p)
            if p.suffix == ".json":                 # request bodies in base64 are not tokens
                text = re.sub(rb'"body_b64": "[^"]*"', b"", data)
                self.assertNotIn(b"pbkdf2-sha256", text, p)
                self.assertIsNone(re.search(rb"(?<![\w-])[\w-]{43}=", text), p)


class Client(unittest.TestCase):
    def ask(self, raw):
        srv = socket.create_server(("127.0.0.1", 0))

        def serve():
            s, _ = srv.accept()
            with s:
                s.recv(65536)
                s.sendall(raw)
        threading.Thread(target=serve, daemon=True).start()
        try:
            return c.http(srv.getsockname()[1], "GET", "/", {}, b"", 5)
        finally:
            srv.close()

    DATE = b"Date: %s\r\n" % email.utils.formatdate(usegmt=True).encode()
    OK = b"HTTP/1.1 200 OK\r\n" + DATE

    def test_chunked_with_trailer(self):
        r = self.ask(self.OK + b"Transfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n1\r\nd\r\n0\r\nX-T: 1\r\n\r\n")
        self.assertEqual((r.body, r.trailers), (b"abcd", [("x-t", "1")]))
        self.assertEqual(self.ask(self.OK + b"Content-Length: 2\r\n\r\nok").body, b"ok")

    def test_bad_framing_is_an_error(self):
        for raw in (self.OK + b"Content-Length: 5\r\n\r\nabc",
                    self.OK + b"Content-Length: 2\r\n\r\nabc",
                    self.OK + b"Content-Length: 3\r\nContent-Length: 4\r\n\r\nabc",
                    self.OK + b"Transfer-Encoding: chunked\r\n\r\n3\r\nab",
                    self.OK + b"Transfer-Encoding: chunked\r\n\r\n0\r\n\r\nextra",
                    self.OK + b"Content-Encoding: gzip\r\nContent-Length: 3\r\n\r\nabc",
                    b"HTTP/1.1 204 No Content\r\n" + self.DATE + b"\r\nbody",
                    b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
                    b"HTTP/1.0 200 OK\r\n" + self.DATE + b"\r\n",
                    b"HTTP/1.1 200 OK\r\nX: 1\r\n", b"nonsense\r\n\r\n", b""):
            with self.assertRaises((OSError, ValueError), msg=raw):
                self.ask(raw)


class Msgpack(unittest.TestCase):
    def test_gzip(self):
        self.assertEqual(gzip.decompress(c.gzip_stored(b"abc")), b"abc")

    def test_widths(self):
        for v, want in ((127, "7f"), (128, "cc80"), (65536, "ce00010000"), (-32, "e0"), (-33, "d0df"), (-129, "d1ff7f"),
                        (-(1 << 63), "d38000000000000000"), (1.5, "cb3ff8000000000000"), (None, "c0"), ("é", "a2c3a9"),
                        ([True, False], "92c3c2"), ({"a": 1}, "81a16101"), ({"$bin": "00ff"}, "c40200ff")):
            self.assertEqual(c.mp_encode(v).hex(), want)

    def test_round_trip(self):
        for v in (0, 127, 128, 70000, -1, -33, 1 << 40, 1.5, None, True, "é", "x" * 300, [1, [2]], {"a": {"b": []}}, {"$bin": "00ff"}):
            self.assertEqual(f.mp_spans(c.mp_encode(v))[0], v)
        for bad in ("92c0", "c0c0", "c1", "82a16101a16102", "a5e9"):
            with self.assertRaises(ValueError, msg=bad):
                f.mp_spans(bytes.fromhex(bad))

    def test_wire(self):
        def decode(stamp, wide=False, one=b"\x01"):
            body = b"\x82\xa1n" + one + b"\xa9timestamp" + (b"\xd9\x14" if wide else b"\xb4") + stamp.encode()
            return c.decode_binary({"content-type": "application/msgpack"}, body, {}, c.Clock())
        want = decode(now() + "Z")
        self.assertTrue(want["wire"].endswith("<now_s>"))
        self.assertEqual(want, decode(now(60) + "Z"))
        self.assertNotEqual(want, decode(now(7200) + "Z"))
        wide = decode(now() + "Z", one=b"\xcc\x01")     # the same number in more bytes
        self.assertEqual(wide["msgpack"], want["msgpack"])
        self.assertNotEqual(wide["wire"], want["wire"])


class RemoteWrite(unittest.TestCase):
    def test_request(self):
        self.assertEqual(c.varint(300), b"\xac\x02")
        self.assertEqual(c.varint(-1), b"\xff" * 9 + b"\x01")
        got = c.remote_write([{"labels": [["a", {"$bin": "ff"}]], "samples": [[1, 5], ["stale", 0]], "exemplars": 1}])
        self.assertEqual(got.hex(), "0a22" "0a06" "0a0161" "1201ff" "120b" "09000000000000f03f" "1005" "1209" "09020000000000f07f" "1a00")
        self.assertEqual(c.remote_write([{"samples": [[0, 0], ["-0.0", 0]]}]).hex(), "0a0d" "1200" "1209" "090000000000000080")
        for bad in ({}, {"label": []}, {"labels": [["a"]]}, {"samples": [[1, 1 << 63]]}):
            with self.assertRaises(ValueError):
                c.remote_write([bad])

    def test_header_in_other_case(self):
        headers = c.build_request({"prom": "[]", "headers": {"content-encoding": "gzip"}})[2]
        self.assertEqual([v for k, v in headers.items() if k.lower() == "content-encoding"], ["gzip"])

    def test_snappy(self):
        self.assertEqual(c.snappy_stored(b""), b"\0")
        b = bytes(range(130))
        self.assertEqual(c.snappy_stored(b), b"\x82\x01" + b"\xec" + b[:60] + b"\xec" + b[60:120] + b"\x24" + b[120:])


@unittest.skipUnless(c.s3.weed(), "needs SeaweedFS")
class Bucket(unittest.TestCase):
    def test_bucket_is_a_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "arc"
            names = ["_schema/s/m.parquet", "p/_schema/s/m.parquet", "p/s/m/2023/a b+ü%.parquet", "p/s/m/b.parquet", "p/s/n/.x", "p2/s/m/c.parquet"]
            for n in names:
                (root / n).parent.mkdir(parents=True, exist_ok=True)
                (root / n).write_bytes(n.encode())
            b = c.s3.Bucket(c.free_port, "p")
            try:
                b.call("PUT", "gone", b"x")
                b.load(root)
                self.assertFalse(root.exists())
                self.assertEqual(sorted(b.list()), sorted(names))
                self.assertEqual(b.sizes() - {len(names[5])}, {len((names[2] + names[3]).encode())})
                b.copy("p/s/", "q/")
                self.assertIsNone(b.save(root))
                files = {str(p.relative_to(root)): p.read_bytes().decode() for p in root.rglob("*") if p.is_file()}
                self.assertEqual(files, {**{n: n for n in names}, **{"q/" + n[4:]: n for n in names if n.startswith("p/s/")}})
                with self.assertRaises(OSError):
                    b.copy("none", "x")
                for method, key, query in (("PUT", "p/s/", ()), ("POST", "big", [("uploads", "")])):
                    b.call(method, key, query=query)
                self.assertIn("has no file name", b.save(root))
                self.assertIn("neither completed nor aborted: [b'big']", b.save(root))
            finally:
                b.close()
            with self.assertRaises(OSError):
                b.list()


class Extensions(unittest.TestCase):
    def test_only_extensions_are_kept(self):
        with tempfile.TemporaryDirectory() as tmp, unittest.mock.patch.object(c.s3, "EXTENSIONS", Path(tmp) / "kept"):
            for n in ("extensions/v1/os/httpfs.duckdb_extension", "stored_secrets/x", "extensions/v1/os/other"):
                (Path(tmp) / "home/.duckdb" / n).parent.mkdir(parents=True, exist_ok=True)
                (Path(tmp) / "home/.duckdb" / n).write_text(n)
            c.s3.keep_extensions(Path(tmp) / "home")
            self.assertEqual([p.name for p in (Path(tmp) / "kept").rglob("*") if p.is_file()], ["httpfs.duckdb_extension"])


class Swap(unittest.TestCase):
    CASE = {"id": "x", "name": "swap/x", "step": [], "cross": [], "back": [], "live": "todo"}

    def test_halves(self):
        got = lambda **k: [(h["name"], h["half"], h["status"]) for h in c.halves([{**self.CASE, **k}])]
        self.assertEqual(got(status="pass"), [("swap/x", "recorded", "pass"), ("swap/x+live", "live", "todo")])
        self.assertEqual(got(), [("swap/x+live", "live", "todo")])

    def test_age_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            now = time.time()
            name = lambda t, rest: datetime.datetime.fromtimestamp(t, datetime.timezone.utc).strftime("a_%Y%m%d_%H%M%S_") + rest
            for d in ("db/m", "_schema/db"):
                (Path(tmp) / d).mkdir(parents=True)
                for t, rest in ((now, "123456789.parquet"), (now, "1234567890123456789_b1_daily.parquet"), (now - 5 * 86400, "1.parquet"), (now - 5 * 86400, "123456789.parquet")):
                    (Path(tmp) / d / name(t, rest)).touch()
            schema = sorted(p.name for p in (Path(tmp) / "_schema").rglob("*.parquet"))
            c.age_files(tmp)
            self.assertEqual({p.name for p in (Path(tmp) / "db").rglob("*.parquet")}, {
                name(now - c.AGED, "123456789.parquet"), name(now - c.AGED, "1234567890123456789_b1_daily.parquet"),
                name(now - 5 * 86400, "1.parquet"), name(now - 7 * 86400, "123456789.parquet")})
            self.assertEqual(sorted(p.name for p in (Path(tmp) / "_schema").rglob("*.parquet")), schema)
            clock = c.Clock([now])
            self.assertEqual(c.mask_stamp(name(now - c.AGED, "1234567890123456789_b1_daily.parquet"), clock), "a_<compacted-2d>_b1_daily.parquet")
            rewritten = f"_rewrite_{int(now * 1e9)}.parquet"
            self.assertEqual(c.mask_stamp(name(now, "123456789") + rewritten, c.Clock()), "a_<flush>_rewrite_<nanos>.parquet")
            self.assertIn("<flush>_rewrite_<nanos>.parquet: broken", c.mask_stamp("of s/" + name(now, "123456789") + rewritten + ": broken", c.Clock()))
            self.assertEqual(c.normalise_json(json.dumps([name(now, "123456789") + ".parquet"]), {"*": "data_file"}), '["a_<flush>.parquet"]')
            self.assertEqual(c.mask_stamp("a_rewrite_1700000000000000000.parquet", c.Clock()), "a_rewrite_1700000000000000000.parquet")
            two = c.Clock([now, now - c.AGED], stored={"x"})      # a recording exactly two days old
            self.assertEqual(c.mask_stamp(name(now - c.AGED, "123456789.parquet"), two), "a_<flush-2d>.parquet")
            self.assertEqual(c.mask_stamp(name(now, "123456789.parquet"), clock), "a_<flush>.parquet")
            self.assertNotIn("<", c.mask_stamp(name(now - 5 * 86400, "123456789.parquet"), clock))

    def test_stored(self):
        with tempfile.TemporaryDirectory() as tmp:
            d = Path(tmp) / "data/arc/db/m"
            d.mkdir(parents=True)
            for n in "abc":
                (d / f"{n}.parquet").write_text(n)
            db = sqlite3.connect(Path(tmp) / "data/arc.db")
            db.executescript("""CREATE TABLE named (id INTEGER PRIMARY KEY, name TEXT, created_at TEXT);
                INSERT INTO named VALUES (1, 'a', 'then'), (2, 'b', 'then');
                CREATE TABLE other (id INTEGER PRIMARY KEY, x TEXT, last_used_at TEXT); INSERT INTO other VALUES (1, 'x', 'then');""")
            was = c.Stored(tmp, ["named"])
            self.assertEqual((was.kept(), was.problems()), ({"db/m": 3}, []))
            db.executescript("UPDATE named SET name = 'c'; DELETE FROM named WHERE id = 2; INSERT INTO named VALUES (3, 'n', 'now'); UPDATE other SET last_used_at = 'now'; CREATE TABLE new (x)")
            self.assertEqual(was.problems(), [])
            (d / "a.parquet").write_text("changed")
            (d / "b.parquet").rename(d / "b2.parquet")
            self.assertEqual(was.kept(), {"db/m": 1})
            for sql in ("UPDATE named SET created_at = 'now'", "INSERT INTO other VALUES (2, '', '')", "DROP TABLE other"):
                before = c.Stored(tmp, ["named"])
                db.executescript(sql)
                self.assertEqual(len(before.problems()), 1, sql)
            db.close()

    def test_days_ago_in_an_old_recording(self):
        now, day = time.time(), 86400
        at = lambda t: datetime.datetime.fromtimestamp(t, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        recorded = now - 60.4 * day
        self.assertTrue(c.KINDS["days_ago"](at(recorded - 30 * day), "", 0, c.Clock([now, recorded])))
        self.assertFalse(c.KINDS["days_ago"](at(recorded - 30 * day), "", 0, c.Clock([now])))

    def test_private(self):
        with tempfile.TemporaryDirectory() as tmp:
            f = Path(tmp) / "arc.db"
            f.write_bytes(b"nothing here")
            c.private(tmp, "/some/rig", None)
            for word in ("/some/rig", str(Path.home()), c.ADMIN):
                f.write_bytes(b"x" + word.encode())
                with self.assertRaises(c.Mismatch):
                    c.private(tmp, "/some/rig", None)


class Metrics(unittest.TestCase):
    HIST = 'h_bucket{le="1"} %s\nh_bucket{le="+Inf"} %s\nh_sum %s\nh_count %s\n'

    def test_prometheus(self):
        self.assertEqual(prom.prometheus('# HELP a b\n\na{x="y z"} 3\narc_uptime_seconds 1.250000\narc_goroutines 0\narc_arcx_x 1\n'),
                         '# HELP a b\n\na{x="y z"} 3\narc_uptime_seconds <6 decimals>\narc_goroutines <int0>\n')
        self.assertIn('h_bucket{le="1"} <count>\nh_bucket{le="+Inf"} 2\n', prom.prometheus(self.HIST % (1, 2, '0.500000', 2)))
        self.assertIn('h_bucket{le="1"} 0\n', prom.prometheus(self.HIST % (0, 0, 0, 0)))
        for bad in ("a 1", "a  1\n", "a b c\n", "arc_uptime_seconds 1.25\n", self.HIST % (3, 2, '0.500000', 2), self.HIST % (1, 1, '0.500000', 2),
                    self.HIST % (1, 2, 0, 2), self.HIST % (0, 2, '0.500000', 2), self.HIST % ('01', 2, '0.500000', 2), self.HIST % (-1, 2, '0.500000', 2),
                    'arc_uptime_seconds 99999999.000000\n', 'arc_goroutines 0007\n', 'arc_a_seconds_sum 0.000000\n', 'garbage arcx not a metric at all\n'):
            with self.assertRaises(ValueError, msg=bad):
                prom.prometheus(bad)

    def test_durations(self):
        for kind, good, bad in (("seconds", ["0", "0.0003"], ["4321.5", "-1", "1e-3"]), ("ms", ["0", "4"], ["4.25", "0.004", "60001"])):
            for raw, want in [(r, True) for r in good] + [(r, False) for r in bad]:
                self.assertEqual(c.KINDS[kind](float(raw), raw, 0, None), want, (kind, raw))
        for kind, good, bad in (("sql_seconds", [0.0, 0.01], [61.0, -1.0, 1]), ("sql_ms", [0.0, 4.0], [0.004, 4, 60001.0])):
            for v, want in [(v, True) for v in good] + [(v, False) for v in bad]:
                self.assertEqual(c.KINDS[kind](v), want, (kind, v))

    def test_ready_polls(self):
        text = """arc_http_requests_total %d
arc_http_requests_error_total %d
arc_http_latency_seconds_bucket{le="1"} %d
arc_http_latency_seconds_bucket{le="+Inf"} %d
arc_http_latency_seconds_sum 0.100000
arc_http_latency_seconds_count %d
"""
        self.assertEqual(prom.prometheus(text % (5, 1, 5, 5, 5)), prom.prometheus(text % (8, 4, 8, 8, 8), 3))
        self.assertNotEqual(prom.prometheus(text % (5, 1, 5, 5, 5)), prom.prometheus(text % (8, 4, 8, 8, 8), 2))
        self.assertEqual(prom.metrics_json('{"http_requests_total":5,"http":{"requests_error":3},"query":{"requests_total":2}}', 3),
                         '{"http_requests_total":2,"http":{"requests_error":0},"query":{"requests_total":2}}')

    def test_connections(self):
        text = "arc_db_connections_max 4\narc_db_connections_open %s\narc_db_connections_in_use %s\narc_db_connections_idle %s\n"
        self.assertEqual(prom.prometheus(text % (1, 0, 1)), prom.prometheus(text % (4, 0, 4)))
        self.assertIn("open 0\n", prom.prometheus(text % (0, 0, 0)))
        for bad in ((4, 0, 1), (5, 0, 5), ("1.5", 0, 1)):
            with self.assertRaises(ValueError):
                prom.prometheus(text % bad)

    def test_metrics_json(self):
        for text, want in (('{"a":1,"arcx_p":{"b":[1,{"c":2}]},"z":2}', '{"a":1,"z":2}'), ('{"arcx":1}', "{}"),
                           ('{"a":{"arcx":{},"d":1}}', '{"a":{"d":1}}'), ('{"a":1,"arcx_q":2}', '{"a":1}')):
            self.assertEqual(prom.metrics_json(text), want)


class Arrow(unittest.TestCase):
    def test_damage(self):
        # SELECT 1 AS a WHERE false, from Go Arc: one int32 field, no batch
        good = bytes.fromhex(
            "ffffffff7800000010000000000 00a000c000a000900 04000a000000100000000001040008000800000004000800000004000000"
            "010000001400000010001400100 00f000e0008000000 0400100000001000000018000000000002011c000000000000000800 0c00"
            "080007000800000000000001200 00000010000006100 0000ffffffff00000000".replace(" ", ""))
        self.assertEqual(f.arrow_stream(good), {"version": 4, "batches": [], "fields": [
            {"name": "a", "nullable": True, "type": "int", "int": [32, True]}]})
        for bad in (good[:-8], good + b"\0", good[:-1], good[8:], good[:44] + b"\xff\xff\xff\x7f" + good[48:], b"\xff\xff\xff\xff\0\0\0\0"):
            with self.assertRaises(ValueError):
                f.arrow_stream(bad)

    # Written by pyarrow: a dictionary column "a", "b", null; the same with indices -2 and -1;
    # and 30 times "ab" in LZ4.
    WORDS, NEGATIVE, LZ4 = (bytes.fromhex(h) for h in (
            "ffffffff900000001000000000000a000c000600050008000a0000000001040004000000bcffffff040000000100000014000000"
            "100018000800060007000c0010001400100000000000010514000000400000001c00000004000000000000000100000073000000"
            "0800080000000400080000000c00000008000c0008000700080000000000000120000000040004000400000000000000ffffffff"
            "a800000014000000000000000c0014000600050008000c000c0000000002040014000000180000000000000008000a0000000400"
            "080000001000000000000a0018000c00040008000a0000004c000000100000000200000000000000000000000300000000000000"
            "00000000000000000000000000000000000000000c00000000000000100000000000000002000000000000000000000001000000"
            "02000000000000000000000000000000000000000100000002000000000000006162000000000000ffffffff8800000014000000"
            "000000000c0016000600050008000c000c0000000003040018000000180000000000000000000a0018000c00040008000a000000"
            "3c00000010000000030000000000000000000000020000000000000000000000010000000000000008000000000000000c000000"
            "00000000000000000100000003000000000000000100000000000000030000000000000000000000010000000000000000000000"
            "ffffffff00000000",
            "ffffffff900000001000000000000a000c000600050008000a0000000001040004000000bcffffff040000000100000014000000"
            "100018000800060007000c0010001400100000000000010514000000400000001c00000004000000000000000100000073000000"
            "0800080000000400080000000c00000008000c0008000700080000000000000120000000040004000400000000000000ffffffff"
            "a800000014000000000000000c0014000600050008000c000c0000000002040014000000180000000000000008000a0000000400"
            "080000001000000000000a0018000c00040008000a0000004c000000100000000200000000000000000000000300000000000000"
            "00000000000000000000000000000000000000000c00000000000000100000000000000002000000000000000000000001000000"
            "02000000000000000000000000000000000000000100000002000000000000006162000000000000ffffffff8800000014000000"
            "000000000c0016000600050008000c000c0000000003040018000000180000000000000000000a0018000c00040008000a000000"
            "3c00000010000000030000000000000000000000020000000000000000000000010000000000000008000000000000000c000000"
            "000000000000000001000000030000000000000001000000000000000300000000000000feffffffffffffff0000000000000000"
            "ffffffff00000000",
            "ffffffff700000001000000000000a000c000600050008000a000000000104000c00000008000800000004000800000004000000"
            "0100000014000000100014000800060007000c000000100010000000000001051000000018000000040000000000000001000000"
            "73000000040004000400000000000000ffffffffa800000014000000000000000c0018000600050008000c000c00000000030400"
            "1c0000004800000000000000000000000c001c001000040008000c000c000000580000001c000000140000000100000000000000"
            "000000000400040004000000030000000000000000000000000000000000000000000000000000001f0000000000000020000000"
            "000000002300000000000000000000000100000001000000000000000000000000000000080000000000000004224d1860408208"
            "000080000000003c00000000000000003c0000000000000004224d186040820c0000002f61620200225062616261620000000000"
            "00000000ffffffff00000000"))

    def test_dictionary(self):
        got = f.arrow_stream(self.WORDS)["batches"]
        self.assertEqual(got, [{"dictionary": 0, "delta": False, "words": [["a", "b"]]}, {"rows": 3, "columns": [["a", "b", None]]}])
        with self.assertRaisesRegex(ValueError, "outside the dictionary"):
            f.arrow_stream(self.NEGATIVE)

    def test_lz4(self):
        self.assertEqual(f.arrow_stream(self.LZ4)["batches"][0]["columns"], {"codec": "lz4", "values": [["ab" * 30]]})
        at = self.LZ4.rindex(b"\x04\x22\x4d\x18") + 7
        for i in range(at, at + 8):
            try:
                got = f.arrow_stream(self.LZ4[:i] + bytes([self.LZ4[i] ^ 4]) + self.LZ4[i + 1:])
            except (ValueError, IndexError, struct.error):
                continue
            self.assertNotEqual(got, f.arrow_stream(self.LZ4), i)
        self.assertEqual([f.xxh32(b) for b in (b"", b"a", b"abc")], [0x02CC5D05, 0x550D7456, 0x32D153FF])

    def test_zstd_answer_is_left_as_bytes(self):
        self.assertIsNone(c.decode_binary({"content-type": "application/msgpack", "content-encoding": "zstd"}, b"x", {}, c.Clock()))

    def test_working_directory_in_messagepack(self):
        one, two = (c.decode_binary({"content-type": "application/msgpack"}, c.mp_encode({"error": "no " + rig + "/x"}), {}, c.Clock(), rig)
                    for rig in ("/a", "/a/much/longer/directory/name/than/that"))
        self.assertEqual(one, two)
        self.assertNotIn("/a", one["msgpack"])


class Folder(unittest.TestCase):
    def test_modes_and_copy(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d) / "arc"
            root.mkdir(0o700)
            f = c.Folder(root)
            f.call("PUT", "s/cpu/a.txt", b"x")
            f.copy("s/cpu/", "s/other/deep/")
            self.assertEqual((root / "s/other/deep/a.txt").read_bytes(), b"x")
            self.assertEqual({oct(p.stat().st_mode & 0o777) for p in root.rglob("*") if p.is_dir()}, {"0o700"})
            with self.assertRaises(OSError):
                f.copy("none/", "s/")


class Backups(unittest.TestCase):
    def test_sizes_while_a_backup_writes(self):
        """A file is renamed, or its directory removed, between the listing and the look at it."""
        with tempfile.TemporaryDirectory() as tmp:
            data = Path(tmp) / "data/backups/backup-1/data/db/cpu"
            for d in (data, Path(tmp) / "data/arc/db/cpu"):
                d.mkdir(parents=True)
                (d / "a.parquet").write_bytes(b"12345")
                (d / "b.parquet").write_bytes(b"123")
            real = Path.stat

            def stat(p, **kw):
                if p.name == "b.parquet":
                    p.unlink(missing_ok=True)
                return real(p, **kw)
            with unittest.mock.patch.object(Path, "stat", stat):
                self.assertEqual((c.backup_sizes(tmp), c.parquet_sizes(tmp)), ({5}, {5}))

    ID = "backup-" + now(fmt="%Y%m%d-%H%M%S") + "-0123abcd"

    def test_ids(self):
        old = "backup-20240101-000000-0123abcd"
        self.assertEqual(c.normalise_json(f'{{"error":"no {self.ID}/x, no {old}"}}', {}), f'{{"error":"no backup-<now>-<hex>/x, no {old}"}}')
        for wrong in (self.ID + "0", self.ID[:-1], self.ID.upper()):
            self.assertEqual(c.mask_backup(wrong, c.Clock()), wrong)

    def rig(self, d, change=None, sql=""):
        """A backup with one file, as a server would leave it."""
        data = Path(d) / "data/backups" / self.ID / "data/s/cpu"
        data.mkdir(parents=True)
        (data / "a.txt").write_bytes(b"12345")
        row = {"path": "s/cpu/a.txt", "sha256": c.hashlib.sha256(b"12345").hexdigest(), "size_bytes": 5, **(change or {})}
        text = json.dumps({"version": 1, "files": [row]}, separators=(",", ":"))
        (data.parents[2] / "manifest-files.json").write_text(text)
        (data.parents[2] / "manifest.json").write_text('{"total_size_bytes": 5, "size_bytes": 6}')
        live = Path(d) / "data/arc.db"
        with contextlib.closing(sqlite3.connect(live)) as db:
            db.executescript("CREATE TABLE a (x); CREATE INDEX i ON a (x); CREATE TABLE b (y); INSERT INTO a VALUES (1)")
        (data.parents[2] / "metadata").mkdir()
        copy = shutil.copy(live, data.parents[2] / "metadata/arc.db")
        with contextlib.closing(sqlite3.connect(copy)) as db:
            db.executescript(sql)
        got = c.snapshot_backups(d, None, c.Clock(), (), True)
        self.unlike = [e["unlike the live one"] for e in got if e["path"].endswith("/metadata/arc.db")]
        return {e["path"].split("/", 1)[1]: e.get("text") for e in got}

    def test_a_copy_of_arc_db_has_everything(self):
        for sql, want in (("", []), ("DROP INDEX i", ["index i"]), ("DELETE FROM a", ["rows of a"]), ("PRAGMA user_version = 3", ["user_version"]),
                          ("DROP TABLE b", ["rows of b", "table b"])):
            with tempfile.TemporaryDirectory() as d:
                self.rig(d, sql=sql)
                self.assertEqual(self.unlike, [want])

    def test_notes_of_unfinished_work(self):
        file = {"path": "s/cpu/a_rewrite_<nanos>.parquet", "mode": "644"}
        go = [{"path": "_delete_retired/", "mode": "700"}, file]
        port = [{"path": "_compaction_state/", "mode": "700"}, {"path": "_compaction_state/hourly/", "mode": "700"}, {**file, "mode": "600"}]
        self.assertEqual(c.compare_disk(go, port), ([], []))
        # A manifest that is left, another mode, and the mode of a file that no delete wrote.
        self.assertTrue(c.compare_disk(go, [*port[:2], {"path": "_compaction_state/hourly/x.json", "mode": "600", "text": "{}"}, port[2]])[0])
        runs = [{"path": "_continuous_queries/", "mode": "700"}, {"path": "_continuous_queries/s/", "mode": "700"}]
        self.assertEqual(c.compare_disk([file], [*runs, file]), ([], []))
        self.assertTrue(c.compare_disk([file], [*runs, {"path": "_continuous_queries/s/1/s/cpu/x.parquet", "mode": "600"}, file])[0])
        self.assertTrue(c.compare_disk(go, [{**file, "mode": "666"}])[0])
        self.assertTrue(c.compare_disk([{"path": "s/a.parquet", "mode": "644"}], [{"path": "s/a.parquet", "mode": "600"}])[0])

    def test_the_owner_is_this_server(self):
        mine, other = "11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222"
        text = f'{{"owner_instance_id":"{mine}"}}'
        self.assertEqual(c.normalise_json(text, {}, c.Clock(instance=mine)), '{"owner_instance_id":"<this_server>"}')
        self.assertEqual(c.normalise_json(text, {}, c.Clock(instance=other)), text)

    def test_what_a_restore_leaves_is_expected_only_with_backups(self):
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "data").mkdir()
            for name in ("data/arc.db.before-restore", "arc.toml"):
                (Path(d) / name).write_text("")
            self.assertEqual(len(c.rig_problems(d)), 2)
            self.assertEqual(c.rig_problems(d, backups=True), [])

    def test_sizes_and_hashes_must_be_those_of_the_files(self):
        with tempfile.TemporaryDirectory() as d:
            got = self.rig(d)
            self.assertIn('"sha256":"<sha256>","size_bytes":"<size>"', got["manifest-files.json"])
            self.assertEqual(got["manifest.json"], '{"total_size_bytes": "<backup_bytes>", "size_bytes": 6}')
        for change in ({"sha256": "0" * 64}, {"size_bytes": 4}, {"path": "s/cpu/b.txt"}):
            with tempfile.TemporaryDirectory() as d:
                self.assertNotIn("<sha256>", self.rig(d, change)["manifest-files.json"])

    def test_a_difference_in_a_backup_is_reported(self):
        doc = json.loads((Path(__file__).parent / "golden/backup/make.json").read_text())
        self.assertEqual(c.compare_backups(doc, doc), [])
        for n, e in enumerate(doc["backups"]):
            bad = copy.deepcopy(doc)
            bad["backups"][n]["mode"] = "644"
            self.assertEqual(len(c.compare_backups(doc, bad)), 1, e["path"])
            del bad["backups"][n]
            self.assertEqual(len(c.compare_backups(doc, bad)), 1, e["path"])
        self.assertTrue(c.compare_backups(doc, {}))


if __name__ == "__main__":
    unittest.main()
