#!/usr/bin/env python3
"""Tests of the harness itself: it must notice differences, not only pass.

Needs no server and no DuckDB: it damages the recorded answers and checks that
each damage is reported. Run: python3 test_conform.py
"""
import copy, datetime, json, re, socket, threading, unittest
from pathlib import Path

import conform as c

GOLDEN = sorted((Path(__file__).parent / "golden").glob("*/*.json"))


def now(offset=0, fmt="%Y-%m-%dT%H:%M:%S"):
    return (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=offset)).strftime(fmt)


class Normalise(unittest.TestCase):
    def norm(self, text, **rules):
        return c.normalise_json(text, rules)

    def test_masks_only_the_value(self):
        self.assertEqual(self.norm('{"b": 1.50,"uptime_sec":0.5 ,"a":"\\u003c"}'),
                         '{"b": 1.50,"uptime_sec":"<number>" ,"a":"\\u003c"}')

    def test_wrong_form_stays(self):
        for v in (f'"{now()}.123Z"', f'"{now()}+00:00"', f'"{now(-7200)}Z"', "5", "null", '""'):
            text = f'{{"time":{v}}}'
            self.assertEqual(self.norm(text), text)
        self.assertEqual(self.norm(f'{{"time":"{now()}Z"}}'), '{"time":"<now_s>"}')

    def test_number_is_not_a_string_or_negative(self):
        for v in ('"1"', "-1", "true", "null"):
            text = f'{{"uptime_sec":{v}}}'
            self.assertEqual(self.norm(text), text)

    def test_offset(self):
        rule = {"e": "now_s+86400"}
        self.assertIn("<now_s", self.norm(f'{{"e":"{now(86400)}Z"}}', **rule))
        self.assertNotIn("<now_s", self.norm(f'{{"e":"{now()}Z"}}', **rule))

    def test_query_cells_are_not_masked_by_name(self):
        text = f'{{"columns":["time"],"data":[["{now()}Z"]]}}'
        self.assertEqual(self.norm(text), text)

    def test_wildcard_and_nesting(self):
        self.assertEqual(self.norm('{"d":[[1,2],[3,4]]}', **{"d.*.1": "number"}), '{"d":[[1,"<number>"],[3,"<number>"]]}')

    def test_not_json(self):
        for text in ("", "plain", '{"time":1', '{"a":1} x', "[1,]"):
            self.assertEqual(self.norm(text), text)


class Damage(unittest.TestCase):
    """Every golden answer, damaged in one way at a time."""

    def each(self, damage):
        tried = 0
        for path in GOLDEN:
            doc = json.loads(path.read_text())
            self.assertEqual(c.compare_steps(doc["steps"], doc["steps"]), [])
            for i, s in enumerate(doc["steps"]):
                if "response" not in s:
                    continue
                steps = copy.deepcopy(doc["steps"])
                if damage(steps[i]["response"]) is False:
                    continue
                tried += 1
                self.assertTrue(c.compare_steps(doc["steps"], steps), f"{path.name} step {i + 1}")
        self.assertGreater(tried, 50)

    def test_status(self):
        self.each(lambda r: r.update(status=r["status"] + 1))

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
            steps = json.loads(path.read_text())["steps"]
            self.assertTrue(c.compare_steps(steps, lose(steps)))

    def test_disk(self):
        seen = 0
        for path in GOLDEN:
            disk = json.loads(path.read_text()).get("disk")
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
    E = [{"id": 0, "case": "x", "go": "bad 'b'", "blood": "wrong \"b\""}]

    def steps(self, body, status=400):
        return [{"request": {"method": "GET", "path": "/"},
                 "response": {"status": status, "headers": [], "trailers": [], "body": body}}]

    def test_only_the_listed_words_in_an_error(self):
        want = self.steps('{"error":"Invalid: bad \'b\'","m":"bad \'b\'"}')
        used = set()
        good = self.steps('{"error":"Invalid: wrong \\"b\\"","m":"bad \'b\'"}')
        self.assertEqual(c.compare_steps(want, good, "", self.E, used), [])
        self.assertEqual(used, {0})
        self.assertTrue(c.compare_steps(want, good))
        for body in ('{"error":"Other: wrong \\"b\\"","m":"bad \'b\'"}', '{"error":"Invalid: wrong \\"b\\"","m":"wrong \\"b\\""}'):
            self.assertTrue(c.compare_steps(want, self.steps(body), "", self.E))
        self.assertTrue(c.compare_steps(want, self.steps(good[0]["response"]["body"], 500), "", self.E))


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

    def test_chunked_with_trailer(self):
        r = self.ask(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n1\r\nd\r\n0\r\nX-T: 1\r\n\r\n")
        self.assertEqual((r.body, r.trailers), (b"abcd", [("x-t", "1")]))

    def test_bad_framing_is_an_error(self):
        for raw in (b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nabc",
                    b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nab",
                    b"HTTP/1.1 200 OK\r\nX: 1\r\n", b"nonsense\r\n\r\n", b""):
            with self.assertRaises((OSError, ValueError)):
                self.ask(raw)


class Msgpack(unittest.TestCase):
    def test_widths(self):
        for v, want in ((127, "7f"), (128, "cc80"), (65536, "ce00010000"), (-32, "e0"), (-33, "d0df"), (-129, "d1ff7f"),
                        (-(1 << 63), "d38000000000000000"), (1.5, "cb3ff8000000000000"), (None, "c0"), ("é", "a2c3a9"),
                        ([True, False], "92c3c2"), ({"a": 1}, "81a16101"), ({"$bin": "00ff"}, "c40200ff")):
            self.assertEqual(c.mp_encode(v).hex(), want)


if __name__ == "__main__":
    unittest.main()
