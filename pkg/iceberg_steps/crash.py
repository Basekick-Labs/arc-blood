#!/usr/bin/env python3
"""Kills the export at every disk call, and before and after the catalog's commit.

    target/iceberg/python/bin/python pkg/iceberg_steps/crash.py target/iceberg_steps target/duckdb-cli target/iceberg [all]

Right after each kill the catalog and the hint have to name files that are there. The next start puts the table
right, and is killed at each of its own disk calls too. Then the catalog and the published version have to be one
version, with the rows of before the commit or of after it, and the same commit has to work. PyIceberg reads the
version of the catalog after each kill, DuckDB the published one after each commit that was not killed.
Last, the old versions and what nobody needs are removed, and that is killed at each of its calls too: every version
that is still there can be read then. And the database is dropped, killed at each call of each step: a reader finds the
whole table or none, and the next start ends the drop, or there was none. Passes of the export are killed in the same
way: the next pass has to name the files that are there, and no reader may find less than before or after. Before the last commit the catalog is one from before the compaction, as after a restore.
A kill does not lose what the system holds in memory: what is synced when is not tested here.
"""

import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing

from pyiceberg.manifest import read_manifest_list
from pyiceberg.table import StaticTable

BIN, CLI, EXTENSIONS = (os.path.abspath(p) for p in sys.argv[1:4])
# With `all`, the start that puts right is killed at each of its calls after every first kill: that takes nine minutes.
# Without it, once for each way in which it puts a table right: the same words and the same number of calls.
ALL = sys.argv[4:] == ["all"]
DAY = 1_700_006_400
FILES = {"a": [1, 2, 3], "b": [4, 5], "c": [6], "ab": [1, 2, 3, 4, 5], "d": [7], "e": [8], "f": [9], "g": [10], "h": [11]}
STEPS = [("a new table", ["+a", "+b"], ["a", "b"]), ("an append", ["+c"], ["a", "b", "c"]), ("a compaction", ["+ab", "-a", "-b"], ["ab", "c"]), ("a delete", ["-c"], ["ab"])]
TABLE = "arc_my-db.db/cpu"


def duckdb(query):
    load = "".join(f"LOAD '{EXTENSIONS}/{e}.duckdb_extension'; " for e in ("avro", "iceberg"))
    r = subprocess.run([CLI, "-noheader", "-list", "-c", load + query], capture_output=True, text=True, timeout=300)
    assert r.returncode == 0, r.stderr
    return r.stdout.split()


def ids_of(files):
    return sorted(i for f in files for i in FILES[f])


class Place:
    """One store. Every kill starts from a copy, moved to where the original was, because the paths are in the table."""

    def __init__(self, work):
        self.root, self.catalog, self.work = f"{work}/root", f"{work}/catalog/arc.db", work
        self.saves = 0
        for d in (self.root, os.path.dirname(self.catalog), f"{work}/data"):
            os.makedirs(d)
        for name, ids in FILES.items():
            rows = ", ".join(f"(make_timestamptz({(DAY + i) * 1_000_000}), {i}::BIGINT)" for i in ids)
            duckdb(f"COPY (SELECT * FROM (VALUES {rows}) t(time, n)) TO '{self.data(name)}' (FORMAT PARQUET)")

    def data(self, name):
        return f"{self.work}/data/{name}.parquet"

    def run(self, args, at=0, commit="", clean="", drop="", prefix=""):
        files = [a[0] + self.data(a[1:]) for a in args]
        env = {**os.environ, "CRASH_AT": str(at), "CRASH_SQL": commit, "CLEAN_VERSIONS": clean, "DROP": drop, "PASS": prefix}
        r = subprocess.run([BIN, "store", self.root, TABLE, self.catalog, "2", *files], env=env, capture_output=True, text=True, timeout=120)
        assert r.returncode in (0, -9), (args, at, r.stdout, r.stderr)
        assert "NOT PUBLISHED" not in r.stdout, r.stdout
        return None if r.returncode else dict((line + " ").split(" ", 1) for line in r.stdout.splitlines())

    def save(self):
        self.saves += 1
        to = f"{self.work}/save{self.saves}"
        for d in ("root", "catalog"):
            shutil.copytree(f"{self.work}/{d}", f"{to}/{d}")
        return to

    def back_to(self, save):
        for d in ("root", "catalog"):
            shutil.rmtree(f"{self.work}/{d}")
            shutil.copytree(f"{save}/{d}", f"{self.work}/{d}")

    def row(self):
        db = sqlite3.connect(self.catalog)
        there = db.execute("SELECT count(*) FROM sqlite_master WHERE name = 'iceberg_tables'").fetchone()[0]
        found = db.execute("SELECT metadata_location FROM iceberg_tables").fetchall() if there else []
        db.close()
        return found[0][0].rsplit("/", 1)[1] if found else None

    def nothing_dangles(self, what):
        where = f"{self.root}/{TABLE}/metadata"
        name = self.row()
        assert name is None or os.path.exists(f"{where}/{name}"), (what, "the catalog names a missing file", name)
        if os.path.exists(f"{where}/version-hint.text"):
            with open(f"{where}/version-hint.text") as h:
                hint = h.read()
            assert os.path.exists(f"{where}/v{hint}.metadata.json"), (what, "the hint names a missing file", hint)

    def names(self):
        return sorted(os.listdir(f"{self.root}/{TABLE}/metadata"))

    def all_whole(self, what):
        """Every version on the disk has its lists and manifests. Without PyIceberg's cache, which knows removed files."""
        where = f"{self.root}/{TABLE}/metadata"
        for name in self.names():
            if name.endswith(".metadata.json"):
                table = StaticTable.from_metadata(f"{where}/{name}")
                for s in table.metadata.snapshots:
                    assert os.path.exists(s.manifest_list.removeprefix("file://")), (what, name, s.manifest_list)
                    for m in read_manifest_list(table.io.new_input(s.manifest_list)):
                        assert os.path.exists(m.manifest_path.removeprefix("file://")), (what, name, m.manifest_path)

    def files(self):
        """The Parquet files of the table, by the catalog, after a look at their rows. The published version has to be the same file."""
        name = self.row()
        where = f"{self.root}/{TABLE}/metadata"
        hint = f"{where}/version-hint.text"
        if name is None:
            assert not os.path.exists(hint), "published, but not in the catalog"
            return None
        with open(hint) as h, open(f"{where}/{name}", "rb") as one:
            number = int(h.read())
            assert number == int(name.split("-")[0]), (number, name)
            with open(f"{where}/v{number}.metadata.json", "rb") as other:
                assert one.read() == other.read(), "two versions with one number"
        table = StaticTable.from_metadata(f"{where}/{name}")
        files = sorted(os.path.basename(t.file.file_path).removesuffix(".parquet") for t in table.scan().plan_files())
        assert sorted(table.scan().to_arrow()["n"].to_pylist()) == ids_of(files), files
        return files


def cleaning(p, files):
    """Some more appends, so that small manifests are merged, and then a cleanup that is killed at each call."""
    for name in "defgh":
        p.run(["+" + name])
        files = sorted(files + [name])
    where = f"{p.root}/{TABLE}/metadata"
    with open(f"{where}/left-m0.avro", "w") as h:
        h.write("nobody's")
    assert p.files() == files
    start, many = p.save(), len(p.names())
    calls = int(p.run([], clean="1")["calls"])
    clean = p.names()
    p.all_whole("cleaned")
    assert p.files() == files and "left-m0.avro" not in clean and len(clean) < many / 2, (many, clean)
    assert len([n for n in clean if n.startswith("v") and n.endswith(".json")]) == 2, clean
    again = p.run([], clean="1")
    assert again["cleaned"].strip() == "0 0", again
    rows = duckdb(f"SET unsafe_enable_version_guessing = false; SELECT n FROM iceberg_scan('{p.root}/{TABLE}') ORDER BY n")
    assert [int(n) for n in rows] == ids_of(files), rows
    kills = 0
    for at in range(1, calls + 1):
        p.back_to(start)
        assert p.run([], at, clean="1") is None, (at, "was not killed")
        kills += 1
        p.nothing_dangles(("cleaning", at))
        p.all_whole(("cleaning", at))
        assert p.files() == files, ("cleaning", at)
        assert p.run([])["mended"].strip() == "", ("cleaning", at, "a repair")
        p.run([], clean="1")
        assert p.names() == clean, ("cleaning", at, p.names())
    print(f"a cleanup: {calls} disk calls, {many} files before and {len(clean)} after")
    return kills


def dropping(p):
    where, kills = f"{p.root}/{TABLE}/metadata", 0
    other = f"{p.root}/arc_my-db2.db/cpu/metadata"
    os.makedirs(other)
    with open(f"{other}/v0.metadata.json", "w") as h:
        h.write("another database")
    whole, files = p.save(), p.files()

    def reads(what):
        """The table is whole, or not there: by the catalog, and by the hint."""
        p.nothing_dangles(what)
        if p.row() is not None or os.path.exists(f"{where}/version-hint.text"):
            p.all_whole(what)
        return p.files() if p.row() is not None else None

    def gone(what):
        assert p.row() is None and not os.path.exists(f"{p.root}/{TABLE}"), (what, "something is left")
        assert os.listdir(other) == ["v0.metadata.json"], what
        assert p.run([], drop="resume")["drops"].strip() == "0", (what, "the drop does not end")
        p.run(["+a"])
        assert p.files() == ["a"], (what, "no new table")
        assert int(p.row().split("-")[0]) == 0, (what, "not a new table")

    # Somebody reads the catalog all the time: the drop does not wait for them.
    with closing(sqlite3.connect(p.catalog)) as reader:
        reader.execute("BEGIN")
        reader.execute("SELECT count(*) FROM iceberg_tables").fetchall()
        begun = p.run([], drop="begin")
        assert begun["durable"].strip() == "true" and begun["problems"].strip() == "", begun
    p.back_to(whole)
    first = p.run([], drop="begin")
    assert first["durable"].strip() == "true" and reads("begin") is None and not os.path.exists(f"{where}/version-hint.text"), first
    begun = p.save()
    second = p.run([], drop="end")
    assert second["complete"].strip() == "true" and second["problems"].strip() == "", second
    gone("end")
    p.back_to(begun)
    third = p.run([], drop="resume")
    assert third["complete"].strip() == "true" and third["problems"].strip() == "", third
    gone("resume")
    total = []
    for start, step, calls in ((whole, "begin", int(first["calls"])), (begun, "end", int(second["calls"])), (begun, "resume", int(third["calls"]))):
        total.append(calls)
        for at, commit in [(n, "") for n in range(1, calls + 1)] + [(0, "before"), (0, "after")]:
            what = (step, at, commit)
            p.back_to(start)
            assert p.run([], at, commit, drop=step) is None, (what, "was not killed")
            kills += 1
            now = reads(what)
            assert now in (None, files) and (now is None or step == "begin"), (what, now)
            p.run([], drop="resume")
            if now is None:
                gone(what)
            else:
                assert p.files() == files, (what, "a table that was not dropped")
                p.run([], drop="begin")
                p.run([], drop="end")
                gone(what)
    print(f"a drop: {', '.join(map(str, total))} disk calls")
    return kills


def passing(p):
    """Passes over a measurement: a new table, and a compaction with a new file beside it."""
    day, kills, total, before = f"{p.root}/my-db/cpu/2023/11/15", 0, [], None
    os.makedirs(f"{day}/00")
    for come, go, after in ((["00/a", "00/b"], [], ["a", "b"]), (["ab", "00/c"], ["00/a", "00/b"], ["ab", "c"])):
        for name in come:
            shutil.copy(p.data(name.split("/")[-1]), f"{day}/{name}.parquet")
        for name in go:
            os.remove(f"{day}/{name}.parquet")
        start = p.save()
        said = p.run([], prefix="my-db/cpu/")
        assert said["there"].startswith("true committed true") and said["waiting"].strip() == "", said
        assert p.files() == after
        total.append(int(said["calls"]))
        for at, commit in [(n, "") for n in range(1, total[-1] + 1)] + [(0, "before"), (0, "after")]:
            what = ("a pass", after, at, commit)
            p.back_to(start)
            assert p.run([], at, commit, prefix="my-db/cpu/") is None, (what, "was not killed")
            kills += 1
            p.nothing_dangles(what)
            name = p.row()
            if name is not None:
                rows = StaticTable.from_metadata(f"{p.root}/{TABLE}/metadata/{name}").scan().plan_files()
                there = sorted(os.path.basename(t.file.file_path).removesuffix(".parquet") for t in rows)
                assert there in (before, after), (what, there)
            p.run([], prefix="my-db/cpu/")
            assert p.files() == after, what
            last = p.run([], prefix="my-db/cpu/")
            assert last["there"].strip() == "true committed false more false" and last["mended"].strip() == "", (what, last)
        p.back_to(start)
        p.run([], prefix="my-db/cpu/")
        before = after
    print(f"passes: {' and '.join(map(str, total))} disk calls")
    return kills


def main():
    kills = 0
    ways = {}
    with tempfile.TemporaryDirectory(dir="target") as work:
        p = Place(os.path.abspath(work))
        before = None
        for what, args, after in STEPS:
            restored = args == STEPS[-1][1]
            if restored:
                shutil.rmtree(os.path.dirname(p.catalog))
                shutil.copytree(f"{start}/catalog", os.path.dirname(p.catalog))
                what += " after a restore of the catalog"
            start = p.save()
            calls = int(p.run(args)["calls"])
            assert p.files() == after, what
            assert calls >= 12, (what, calls)
            for at, commit in [(n, "") for n in range(1, calls + 1)] + ([] if restored else [(0, "before"), (0, "after")]):
                p.back_to(start)
                assert p.run(args, at, commit) is None, (what, at, "was not killed")
                kills += 1
                p.nothing_dangles((what, at, commit))
                killed = p.save()
                found = p.run([])
                mending = int(found["calls"])
                got = p.files()
                assert got in (before, after), (what, at, commit, got)
                assert commit != "after" or got == after, (what, "a commit is lost")
                assert commit != "before" or got == before, (what, "a commit from nowhere")
                way = (re.sub(r"[0-9a-f-]*[0-9]+[0-9a-f-]*", "N", found["mended"]), mending)
                ways[way] = ways.get(way, 0) + 1
                for again in range(1, mending + 1) if ALL or ways[way] == 1 else []:
                    p.back_to(killed)
                    assert p.run([], again) is None, (what, at, again, "was not killed")
                    kills += 1
                    p.nothing_dangles((what, at, commit, again))
                    p.run([])
                    assert p.files() == got, (what, at, commit, again)
                if got == before:
                    p.run(args)
                assert p.files() == after, (what, at, commit)
                assert p.run([])["mended"].strip() == "", (what, at, "is put right again and again")
                shutil.rmtree(killed)
            p.back_to(start)
            p.run(args)
            hidden = duckdb(f"SET unsafe_enable_version_guessing = false; SELECT n FROM iceberg_scan('{p.root}/{TABLE}') ORDER BY n")
            assert [int(n) for n in hidden] == ids_of(after) and p.files() == after, (what, hidden)
            before = after
            print(f"{what}: {calls} disk calls")
        kills += cleaning(p, before)
        kills += dropping(p)
    with tempfile.TemporaryDirectory(dir="target") as work:
        kills += passing(Place(os.path.abspath(work)))
    for (words, n), times in ways.items():
        print(f"put right in {n} calls, {times} times: {words.strip() or 'nothing to do'}")
    assert len(ways) >= 3, ways
    print(f"{kills} kills, and no commit is lost or half done")


main()
