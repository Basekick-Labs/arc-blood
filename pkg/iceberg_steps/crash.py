#!/usr/bin/env python3
"""Kills the export at every disk call, and before and after the catalog's commit.

    target/iceberg/python/bin/python pkg/iceberg_steps/crash.py target/iceberg_steps target/duckdb-cli target/iceberg [all]

After each kill the next start puts the table right, and is killed at each of its own disk calls too. Then the
catalog and the published version have to be one version, with the rows of before the commit or of after it. The
same commit has to work afterwards. PyIceberg reads the version of the catalog, DuckDB the published one.
A kill does not lose what the system holds in memory: what is synced when is not tested here.
"""

import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile

from pyiceberg.table import StaticTable

BIN, CLI, EXTENSIONS = (os.path.abspath(p) for p in sys.argv[1:4])
# With `all`, the start that puts right is killed at each of its calls after every first kill: that takes nine minutes.
# Without it, once for each way in which it puts a table right: the same words and the same number of calls.
ALL = sys.argv[4:] == ["all"]
DAY = 1_700_006_400
FILES = {"a": [1, 2, 3], "b": [4, 5], "c": [6], "ab": [1, 2, 3, 4, 5]}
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

    def run(self, args, at=0, commit=""):
        files = [a[0] + self.data(a[1:]) for a in args]
        env = {**os.environ, "CRASH_AT": str(at), "CRASH_SQL": commit}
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

    def files(self):
        """The Parquet files of the table, by the catalog, after a look at their rows. The published version has to be the same file."""
        db = sqlite3.connect(self.catalog)
        there = db.execute("SELECT count(*) FROM sqlite_master WHERE name = 'iceberg_tables'").fetchone()[0]
        found = db.execute("SELECT metadata_location FROM iceberg_tables").fetchall() if there else []
        db.close()
        where = f"{self.root}/{TABLE}/metadata"
        hint = f"{where}/version-hint.text"
        if not found:
            assert not os.path.exists(hint), "published, but not in the catalog"
            return None
        name = found[0][0].rsplit("/", 1)[1]
        with open(hint) as h, open(f"{where}/{name}", "rb") as one:
            number = int(h.read())
            assert number == int(name.split("-")[0]), (number, name)
            with open(f"{where}/v{number}.metadata.json", "rb") as other:
                assert one.read() == other.read(), "two versions with one number"
        table = StaticTable.from_metadata(f"{where}/{name}")
        files = sorted(os.path.basename(t.file.file_path).removesuffix(".parquet") for t in table.scan().plan_files())
        assert sorted(table.scan().to_arrow()["n"].to_pylist()) == ids_of(files), files
        return files


def main():
    kills = 0
    ways = {}
    with tempfile.TemporaryDirectory(dir="target") as work:
        p = Place(os.path.abspath(work))
        before = None
        for what, args, after in STEPS:
            start = p.save()
            calls = int(p.run(args)["calls"])
            assert p.files() == after, what
            assert calls >= 12, (what, calls)
            for at, commit in [(n, "") for n in range(1, calls + 1)] + [(0, "before"), (0, "after")]:
                p.back_to(start)
                assert p.run(args, at, commit) is None, (what, at, "was not killed")
                kills += 1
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
    for (words, n), times in ways.items():
        print(f"put right in {n} calls, {times} times: {words.strip() or 'nothing to do'}")
    assert len(ways) >= 3, ways
    print(f"{kills} kills, and no commit is lost or half done")


main()
