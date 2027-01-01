#!/usr/bin/env python3
"""DuckDB and PyIceberg read the tables that iceberg_steps writes.

    target/iceberg/python/bin/python pkg/iceberg_steps/check.py target/iceberg_steps target/duckdb-cli target/iceberg

After each commit, both readers must give exactly the rows of the Parquet files that should be in the table, for each
snapshot that the table still lists, and the right ones for some filters.
"""
import datetime as dt
import decimal
import json
import math
import os
import subprocess
import sys
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.expressions import EqualTo
from pyiceberg.table import StaticTable

STEPS, DUCKDB, EXTENSIONS = (os.path.abspath(p) for p in sys.argv[1:4])
UTC = dt.timezone.utc
D = decimal.Decimal
SCHEMA = [("time", pa.timestamp("us", tz="UTC")), ("host", pa.string()), ("v", pa.float64()), ("n", pa.int64()), ("i", pa.int32()), ("ok", pa.bool_()), ("d", pa.date32()), ("price", pa.decimal128(20, 4)), ("raw", pa.binary()), ("wall", pa.timestamp("us")), ("cents", pa.decimal128(10, 2))]
EXTRA = ("extra", pa.int64())
KINDS = dict(SCHEMA + [EXTRA])


def row(day, second, host, v=0.5, n=1, i=1, ok=True, d=dt.date(2023, 11, 14), price=D("1.5000"), raw=b"\x00\xff", wall=dt.datetime(2023, 11, 14, 1), cents=D("0.05")):
    time = dt.datetime(2023, 11, 14, tzinfo=UTC) + dt.timedelta(days=day, seconds=second)
    return dict(time=time, host=host, v=v, n=n, i=i, ok=ok, d=d, price=price, raw=raw, wall=wall, cents=cents)


def plain(value):
    """Something that is equal only for the same value: NaN is itself, and -0.0 is not 0.0."""
    if isinstance(value, float):
        return "nan" if math.isnan(value) else value.hex()
    if isinstance(value, dt.datetime) and value.tzinfo:
        return "utc " + value.astimezone(UTC).isoformat()
    return repr(value)


def literal(value):
    """A value in DuckDB's SQL."""
    if isinstance(value, bytes):
        return "'" + "".join(f"\\x{b:02X}" for b in value) + "'::BLOB"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, dt.datetime):
        return f"TIMESTAMPTZ '{value.isoformat()}'" if value.tzinfo else f"TIMESTAMP '{value.isoformat()}'"
    if isinstance(value, dt.date):
        return f"DATE '{value}'"
    if isinstance(value, float):
        return f"'{value!r}'::DOUBLE"
    return str(value)


def constant(value):
    """A value in PyIceberg's expressions, which take no datetime."""
    return value.isoformat() if isinstance(value, (dt.datetime, dt.date)) else value


def rows_of(table):
    return sorted(json.dumps({k: plain(v) for k, v in r.items()}, sort_keys=True) for r in table.to_pylist())


class Table:
    def __init__(self, root, keep):
        self.root, self.keep = root, keep
        self.dir = os.path.join(root, "table")
        self.data = os.path.join(root, "data")
        os.makedirs(self.dir + "/metadata")
        os.makedirs(self.data)
        self.metadata, self.step, self.live, self.columns, self.history = "new", 0, {}, [], []
        self.checked = 0

    def file(self, name, rows, extra=False, **options):
        schema = pa.schema(SCHEMA + ([EXTRA] if extra else []))
        path = f"{self.data}/{name}.parquet"
        # Short decimals as whole numbers, as DuckDB writes them.
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), path, store_decimal_as_integer=True, **options)
        return path

    def compacted(self, name, paths):
        """The rows of some files in one, written by DuckDB as Arc's compaction does."""
        path = f"{self.data}/{name}.parquet"
        done = subprocess.run([DUCKDB, "-c", f"COPY (SELECT * FROM read_parquet({paths})) TO '{path}' (FORMAT parquet, COMPRESSION zstd)"], capture_output=True, text=True, timeout=60)
        assert done.returncode == 0, done.stderr
        return path

    def commit(self, what, adds=(), removes=()):
        args = ["+" + p for p in adds] + ["-" + p for p in removes]
        done = subprocess.run([STEPS, self.dir, self.metadata, str(self.step), str(self.keep), *args], capture_output=True, text=True, timeout=30)
        assert done.returncode == 0, f"{what}: {done.stderr}"
        self.metadata = done.stdout.strip()
        for path in removes:
            del self.live[path]
        for path in adds:
            self.live[path] = pq.read_table(path)
            self.columns += [c for c in self.live[path].column_names if c not in self.columns]
        self.history.append((self.step, self.expected()))
        # A commit that removes files forgets all older versions.
        self.history = self.history[-1:] if removes else self.history[-self.keep :]
        self.step += 1
        self.check(what)
        # The files are gone for good, so a reader that still looks for one fails.
        for path in removes:
            if path not in self.live:
                os.remove(path)

    def expected(self):
        parts = []
        for t in self.live.values():
            for name in self.columns:
                if name not in t.column_names:
                    t = t.append_column(name, pa.nulls(t.num_rows, KINDS[name]))
            parts.append(t.select(self.columns))
        return pa.concat_tables(parts) if parts else pa.table({c: pa.array([], KINDS[c]) for c in self.columns})

    def duckdb(self, wants):
        """The results of several queries, as tables with their types. The signature check stays on."""
        out = [f"{self.root}/out{i}.parquet" for i in range(len(wants))]
        sql = "SET autoinstall_known_extensions=false; SET autoload_known_extensions=false; SET TimeZone='UTC';"
        sql += "".join(f"LOAD '{EXTENSIONS}/{e}.duckdb_extension';" for e in ("avro", "iceberg"))
        sql += "".join(f"COPY ({q}) TO '{o}' (FORMAT parquet);" for q, o in zip(wants, out))
        done = subprocess.run([DUCKDB, "-c", sql], capture_output=True, text=True, timeout=60)
        assert done.returncode == 0, done.stderr
        return [pq.read_table(o) for o in out]

    def check(self, what):
        listed = [s["snapshot-id"] for s in json.load(open(self.metadata))["snapshots"]]
        want = [7_000_000_000_000_000_000 + step for step, _ in self.history]
        assert listed == want, f"{what}: the table lists {listed}, not {want}"
        scan = f"iceberg_scan('{self.metadata}')"
        now = self.history[-1][1]
        self.numbers(what, now)
        # (name, DuckDB's query, PyIceberg's filter, which rows)
        filters = [
            ("time", f"SELECT * FROM {scan} WHERE time >= TIMESTAMPTZ '2023-11-15 00:00:00+00'", "time >= '2023-11-15T00:00:00+00:00'", lambda r: r["time"] is not None and r["time"] >= dt.datetime(2023, 11, 15, tzinfo=UTC)),
            ("no time", f"SELECT * FROM {scan} WHERE time IS NULL", "time is null", lambda r: r["time"] is None),
            ("host", f"SELECT * FROM {scan} WHERE host = '{LONG}'", f"host = '{LONG}'", lambda r: r["host"] == LONG),
            ("n", f"SELECT * FROM {scan} WHERE n < 0", "n < 0", lambda r: r["n"] is not None and r["n"] < 0),
            ("price", f"SELECT * FROM {scan} WHERE price < 0", "price < 0", lambda r: r["price"] is not None and r["price"] < 0),
            ("cents", f"SELECT * FROM {scan} WHERE cents > 9", "cents > 9", lambda r: r["cents"] is not None and r["cents"] > 9),
            ("i", f"SELECT * FROM {scan} WHERE i < -5", "i < -5", lambda r: r["i"] is not None and r["i"] < -5),
            ("ok", f"SELECT * FROM {scan} WHERE ok = false", "ok = false", lambda r: r["ok"] is False),
            ("d", f"SELECT * FROM {scan} WHERE d < DATE '1970-01-01'", "d < '1970-01-01'", lambda r: r["d"] is not None and r["d"] < dt.date(1970, 1, 1)),
            ("wall", f"SELECT * FROM {scan} WHERE wall < TIMESTAMP '1970-01-01'", "wall < '1970-01-01T00:00:00'", lambda r: r["wall"] is not None and r["wall"] < dt.datetime(1970, 1, 1)),
            ("raw", f"SELECT * FROM {scan} WHERE raw = '\\xFE'::BLOB", EqualTo("raw", b"\xfe"), lambda r: r["raw"] == b"\xfe"),
            ("v", f"SELECT * FROM {scan} WHERE v = 0", "v = 0", lambda r: r["v"] == 0),
            ("null", f"SELECT * FROM {scan} WHERE host IS NULL", "host is null", lambda r: r["host"] is None),
        ]
        # A bound that is too narrow, or a wrong day, hides exactly the rows at the ends.
        for name in now.column_names:
            values = sorted({v for v in now.column(name).to_pylist() if v is not None and v == v})
            for value in values[:1] + values[1:][-1:]:
                old = name == "time" and value < dt.datetime(1970, 1, 1, tzinfo=UTC)
                query = "SELECT * FROM {} WHERE {} = {}".format(scan, name, literal(value))
                filters.append((f"{name} = {value!r}", None if old else query, EqualTo(name, constant(value)), lambda r, name=name, value=value: r[name] == value))
        queries = [f"SELECT * FROM iceberg_scan('{self.metadata}', snapshot_from_id => {i})" for i in want] + [q or "SELECT 1" for _, q, _, _ in filters] + [f"SELECT count(*) c FROM {scan}"]
        duck = self.duckdb(queries)
        table = StaticTable.from_metadata(self.metadata)
        for (step, rows), one, i in zip(self.history, duck, want):
            for reader, got in (("DuckDB", one), ("PyIceberg", table.scan(snapshot_id=i).to_arrow())):
                self.same(f"{what}, version {step}, {reader}", got, rows)
        for (name, query, rule, keep), one in zip(filters, duck[len(want) :]):
            rows = pa.Table.from_pylist([r for r in now.to_pylist() if keep(r)], schema=now.schema)
            assert " = " not in name or rows.num_rows, f"{what}: the filter {name} proves nothing"
            for reader, got in (("DuckDB", one), ("PyIceberg", table.scan(row_filter=rule).to_arrow())):
                # DuckDB 1.5.6 takes the day of a time before 1970 for the next one, and skips the file.
                if reader == "DuckDB" and query is None:
                    continue
                self.same(f"{what}, filter by {name}, {reader}", got, rows)
        count = duck[-1].to_pylist()[0]["c"]
        assert count == now.num_rows, f"{what}: DuckDB counts {count} rows, not {now.num_rows}"

    def numbers(self, what, now):
        """What some engines answer from without a look at the files, and neither of the two readers checks."""
        meta = json.load(open(self.metadata))
        last = meta["snapshots"][-1]
        files = StaticTable.from_metadata(self.metadata).inspect.files().to_pylist()
        sizes = {f["file_path"].removeprefix("file://"): f["file_size_in_bytes"] for f in files}
        assert sizes == {p: os.path.getsize(p) for p in self.live}, f"{what}: the sizes are {sizes}"
        said = {k: int(last["summary"][k]) for k in ("total-records", "total-data-files", "total-files-size")}
        assert said == {"total-records": now.num_rows, "total-data-files": len(self.live), "total-files-size": sum(sizes.values())}, f"{what}: the summary says {said}"
        log = [(e["snapshot-id"], e["timestamp-ms"]) for e in meta["snapshot-log"]]
        times = [(s["snapshot-id"], s["timestamp-ms"]) for s in meta["snapshots"]]
        assert log == times and times == sorted(times, key=lambda t: t[1]), f"{what}: the log is {log}"
        numbers = [s["sequence-number"] for s in meta["snapshots"]]
        assert numbers == sorted(set(numbers)) and numbers[-1] == meta["last-sequence-number"] == self.step, f"{what}: the sequence numbers are {numbers}"

    def same(self, what, got, want):
        assert got.column_names == want.column_names, f"{what}: the columns are {got.column_names}"
        for name in got.column_names:
            kind = got.schema.field(name).type
            kind = {pa.large_string(): pa.string(), pa.large_binary(): pa.binary()}.get(kind, kind)
            assert kind == KINDS[name], f"{what}: {name} has the type {kind}"
        a, b = rows_of(got), rows_of(want)
        assert a == b, f"{what}: {len(a)} rows, not {len(b)}\n  too many: {[r for r in a if r not in b][:3]}\n  missing: {[r for r in b if r not in a][:3]}"
        self.checked += 1


# Longer than a bound, and cut inside a character of several bytes.
LONG = "a" * 15 + "é€😀 and more"


def run(root, keep):
    t = Table(root, keep)
    a = t.file("a", [row(0, 1, "h1", n=-5), row(0, 2, LONG, v=float("nan"), n=None, price=D("-99999999999.9999"))])
    b = t.file("b", [row(1, 0, None, v=-0.0, i=None, ok=None, d=None, price=None, raw=None, wall=None)])
    c = t.file("c", [row(0, 86399, "\U0010ffff" * 20, v=float("-inf"), ok=False, raw=b"\xfe", cents=D("12345678.90"), d=dt.date(1969, 12, 31), n=2**63 - 1, i=-(2**31), wall=dt.datetime(1969, 12, 31, 23, 59, 59, 999999))])
    t.commit("a new table", [a, b])
    t.commit("an append", [c])
    small = t.file("small", [row(-20000, 0, "old"), row(-20000, 1, "", v=1e300)], row_group_size=1)
    t.commit("another append", [small])
    # The output of a compaction has the rows of its inputs.
    both = t.live[a].to_pylist() + t.live[c].to_pylist()
    inputs = rows_of(t.live[a]) + rows_of(t.live[c])
    merged = t.compacted("merged", [a, c])
    t.commit("a compaction", [merged], [a, c])
    assert rows_of(t.live[merged]) == sorted(inputs), "the compaction itself lost rows"
    fewer = t.file("fewer", [r for r in both if r["host"] != "h1"])
    t.commit("a delete of rows", [fewer], [merged])
    wide = t.file("wide", [dict(row(2, 0, "new"), extra=-7), dict(row(2, 5, "new"), extra=None)], extra=True)
    t.commit("a new column", [wide])
    t.commit("a file that goes", [], [b])
    t.commit("the same file again", [small], [small])
    for i in range(4):
        t.commit(f"append {i}", [t.file(f"more{i}", [row(3 + i, i, f"h{i}", n=-i)], use_dictionary=False)])
    # Each column has its smallest and largest value in another row group than the first.
    groups = [row(20, 5, "m"), row(20, 9, "zz", n=90, i=90, ok=True, d=dt.date(2030, 1, 1), price=D("77.0001"), raw=b"\xff\xff", wall=dt.datetime(2030, 1, 1), cents=D("99999999.99")), row(20, 1, "\t", v=-9.0, n=-90, i=-90, ok=False, d=dt.date(1950, 1, 1), price=D("-999999999999.0001"), raw=b"", wall=dt.datetime(1950, 1, 1), cents=D("-99999999.99")), row(20, 6, "n")]
    t.commit("several row groups", [t.file("groups", groups, row_group_size=1)])
    # Files without a single day, in the partition without fields.
    days = t.file("days", [row(0, 7, "two"), row(1, 7, "days", n=-77)])
    t.commit("rows of two days", [days])
    times = t.file("times", [row(1, 8, "some"), dict(row(1, 8, "none"), time=None)])
    t.commit("a row without a time, and a good file", [times, t.file("good", [row(1, 9, "good")])])
    t.commit("no statistics", [t.file("nothing", [row(2, 9, "nothing known")], write_statistics=False)])
    t.commit("one of them goes", [], [days])
    for i in range(4):
        t.commit(f"both kinds {i}", [t.file(f"two{i}", [row(i, 11, "x"), row(i + 1, 11, "y")]), t.file(f"one{i}", [row(i, 12, "z")])])
    t.commit("a table without rows", [], list(t.live))
    t.commit("rows again", [t.file("last", [row(9, 0, LONG)])])
    return t.checked


def main():
    total = 0
    for keep in (1, 3):
        with tempfile.TemporaryDirectory(prefix="iceberg-") as root:
            total += run(os.path.realpath(root), keep)
    print(f"DuckDB and PyIceberg: {total} results compared, all as expected")


main()
