#!/usr/bin/env python3
"""PyIceberg and DuckDB find and read exported tables through the REST catalog.

    target/iceberg/python/bin/python tests/catalog_probe/check.py target/catalog_probe target/iceberg_steps target/duckdb-cli target/iceberg target/httpfs.duckdb_extension

`iceberg_steps` makes the tables with the export itself, from Parquet files where the server puts them.
"""
import datetime as dt
import decimal
import os
import signal
import subprocess
import sys
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import ForbiddenError, NoSuchNamespaceError, NoSuchTableError, UnauthorizedError

PROBE, STEPS, DUCKDB, EXTENSIONS, HTTPFS = (os.path.abspath(p) for p in sys.argv[1:6])
UTC = dt.timezone.utc
SCHEMA = pa.schema([("time", pa.timestamp("us", tz="UTC")), ("host", pa.string()), ("v", pa.float64()), ("n", pa.int64()), ("price", pa.decimal128(18, 4))])
checked = 0


def ok(what, got, want):
    global checked
    assert got == want, f"{what}:\n  got  {got}\n  want {want}"
    checked += 1


def fails(what, kind, call, why=""):
    global checked
    try:
        got = call()
    except kind as e:
        assert why in str(e), f"{what}: {e}"
        checked += 1
        return
    raise AssertionError(f"{what}: no {kind}, but {got}")


def row(day, hour, host, n):
    return dict(time=dt.datetime(2026, 1, day, hour, tzinfo=UTC), host=host, v=n / 4, n=n, price=decimal.Decimal(n).scaleb(-4))


class Store:
    def __init__(self, where):
        self.root, self.catalog, self.rows = where + "/store", where + "/catalog.db", {}
        os.makedirs(self.root)

    def write(self, database, table, name, *rows):
        """A file in the directory of its first hour."""
        where = f"{self.root}/{database}/{table}/{rows[0]['time']:%Y/%m/%d/%H}"
        os.makedirs(where, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(list(rows), schema=SCHEMA), f"{where}/{name}.parquet")
        self.rows.setdefault((database, table), []).extend(rows)

    def export(self, tables):
        done = subprocess.run([STEPS, "store", self.root, "arc_plant.db/cpu", self.catalog, "3"], env={**os.environ, "ROUNDS": "1"}, capture_output=True, text=True, timeout=60)
        assert done.returncode == 0 and f"tables {tables} passes {tables} good {tables} " in done.stdout, done.stdout + done.stderr

    def want(self, database, table, keep=lambda r: True):
        return order(r for r in self.rows[database, table] if keep(r))


def order(rows):
    return sorted(({**r, "time": r["time"].astimezone(UTC)} for r in rows), key=lambda r: (r["time"], r["host"]))


def duckdb(port, token, query, out):
    sql = "SET autoinstall_known_extensions=false; SET autoload_known_extensions=false; SET TimeZone='UTC';"
    sql += "".join(f"LOAD '{e}';" for e in (HTTPFS, EXTENSIONS + "/avro.duckdb_extension", EXTENSIONS + "/iceberg.duckdb_extension"))
    sql += f"CREATE SECRET s (TYPE iceberg, TOKEN '{token}'); ATTACH '' AS arc (TYPE iceberg, ENDPOINT 'http://127.0.0.1:{port}/iceberg', SECRET s);"
    done = subprocess.run([DUCKDB, "-c", f"{sql} COPY ({query}) TO '{out}' (FORMAT parquet);"], capture_output=True, text=True, timeout=60)
    assert done.returncode == 0, f"{query}: {done.stderr}"
    return pq.read_table(out).to_pylist()


def check(where, s, port):
    def client(token):
        return load_catalog("arc", type="rest", uri=f"http://127.0.0.1:{port}/iceberg", token=token)

    everything = client("all")
    ok("the namespaces", sorted(everything.list_namespaces()), [("arc_a.b",), ("arc_plant",), ("arc_secret",)])
    ok("the tables", sorted(everything.list_tables("arc_plant")), [("arc_plant", "cpu"), ("arc_plant", "mem")])
    ok("the settings of the catalog", everything.properties.get("arc.probe"), "yes")
    ok("what is there", (everything.table_exists("arc_plant.cpu"), everything.table_exists("arc_plant.none"), everything.namespace_exists("arc_plant"), everything.namespace_exists("arc_none")), (True, False, True, False))
    fails("a table that is not there", NoSuchTableError, lambda: everything.load_table("arc_plant.none"))
    fails("a namespace that is not there", NoSuchNamespaceError, lambda: everything.list_tables("arc_none"))

    cpu = everything.load_table("arc_plant.cpu")
    ok("rows of one day and of several have a partition spec each", sorted({f["spec_id"] for f in cpu.inspect.files().to_pylist()}), sorted(cpu.specs()))
    ok("there are two", len(cpu.specs()), 2)
    day = dt.datetime(2026, 1, 2, tzinfo=UTC)
    filters = [("TRUE", "n > -999999", lambda r: True), ("time >= TIMESTAMPTZ '2026-01-02 00:00:00+00'", "time >= '2026-01-02T00:00:00+00:00'", lambda r: r["time"] >= day), ("time < TIMESTAMPTZ '2026-01-02 00:00:00+00'", "time < '2026-01-02T00:00:00+00:00'", lambda r: r["time"] < day), ("host = 'two days'", "host = 'two days'", lambda r: r["host"] == "two days")]
    for name, rule, keep in filters:
        want = s.want("plant", "cpu", keep)
        assert want, name
        ok(f"PyIceberg, {name}", order(cpu.scan(row_filter=rule).to_arrow().to_pylist()), want)
        ok(f"DuckDB, {name}", order(duckdb(port, "all", f"SELECT * FROM arc.arc_plant.cpu WHERE {name}", where + "/out.parquet")), want)
    # Known limits of the clients. The name of this directory needs escapes in a location, and PyIceberg does not decode
    # them. DuckDB takes the dot for the border between two levels.
    dotted = everything.load_table(("arc_a.b", "cpu"))
    ok("PyIceberg finds a database with a dot", dotted.current_snapshot().summary["total-records"], "1")
    fails("PyIceberg cannot read it", FileNotFoundError, lambda: dotted.scan().to_arrow(), "%5B%22arc_a.b%22%5D.db/cpu/metadata/")
    fails("DuckDB does not find it", AssertionError, lambda: duckdb(port, "all", 'SELECT * FROM arc."arc_a.b".cpu', where + "/out.parquet"), 'schema "arc_a.b" does not exist')

    # Rights.
    plant = client("plant")
    ok("only what the token may read", plant.list_namespaces(), [("arc_plant",)])
    fails("a table of another database", NoSuchTableError, lambda: plant.load_table("arc_secret.cpu"))
    ok("DuckDB lists the same", duckdb(port, "plant", "SELECT DISTINCT table_schema AS s FROM information_schema.tables WHERE table_catalog = 'arc'", where + "/out.parquet"), [{"s": "arc_plant"}])
    fails("a token that may not read", ForbiddenError, lambda: client("writer").list_namespaces())
    fails("a wrong token", UnauthorizedError, lambda: client("nobody").list_namespaces())
    # The catalog says that it only reads, so a client does not even ask, or it is refused.
    fails("a new namespace", Exception, lambda: everything.create_namespace("arc_new"))
    fails("a dropped table", Exception, lambda: everything.drop_table("arc_plant.cpu"))

    # A later version is there without a new start.
    s.write("plant", "cpu", "later", row(5, 1, "later", 500))
    ok("before its export", order(everything.load_table("arc_plant.cpu").scan().to_arrow().to_pylist()), s.want("plant", "cpu", lambda r: r["host"] != "later"))
    s.export(4)
    ok("PyIceberg, a later version", order(everything.load_table("arc_plant.cpu").scan().to_arrow().to_pylist()), s.want("plant", "cpu"))
    ok("DuckDB, a later version", order(duckdb(port, "all", "SELECT * FROM arc.arc_plant.cpu", where + "/out.parquet")), s.want("plant", "cpu"))


def main():
    with tempfile.TemporaryDirectory(prefix="catalog-") as where:
        where = os.path.realpath(where)
        s = Store(where)
        s.write("plant", "cpu", "one", row(1, 0, "a", 1), row(1, 0, "b", -2))
        s.write("plant", "cpu", "two", row(2, 3, "a", 3))
        s.write("plant", "cpu", "both", row(1, 23, "two days", 4), row(2, 0, "two days", 5))
        s.write("plant", "mem", "one", row(1, 0, "m", 6))
        s.write("a.b", "cpu", "one", row(1, 0, "dot", 7))
        s.write("secret", "cpu", "one", row(1, 0, "s", 8))
        s.export(4)
        p = subprocess.Popen([PROBE, s.root], stderr=subprocess.PIPE, text=True)
        try:
            first = p.stderr.readline().split()
            assert first[:1] == ["port"], first
            check(where, s, int(first[1]))
            p.send_signal(signal.SIGTERM)
            ok("the server ends in order", p.wait(30), 0)
        finally:
            if p.poll() is None:
                p.kill()
                p.wait()
    print(f"REST catalog with PyIceberg and DuckDB: {checked} checks, all as expected")


main()
