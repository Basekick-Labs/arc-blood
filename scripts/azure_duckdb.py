#!/usr/bin/env python3
"""What DuckDB's extension `azure` does with files on Azure Blob storage. An experiment for docs/on-hold.md, not a test.

    azure_duckdb.py DUCKDB_CLI EXTENSION      on the account of AZURE_STORAGE_*, see azure_probe.py

DUCKDB_CLI is the command line program of the version that Arc uses (scripts/fetch-duckdb-cli.sh), and EXTENSION the file
`azure.duckdb_extension` for it, unpacked from https://extensions.duckdb.org/v<version>/<platform>/. It writes about 210 MB
into a temporary directory and sends them several times, so use it with an emulator.
"""
import os, subprocess, sys, tempfile, threading, time
import azure_probe as az

CLI, EXTENSION = map(os.path.abspath, sys.argv[1:3])
WHERE = tempfile.TemporaryDirectory()
LOGIN = f"AccountName={az.ACCOUNT};AccountKey={az.KEY};BlobEndpoint={az.ENDPOINT}"
BLOB = {"x-ms-blob-type": "BlockBlob"}
AT = f"azure://{az.BOX}/"


def parquet(name, sql, how=""):
    f = f"{WHERE.name}/{name}.parquet"
    subprocess.run([CLI, "-c", f"COPY ({sql}) TO '{f}' (FORMAT parquet{how})"], check=True, capture_output=True)
    return open(f, "rb").read()


def begin(settings=""): return f"LOAD '{EXTENSION}'; SET GLOBAL azure_transport_option_type='curl'; CREATE SECRET z (TYPE azure, CONNECTION_STRING '{LOGIN}', SCOPE '{AT}p/'); {settings}"


def lines(sql, env=None):
    r = subprocess.run([CLI, "-noheader", "-list", "-c", sql], capture_output=True, text=True, timeout=300, env={**os.environ, **(env or {})})
    return [x for x in (r.stdout + r.stderr).replace(az.KEY, "<KEY>").split("\n") if x.strip() and x != "true"]


def during_a_query():
    """A file is replaced by another of the same size and layout while queries read it. An answer with 1 and 2 is a mix."""
    print("A file that is replaced during a query")
    one, two = (parquet(f"n{k}", f"SELECT i, hash(i+{k}) % 1000000007 AS h, {k}::BIGINT + 0*i AS w, md5((i+{k})::VARCHAR) AS s FROM range(2000000) t(i)", ", COMPRESSION uncompressed, ROW_GROUP_SIZE 100000") for k in (1, 2))
    ask = f"SELECT min(w), max(w), max(s) IS NOT NULL FROM read_parquet('{AT}p/f.parquet');"
    for name, settings in (("default", ""), ("VALIDATE_ALL", "SET validate_external_file_cache='VALIDATE_ALL';"), ("NO_VALIDATION", "SET validate_external_file_cache='NO_VALIDATION';"), ("no cache", "SET enable_external_file_cache=false;")):
        for threads in (1, 4):
            az.call("PUT", "p/f.parquet", {}, one, BLOB)
            stop, swaps = threading.Event(), []

            def swap():
                while not stop.wait(0.05):
                    az.call("PUT", "p/f.parquet", {}, (two, one)[len(swaps) % 2], BLOB)
                    swaps.append(1)
            t = threading.Thread(target=swap)
            t.start()
            try: got = lines(begin(settings + f"SET threads={threads};") + ask * 12)
            finally:
                stop.set()
                t.join()
            print(f"    {name}, {threads} threads: replaced {len(swaps)} times, {sum(x.startswith('1|2') for x in got)} of {len(got)} answers are a mix", flush=True)


def between_queries():
    print("A file that is replaced between two queries of one process")
    files = [(1, parquet("a", "SELECT 1 AS w FROM range(1000)")), (2, parquet("b", "SELECT 2 AS w, md5(i::VARCHAR) AS s FROM range(5000) t(i)")), (3, parquet("c", "SELECT 3 AS w FROM range(1000)"))]
    for settings in ("", "SET parquet_metadata_cache=true;", "SET parquet_metadata_cache=true; SET validate_external_file_cache='NO_VALIDATION';"):
        d = subprocess.Popen([CLI, "-noheader", "-list"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

        def q(sql):
            d.stdin.write(sql + "\n.print END\n")
            d.stdin.flush()
            return " ".join(iter(lambda: (d.stdout.readline() or "END").strip(), "END")).replace(az.KEY, "<KEY>")
        q(begin(settings))
        got = []
        for w, data in (*files, files[0]):
            az.call("PUT", "p/g.parquet", {}, data, BLOB)
            got.append((w, q(f"SELECT max(w) FROM read_parquet('{AT}p/g.parquet');")))
        d.stdin.close()
        d.wait(30)
        print(f"    {settings or 'default'}: written and read {got}", flush=True)


def locked():
    print("What a query can do after the lockdown, with only p/ allowed")
    data = parquet("d", "SELECT 1 AS w")
    for key in ("p/a.parquet", "q/b.parquet"): az.call("PUT", key, {}, data, BLOB)
    lock = begin(f"SET GLOBAL allowed_directories=['{AT}p/']; SET GLOBAL enable_external_access=false; SET GLOBAL lock_configuration=true;")
    for sql in (f"SELECT count(*) FROM read_parquet('{AT}p/a.parquet')", f"SELECT count(*) FROM read_parquet('{AT}q/b.parquet')", f"SELECT count(*) FROM read_parquet('{AT}p/../q/b.parquet')", f"SELECT count(*) FROM read_parquet('az://{az.BOX}/p/a.parquet')",
                f"COPY (SELECT 1) TO '{AT}p/new.parquet'", "SELECT secret_string FROM duckdb_secrets()", "SET azure_account_name='x'", "CREATE OR REPLACE SECRET z (TYPE azure, CONNECTION_STRING 'AccountName=x;AccountKey=eA==')"):
        print("   ", sql[:90].replace(az.BOX, "box"), "->", " ".join(lines(lock + sql + ";"))[:230].replace(az.BOX, "box") or "done", flush=True)
    print("    written by that COPY:", az.code(az.call("HEAD", "p/new.parquet")))
    print("    from HTTP_PROXY:", lines(begin() + "SELECT name, value FROM duckdb_settings() WHERE name = 'azure_http_proxy'", {"HTTP_PROXY": "http://user:password@127.0.0.1:9"}))


def work():
    locked()
    between_queries()
    during_a_query()


if __name__ == "__main__": sys.exit(az.own_container(work))
