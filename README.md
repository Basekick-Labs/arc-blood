# Arc in Blood

An experimental rewrite of [Arc](https://github.com/Basekick-Labs/arc), the open-source time-series lakehouse, in [Blood](https://github.com/anomalyco/blood).

> [!WARNING]
> **This is an experiment. Do not use it in production.** Blood is pre-alpha: it changes without backward compatibility, its ownership checker has known gaps, and its own cryptography and TLS are unaudited. For real work, use [Arc](https://github.com/Basekick-Labs/arc), which is written in Go.

The goal is to replicate Arc: the same HTTP API, configuration, storage layout and Parquet files, so that a client or a data directory cannot tell the two apart. The reference is Arc at commit [`047188b2`](https://github.com/Basekick-Labs/arc/tree/047188b29ad7eacce22f91b5ad97dec3201d31c8). As in Arc, queries run on [DuckDB](https://duckdb.org) 1.5.6, here linked statically through its C API. Everything else is Blood.

## Status

A feature counts as working only when the conformance tests get the same answers from this server and from Go Arc.

| Area | State |
|---|---|
| Server, `/health`, `/ready` | Works: routing, limits, timeouts, shutdown, and TLS 1.3 only |
| Configuration, logging, metrics | Works: the start names every setting that has no effect here. [What Go Arc has and this port does not](docs/gaps.md) |
| Authentication and tokens | Works: tokens are checked and managed; no RBAC |
| Enterprise license | Works with a license file. There is no activation with `license.key`, and `max_cores` limits only the threads for queries |
| Line protocol and MessagePack ingestion | Works: line protocol and MessagePack, with decimal columns, and limits for the memory of the process |
| Queries: JSON, MessagePack, Arrow | Works: `POST /api/v1/query`, `/msgpack`, `/arrow` and `/estimate`, the measurement and schema routes, the rebuild of a schema file, fresh reads, a profile for each query and the log of slow ones. With a license, running queries can be listed and cancelled. Files outside the times of a query are left out |
| Local storage, then S3, Azure and GCS | Local storage and S3 work for a single server ([spec](docs/spec/storage.md)). Azure and GCS are [on hold](docs/on-hold.md) |
| Write-ahead log | Works: writes, recovery, maintenance, free disk space, metrics |
| Compaction | Works: hourly and daily files, both schedules, and the routes to start and follow a cycle; S3 works too |
| Databases, delete, retention, continuous queries | Works: with a license, retention runs by its schedule and continuous queries by their intervals. Here a continuous query first stores the rows that are still in memory, so that it leaves none out |
| Imports | Works: CSV, line protocol, TLE and Parquet files. Each Parquet file is read in a process of its own, so that a damaged one cannot stop the server. One import at a time unless `ingest.import_write_concurrency` says more |
| MQTT | Works, plain and with TLS ([spec](docs/spec/mqtt.md)); not over WebSockets, and not with client certificates |
| Backup | In progress: backups while the server goes on, of data on local disk or on S3, to a local directory, and restoring their data, also of those that Go Arc made; `arc.db` and the configuration need Go Arc for now. A backup does not contain the files in cold storage, and its answer counts them (`cold_files_excluded`): protect the bucket itself. Object stores as the destination are [on hold](docs/on-hold.md) |
| Iceberg | In progress: one table can be created, kept up to date and taken over from Go Arc, and there is a queue for many. The export and a read-only REST catalog are connected to the server, and only its build for tests can turn them on |
| Audit log (Enterprise) | Works over HTTP |
| Cold storage tiering (Enterprise) | In progress: policies for each database, the list of files, scans, and queries that also read files in cold storage on S3. The code that moves files is there and switched off. A server that has files in cold storage cannot restore a backup |
| Query governance (Enterprise) | Works: limits on rate, number, rows and time for each token, and the routes for them |
| RBAC (Enterprise) | On hold; not in the server |
| Prometheus remote write | [On hold](docs/on-hold.md#prometheus-remote-write) |
| Clustering, Flight SQL, edge sync | Not planned: this port is a single server with the HTTP API. Switching one of them on stops the start |

This port sends no telemetry.

## Build

There are no binary releases. You need macOS 15 or later on Apple Silicon, or Linux with glibc 2.27 or later on x86-64 (Intel Haswell, AMD Zen or newer) or arm64, Clang 16 or later and the libstdc++ development files (`apt install clang libstdc++-13-dev unzip` on Ubuntu 24.04). On macOS, install the Xcode Command Line Tools. Building the server takes up to 10 GB of memory, so use a machine with at least 16 GB.

```sh
git clone https://github.com/Basekick-Labs/arc-blood && cd arc-blood
./scripts/install-blood.sh          # Blood 0.0.28 into ~/.blood, checksum verified
./scripts/fetch-duckdb.sh           # DuckDB 1.5.6 static libraries, checksum verified
./scripts/fetch-httpfs.sh           # DuckDB's signed httpfs extension for S3, checksum verified, into target/
export PATH="$HOME/.blood/bin:$PATH"

blood test
mkdir -p target && blood build arc.main -o target/arc
./target/arc
```

If you copy the server to another place, copy `target/httpfs.duckdb_extension` into the same directory. The server needs it only to query data on S3.

Then, in another terminal:

```sh
curl localhost:8000/health
```

`ARC_SERVER_PORT` changes the port.

[`arc.toml`](arc.toml) has the settings of Arc's own sample file that differ from the built-in defaults, such as the size of the write buffers. The server reads it when it starts in this directory. Started elsewhere without a file, it uses the defaults.

## Layout

| Path | Contents |
|---|---|
| `app/` | The server: wiring, routes and the HTTP listener |
| `pkg/` | One package per unit, such as `pkg/duckdb` |
| `docs/spec/` | What each unit must do, taken from Go Arc (added with each unit) |
| `scripts/` | Toolchain and library downloads, smoke test, server checks over sockets |

[AGENTS.md](AGENTS.md) describes how the work is organised. It is written mostly by coding agents.

## License

[AGPL-3.0](LICENSE), like Arc.
