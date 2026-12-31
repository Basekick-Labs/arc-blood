# Arc in Blood

An experimental rewrite of [Arc](https://github.com/Basekick-Labs/arc), the open-source time-series lakehouse, in [Blood](https://github.com/anomalyco/blood).

> [!WARNING]
> **This is an experiment. Do not use it in production.** Blood is pre-alpha: it changes without backward compatibility, its ownership checker has known gaps, and its own cryptography and TLS are unaudited. For real work, use [Arc](https://github.com/Basekick-Labs/arc), which is written in Go.

The goal is to replicate Arc: the same HTTP API, configuration, storage layout and Parquet files, so that a client or a data directory cannot tell the two apart. The reference is Arc at commit [`047188b2`](https://github.com/Basekick-Labs/arc/tree/047188b29ad7eacce22f91b5ad97dec3201d31c8). As in Arc, queries run on [DuckDB](https://duckdb.org) 1.5.6, here linked statically through its C API. Everything else is Blood.

## Status

A feature counts as working only when the conformance tests get the same answers from this server and from Go Arc.

| Area | State |
|---|---|
| Server, `/health`, `/ready` | In progress: routing, limits, timeouts, shutdown, and TLS 1.3 |
| Configuration, logging, metrics | Started: configuration, log, metrics that other units have yet to fill |
| Authentication and tokens | In progress: tokens are checked and managed; no RBAC |
| Enterprise license | In progress: a license file is loaded; no activation with `license.key`, and `max_cores` limits only the threads for queries |
| Line protocol and MessagePack ingestion | In progress: line protocol and MessagePack writes, with decimal columns; no reading of the memory limit of the process |
| Queries: JSON, MessagePack, Arrow | In progress: `POST /api/v1/query`, `/msgpack`, `/arrow` and `/estimate`, the measurement and schema routes; running queries can be listed and cancelled with a license; answers compressed with gzip or zstd; files outside the times of a query are left out; no schema rebuild |
| Local storage, then S3, Azure and GCS | In progress: local storage, and S3 with fixed keys for a single server, without compaction and deletes of rows there ([spec](docs/spec/storage.md)) |
| Write-ahead log | Works: writes, recovery, maintenance, free disk space, metrics |
| Compaction | Works on local storage: hourly and daily files, both schedules, and the routes to start and follow a cycle; not on S3 yet |
| Databases, delete, retention, continuous queries | In progress: databases, retention policies and continuous queries; an administrator can delete a database, delete rows, and run a retention policy or a continuous query; nothing runs by itself yet |
| Imports | In progress: CSV, line protocol, TLE and Parquet files; no `types=native` and no `ingest.decimal_columns` for Parquet yet |
| MQTT | In progress: connections to brokers, subscriptions and their routes, and messages to rows ([spec](docs/spec/mqtt.md)); not in the server yet |
| Backup | In progress: backups while the server goes on, to a local directory; restoring them needs Go Arc for now |
| Iceberg | In progress: the table format, file entries and commits; not in the server yet |
| Audit log (Enterprise) | Works over HTTP |
| Cold storage tiering (Enterprise) | In progress: policies for each database, the list of files, scans, and queries that read cold files; a server cannot open a cold store yet, and no files are moved |
| Query governance (Enterprise) | In progress: limits per token and the routes for them; not in the server yet |
| RBAC (Enterprise) | Started; not in the server yet |
| Clustering, Flight SQL, edge sync | Not planned: this port is a single server with the HTTP API. Switching one of them on stops the start |

This port sends no telemetry.

## Build

There are no binary releases. You need macOS 15 or later on Apple Silicon, or Linux with glibc 2.27 or later on x86-64 (Intel Haswell, AMD Zen or newer) or arm64, Clang 16 or later and the libstdc++ development files (`apt install clang libstdc++-13-dev unzip` on Ubuntu 24.04). On macOS, install the Xcode Command Line Tools.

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
