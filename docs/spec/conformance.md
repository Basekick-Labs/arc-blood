# Conformance harness: spec

Status: written, and recorded from Go Arc `047188b2`. Everything marked *observed* was seen by running it. Paths are in the Go repository unless they start with `conformance/`.

## What it decides

A unit's behaviour counts as ported when its cases are marked `pass` and `conform.py check` exits 0 in CI. The harness compares:

| Part | Compared | Not compared |
|---|---|---|
| Status | code and reason phrase | |
| Headers | every header, names without case, values exactly, extras and repeats reported | order, name case, `Connection`, `Keep-Alive` |
| Framing | the client rejects bad lengths and chunks, repeated lengths, bytes after the answer, HTTP versions other than 1.1, and a `Date` that is absent or not now | `Content-Length` or chunked; the length in an answer to HEAD (only that there is one) |
| Trailers | exactly, after masking | |
| Body | byte for byte after masking, so member order, number form and escaping count | masked values (their form and range are checked) |
| `/metrics` | every line in order: names, labels, help texts, types, counters, histogram counts | uptime, memory, goroutines, garbage collections, latency sums and buckets (they must rise to the count), sizes: only the form; open and idle connections too, but they must add up; everything named `arcx` is left out, because that engine is not part of arc-blood |
| MessagePack answer | the decoded value (`msgpack`) and the bytes (`wire`), so member order and the width of each number count | how a masked value is encoded |
| Arrow answer | field names, types, nullability, every dictionary as it is sent, metadata, batch sizes, null counts and every value (`arrow`); a message that other readers would refuse as invalid FlatBuffers fails | padding, the bytes under a null, FlatBuffers layout; the values in zstd answers, which Python cannot read (codec, null counts and uncompressed buffer sizes are compared); how an LZ4 answer is cut into LZ4 blocks |
| Files under `data/arc` | names, with a flush time that is about now; modes; directories, empty ones too; the text of files that are not Parquet | `_arc_write_check/`; what a server had written when a case ends with a kill (it is compared after recovery) |
| Parquet | schema, rows in file order, compression, per-column statistics and null counts, row groups, key-value metadata, the fields inside `ARROW:schema` | column order in data files; `created_by`, format version and encodings are notes, shown with `-v` |
| `data/wal`, with `ARC_WAL_ENABLED` | names, modes and the size of the reserve file, after the last stop; whether a log has entries | the bytes of a log. That Go Arc can read the engine's log is checked only with `--go`, so not in CI |
| `data/backups`, for cases with `backups` | names, modes, every text file, Parquet files as in `data/arc`; that the ids in a backup's files are those of its directory and its server; the hash and size of each file in `manifest-files.json` against the file itself. The copy of `arc.db`: its integrity, the tables of `db`, and that it has every table, index, trigger and view of the live one, with as many rows. What a restore leaves: `arc.db.before-restore` and the like, `arc.toml` and copies of it | the random part of an id; empty directories; which database a total in a manifest or an answer belongs to, as long as it is the total of one of them |
| `arc.db` | mode 0600; for tables a case names in `db`: columns, indexes, AUTOINCREMENT and rows | tables no case names |
| The rest of the working directory | no file that Go Arc does not leave, no file with the admin token in it (the log included), no process left behind | contents, such as `.tmp/` |
| Reading each other's data | the engine under test on Go's directory, and that directory afterwards; Go on the engine's directory when `--go` is given. The `swap` cases do this there and back in one directory | what a token made by Go Arc is worth to the engine, and everything the engine wrote and Go must read, are checked only with `--go`, so not in CI |

A mask applies only to a value of the right form and range. Clocks must be within 15 minutes of now, plus a declared offset for expiry. In `arc.db` a retention cutoff may be any whole number of days ago; the API answer checks which. Servers run in the zone `Asia/Kolkata`, so a local clock shows. In API answers, a time that was already stored in Go's directory is compared exactly. In `arc.db`, in file names and in live swap cases it is masked, and a swap case checks instead that the next engine left it as it was. A file size must be that of one measurement's own Parquet files together.

Known blind spots: a constant `execution_time_ms`, slow answers, fractions cut to milliseconds when Go's have more digits, panics that only reach the log, and connection reuse (every request has its own connection).

Wording that comes from Go's runtime or a library may differ when the owning unit's spec records it: `conformance/exceptions.toml` is the only list, and it applies only inside `error` members. The same file lists entries in the metadata of Parquet files that the recording does not have, each with its case, file, key and value.

## What an engine must do

1. Read `ARC_*` environment variables as Go does: prefix `ARC_`, dots to underscores (`internal/config/config.go:1437`).
2. Use the relative path defaults, from the working directory: `./data/arc`, `./data/arc.db`, `./.tmp` (`config.go:2902`, `:2992`, `:2894`). The harness sets no path, so each case is isolated by its directory.
3. Answer `GET /ready` with 200 within 30 s of the start. Other answers before that are allowed; the harness takes them out of the HTTP metrics.
4. Install `ARC_AUTH_BOOTSTRAP_TOKEN` as the admin token, id 1 (`cmd/arc/main.go:1916`).
5. On SIGTERM flush what it buffered and exit with status 0 within 45 s, leaving no child process. Death by the signal itself is not a clean stop.

Until config and auth exist, almost every case stays `todo`: the bootstrap token and `POST /api/v1/write/line-protocol/flush` are used everywhere.

## Design choices

- **One server per case.** Go Arc is ready in under a second and stops in under 0.1 s (*observed*), so all cases take well under a minute. Token ids and counters need no masking.
- **Recorded answers are the default**, so contributors and CI need no Go toolchain. `--live` and `--reference` check the recordings themselves.
- **Text comparison, not parsed JSON.** Go writes `fiber.Map` members in alphabetical order and structs in field order; parsing would hide that. When only the text differs the report says so.
- **A separate HTTP client.** Python's drops trailers and tidies paths.
- **Everything on disk is compared**, except after a case that ends with a kill, so a request that is refused but still takes effect is noticed.
- **DuckDB CLI as the neutral Parquet reader**, with values cast to text, because its JSON output rounds decimals and large integers.

## Behaviour the recordings pinned (*observed*)

Things an implementer would probably get wrong:

1. Six security headers are on every answer, errors and 204 included; HSTS only with TLS (`internal/api/server.go:1196`). Query answers built by the Arrow path add `Vary: Accept-Encoding`; query errors do not.
2. An unknown path is 401 without a token and 404 `{"error":"Cannot GET /nope"}` with one. A wrong method is 405 `{"error":"Method Not Allowed"}` with the route's methods in `Allow`; on `/health` that comes before any authentication.
3. Paths ignore case and a trailing slash (`/HEALTH`, `/health/` are 200); `//health` is 404.
4. `Bearer` and `Token` are matched with their exact case. Any other `Authorization` value is itself the token, so `bearer x` is 401. An `Authorization` header wins over `x-api-key` and `?p=` (`internal/auth/middleware.go:234`).
5. A JSON body without a Content-Type is 400 `Invalid request body: Unprocessable Entity`. Go's JSON error texts reach the client (`invalid character 'b' looking for beginning of object key string`), and so does the struct name in `cannot unmarshal number into Go struct field QueryRequest.sql of type string`.
6. Query errors keep the answer's shape: `"success":false,"columns":null,"data":null,"row_count":0`, no `types`, `error` last.
7. A table that does not exist is 200 with no columns and no rows, not an error.
8. A HUGEINT or DECIMAL beyond int64 is 400, not a rounded number. NaN and infinities are `null`; `-0.0` is `-0`; `1e300` is written in full digits. DATE is `2024-02-29T00:00:00Z`; an INTERVAL is a JSON object inside a string; lists, structs and maps are strings too.
9. Query cells do not escape `<`, `>` and `&`; error texts written by the other JSON path do (`\u003cnil\u003e`).
10. Line protocol: an unparseable line is skipped and the rest is written with 204. Only a body with no valid line is 400. A timestamp that is not a number is replaced by the receive time.
11. `v=1i` followed by `v=1.5` in one request stores 1 and 1, silently. In separate requests each type gets its own file, and a query returns the widest type.
12. A backslash before `=` in a tag key is kept: `k\=2=a` is the key `k\` with the value `2=a`.
13. The `u` suffix is stored as a signed INT64.
14. A MessagePack batch with one bad item is 400 `partial write`, and the others are written.
15. The first flush of a measurement also writes `_schema/<db>/<measurement>.parquet`: no rows, `time` first, then tags, then fields by name, and the key `arc:schema_complete` = `true`.
16. Data files order their columns by Go map iteration: it changes from run to run, so any order is conforming.
17. `POST /api/v1/databases` leaves `<name>/.arc-database`, containing `{"created_at":"..."}`.
18. A token's `last_used_at` is in the server's local zone with nanosecond digits (`…+05:30`), in answers and in `arc.db`; `created_at` is UTC in whole seconds.
19. A create refused because the token name exists uses up an id: after ids 1 to 3 and one refusal, the next token is 5.
20. Compaction judges a file's age by the time in its name. The hourly tier leaves an hour alone while a file is younger than `hourly_min_age_hours`, and values below 1 count as 1. A day older than a week that already has a daily file gets a second one, once its newest file is older than `daily_min_age_hours`; the first is not rewritten.

## Coverage

| File | Cases | Covers |
|---|---:|---|
| `delete.toml` | 20 | row delete: refusals, clauses, dry runs, limits, rewritten and removed files, buffered rows, time keywords, deletes by time, row order, similar names, daily and many files, a crash with the WAL on, files left out by the time in their path, a restart |
| `s3.toml` | 7 | storage on S3: writes, queries, a restart, a prefix, names that start alike, objects Arc did not write, more than 1000 objects, a damaged object, and changing the binary on a compacted day |
| `backup.toml` | 17 | the write check; backups of everything and of some databases, listing, deleting, who may use them, damaged and foreign backups; restoring data, tokens and the configuration; a backup made by the other engine, and an `arc.db` staged by one engine and applied by the other |
| `swap.toml` | 7 | changing the binary on the same data, there and back: rows, a kill, tokens, compacted days, late rows after compaction, retention, a continuous query |
| `milestone-1.toml` | 4 | the first shared target: bootstrap token, write, flush, query, JSON answer |
| `health.toml` | 4 | health, readiness, routing, auth off |
| `auth.toml` | 8 | credentials, verify, token routes, expiry, permissions, SQLite file shared by both engines |
| `lineprotocol.toml` | 10 | types, escapes, partitions, the three routes, refusals, gzip, type conflicts, receive time, stats, shutdown flush |
| `msgpack.toml` | 8 | columnar, row, batch, time units, refusals, gzip and zstd, default database, spec and stats |
| `query.toml` | 6 | type rendering, refusals, SELECT shapes, SHOW, measurement routes, auth and gzip |
| `query-formats.toml` | 5 | MessagePack and Arrow answers: types, nulls, batches, dictionaries, compression, refusals |
| `continuous-queries.toml` | 5 | definitions and their refusals, unsafe SQL, a run over a given window, history, who may use them, switched off |
| `retention.toml` | 4 | policies, refusals, dry run and execution, history, retention switched off |
| `prometheus.toml` | 7 | remote write: values and labels, dropped series, refused headers and bodies, size limits, access, counters, types stored by line protocol, rows only in the log after a kill |
| `imports.toml` | 5 | CSV, Parquet, line protocol and TLE files, streamed TLE, refusals, import statistics |
| `wal.toml` | 5 | recovery after a kill, no row twice, a log handed to the other engine, clean stop, log off |
| `metrics.toml` | 4 | Prometheus text, the JSON routes, who may read metrics and logs, `auth.metrics_public` |
| `databases.toml` | 5 | create, list, names, deletion |

The history of a failed continuous query holds DuckDB's own message, and is compared exactly: both engines use DuckDB 1.5.6. Changing that version means recording again.

Not covered yet: swapping with an Arc older than the reference, that a change moves `updated_at`, a continuous query on the Iceberg database, the remote write limits on series, samples, labels and cells, the entries of `/api/v1/logs`, points of the metrics time series, a damaged or full WAL, compaction beyond what the `swap` cases do, scheduled runs of retention and continuous queries, what a row delete could not finish, backups while the server writes or compacts, a second backup during another, a restore that is cut off, one with `replace` or `append`, one of a limited backup or beside newer rows of the same day, a start with a restored configuration, `restore_config` with a platform token, named backup targets, S3 failures (wrong keys, no bucket, an outage) and stores other than SeaweedFS, Azure, GCS, clusters, TLS, load and concurrency.

## Slices

1. Harness, tests of the harness, the first cases and their recordings. **Done.**
2. CI: `test_conform.py` and `check --strict --bin target/arc` with the pinned DuckDB CLI. A `todo` case that passes is a warning there, not a failure. **Done.**
3. Decode MessagePack query answers; compare Arrow IPC answers by schema and rows. **Done**, except values in zstd answers.
4. WAL recovery cases. **Done.** Retention cases. **Done.** Compaction cases with their unit; the `swap` cases already run hourly, repeated and daily compactions.
5. S3 against a local SeaweedFS. **Done.**
6. Imports, metrics, Prometheus remote write. **Done.**
7. Generated line protocol and SQL, compared with `--live`.

Each unit owner adds cases to their own file and records them; the harness changes only here.

## S3

One SeaweedFS runs for the whole harness, and every server directory gets its own bucket. Before a server starts, the harness moves `data/arc` into the bucket. After it stops, the harness copies the bucket back. So the disk checks, `age`, `restart` and the swap cases work as they do on a local disk. A file that the server itself leaves in `data/arc` is a failure.

- SeaweedFS makes seven volumes for a new bucket, during its first upload. Under load that took up to 29 seconds, and Go Arc waits 10 for its write check at start. The harness sets this to one volume, and uploads and deletes one object before a server starts.
- SeaweedFS creates a missing bucket on the first upload. AWS does not, so no case covers a missing bucket.
- SeaweedFS keeps listing the empty directory of a measurement whose last object was deleted. S3 does not. So the cases leave an object in every measurement that they list later.
- SeaweedFS accepts requests signed for any region, and nothing shows whether a server skipped the write check at start. The cases do not notice either.
- An upload that is neither completed nor aborted is a failure.
- DuckDB downloads `httpfs` and `aws` into `$HOME/.duckdb`. The harness keeps it in `target/duckdb-extensions` and gives every later server a copy.
- Without a `weed` binary the S3 cases do not run. `--strict` then fails.
