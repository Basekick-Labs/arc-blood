# Core: configuration, logging, metrics

Reference: Go Arc `047188b2`. **[O]** = observed by running it (or a Blood 0.0.28 program) on macOS arm64; **[R]** = read only. Paths are under `internal/` unless they start with `cmd/`.
Every key with its variable and default: [config-keys.md](config-keys.md). The HTTP server is in [server.md](server.md), the WAL in [wal.md](wal.md).

## 1. Loading configuration (`config/config.go:1430`)

Order: environment, then file, then default. The file is `arc.toml`, searched in `.`, `/etc/arc/`, `$HOME/.arc/`; the first one found wins. Go also accepts other extensions but parses all of them as TOML. No file is fine; a broken file is fatal.
If a second file exists further down the search path, a warning names both (`config/config_file.go:28-80`).

**Bad values are not errors.** Go coerces them silently, and only the explicit checks in section 2 stop startup. Copy this table; Blood's `config` package is stricter, so read raw strings and convert here. All [O]:

| Input | Result |
|---|---|
| empty variable | treated as not set |
| integer variable: `abc`, `12.5`, ` 5000` (leading space), too large | 0 |
| integer variable: `0x10`, `010`, `1_000` | 16, 8 (octal), 1000 |
| integer variable `-1` | -1 |
| boolean variable: `T`, `1`, `true` | true (Go `ParseBool` list) |
| boolean variable: `yes`, `TrUe`, `1.0` | **false**; for `auth.enabled` the port stops instead |
| list variable `a,b c` | split on whitespace, not commas: `a,b` and `c` |
| file: `port = "9001"`, `read_timeout = 12.9`, `buffer_size = true` | 9001, 12, 1 |
| file: `idle_timeout = "x"` | 0 |
| file: table and key names in another case (`[Log] Level`) | accepted |
| size `1.5gb` | 1610612736 |

One quirk is not copied: Go also reads a file called just `arc`, so it fails with a TOML error when it starts next to its own program and finds no other file first [O].

Consequences worth a test: `ARC_SERVER_PORT=abc` starts on a random port, and `ARC_WAL_ENABLED=yes` runs without a WAL.

Sizes (`ParseSize`): B, KB, MB, GB, base 1024, any case, fractions with a unit, no TB. `database.memory_limit` needs a unit and also takes TB (3770-3777). `server.max_payload_size` at or below 0 becomes 1 GB with a warning.

Secrets: `ARC_EDGE_SYNC_SPOKE_SECRET` and `ARC_EDGE_SYNC_HUB_TOKEN` come only from the environment. `auth.platform_token` and those two are refused in the file (2530-2543).
`auth.validate` checks the other tokens: they are trimmed with a warning, refused when only whitespace, and need at least 32 bytes (3433-3526). No message may contain a value of an `auth.*` key.

## 2. Validation [R unless marked]

Failure prints `Failed to load config: <text>` on stderr and exits 1; TLS problems print `TLS configuration error: <text>` [first O]. Rules of this unit; the other rules in `config.go` (find them with `grep -n fmt.Errorf`) belong to the unit that owns the key.

- `wal.ack_mode`: `wal.ack_mode must be auto, queued or durable, got "bogus"` [O]. `auto` is durable with the WAL on, queued with it off [O].
- WAL numbers (2019-2087): `recovery_interval_seconds` > 0; `ack_timeout`, `disk_min_free_mb`, `max_directory_mb` >= 0; a non-zero `max_directory_mb` below 4 x `max_size_mb` is raised to that, with a warning.
- `flight_sql.port` is 1..65535 and not `server.port` (2779-2782). `query.max_sql_length` has bounds (2762-2768). `telemetry.instance_id` must be a real UUID (3392-3398).
- TLS (4013-4050): certificate and key set and readable.

Paths that Go resolves from the working directory, such as `storage.local_path`, are made absolute while loading.

**Features that are not ported.** Every section is parsed and validated as in Go. When a feature is enabled that the port does not have yet, startup fails with a message that names the key. The unit that adds the feature removes its refusal.

Compared with Go on about 680 settings, files and texts, these differ [O]: the port refuses sizes written with `_`, in hexadecimal, or as `nanMB`; decimal keys written in hexadecimal or with `_` read as 0; dates used as text are printed as written; TOML errors and a few size errors have other words; a secret in the file is refused before other errors; a variable that is not UTF-8 is refused instead of passed on.

Features that Go turns on by default (`continuous_query`, `retention`) cannot be refused: the port warns that they do nothing yet.

`arc_config` checks `server.*`, `log.*`, the WAL numbers, `query.max_sql_length` and the three data directories (`storage.local_path`, `database.temp_directory`, `compaction.temp_directory`), which may not be `/` or lie in a system directory (`cmd/arc/main.go:700-735`). The checks of other sections still have to be ported.

Loading returns the config plus a list of warnings, logged after the logger exists, with `key` and `value`. **[diff]** The port shows the value only for a fixed list of settings that hold numbers, switches, durations, sizes or fixed words (`arc_config.SHOWN`). Any other is named without its value, which could be a secret, unless it is empty. The list is about this field only, not about what a message says.

## 3. Startup order (`cmd/arc/main.go`) [R]

`compact` subcommand → load and validate → logger → `Starting Arc...` → warnings → WAL space reserve (before anything writes) → pending database restores → licence → metrics → shutdown coordinator → DuckDB, storage, WAL writer, ingest buffer, WAL recovery, WAL maintenance → auth and other units → routes → ready flag → listen → `Arc is ready!`.

In the port, `app/` adds the shared metadata database after validation, as agreed with auth: prepare the file, open it once, run each unit's migrations, open the port, fork each unit's background task, wait for the recovery of the log and for the first look of compaction (`compaction.md`, `run_background`), then serve. `retention.db_path` and `continuous_query.db_path` may name another file; then a second database is opened, one per distinct file.

## 4. Logging (`logger/`)

- `log.level`: debug, info, warn/warning, error, fatal, panic; anything else is info. `log.format`: `json` on stdout, or `console` (coloured text) [both O].
- JSON line, in this order: `level`, fields, `time` (RFC 3339, whole seconds, local offset), `caller` (`file:line`), `message`. `component` can appear twice in one line, for example `"component":"server","component":"api-server"` [O]. The port writes it once, with the inner value, and leaves out `caller`, since Blood has no call-site value at run time. If standard output is closed Go Arc is killed by SIGPIPE; the port keeps running and reports the loss once on standard error. If standard output is a pipe that nobody reads, a log call in Go Arc waits without end. In the port a log call never waits for standard output: lines go into a queue of 1 MiB, and one task writes them. Lines that find the queue full are dropped, errors last (they have 256 KiB more), and a warning says how many; that takes a reader that stands still, or a flood faster than the output. At the end the task has one more second. What is left then, or when the process is killed or crashes, is lost without a report. `GET /api/v1/logs` still has them.
- `error` fields are masked: first line only, quoted text replaced by `...` (`sql/forlog.go:214`). Go masks every value of type error; the port masks text fields named `error`, `cause` or `..._error`, the names Go uses for them, so give an error value one of these names. Messages are not masked, so text from a client or DuckDB belongs in `error`.
- Requests are logged only for status 400 and up [O]. `HTTP request error`, Warn for 4xx and Error for 5xx, with `method`, `path` (as sent, without the query; the port replaces every text of 32 bytes or more that the request sent as its token by `[redacted]`, there and in `error`, also when it is written with `%`; not one that was cut or encoded twice), `status`, `duration_ms` (without the time for reading the request), `size` of the body (0 for a streamed one in the port) and `ip`, the address of the connection. What no handler answers (404 and 405 of the router, 400 for a bad head, 408, 413) is always Error: `Request error` with `error`, `status`, `method`, `path`; a request whose head could not be read counts as `GET /`. An unknown method and a refused `Content-Encoding` leave no line, and neither does a write refused with `X-Arc-Ingest-Refused`, which is logged with its reason instead. A body above `server.max_unauthenticated_payload_size` without a token has a warning of its own, at most once a minute. In the port a connection that is reset, not closed, leaves no line.
- Connections that end without a request are counted, and reported at most once a minute (`timed_out`; Go also has `reset`). The port reports connections above the limit in the same way.
- When the process ends with requests still running, the port logs that and waits up to a second for the log's reader.
- The last 10,000 lines are kept for `GET /api/v1/logs` (admin). Query: `limit` 1..1000 (100), `since_minutes` 1..1440 (60), `level` ("at or above"); invalid values are ignored; newest first; `logs` is `null` without entries [O]. Entries: `timestamp`, `level` (upper case), `component` and `caller` when set, `message` (`logger/buffer.go:12-16`). Go re-parses its own text, which cuts messages at an escaped quote; the port stores the fields instead. For a line with two components Go returns the outer one, the port the one it logged.
- Only in Go: `fatal` lines, list fields (47 uses; join them in the port), and `NO_COLOR` for the console format.

## 5. Metrics (`metrics/`)

- `GET /metrics`: `text/plain; version=0.0.4; charset=utf-8`, or the JSON snapshot when `Accept` is exactly `application/json`. `GET /api/v1/metrics`: the snapshot plus `timestamp`. `/memory`, `/query-pool`, `/endpoints` and `/timeseries/:type` below it. All need a token unless `auth.metrics_public`, which opens the two prefixes.
- Text form (`metrics.go:1800`, `appendMetric` 2719): `# HELP`, `# TYPE`, then `name value`. Numbers: integers without a point, otherwise six decimals, **cut, not rounded** (2764). NaN and infinity cannot occur in the port, because every value is a whole number. A number between -1 and 0 loses its sign, as in Go.
- Go has 240 metric families: 159 counters, 74 gauges, 7 histograms [O]. HTTP latency buckets: 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, +Inf seconds. In the port all of them, without those about arcx, are in `pkg/arc_metrics`, in Go's order, and stay 0 until a unit sets them: `Metrics.add(arc_metrics.INGEST_RECORDS_TOTAL, n)`. Each name in `values.blood` is the place of one value, so a call is one atomic step. Two families about single Iceberg tables and their total are left out, as in Go without a table export. Five families have no header in Go either.
- Requests are counted as in Go: everything that a handler or authentication answers, with its time. A status from 400 is an error, but 404 and 405 for a path or method that no route has count as successes. A broken head, a body that is too large, an unknown method and a refusal of the listener are not counted. A streamed answer is counted when it has ended (in Go when it begins), with the time until it began. The answer of `/metrics` itself is only in the next one. A token is counted once for each request, also when the port checks it twice, before and after the body. The failures of `/api/v1/auth/verify` count too, but not as requests. Each check of a token adds one to the hits, the misses or the shared checks of the token cache. **Difference:** a request whose body arrives after its head is checked twice, so it counts twice there; Go does that only for chunked bodies and long ones. `arc_auth_failures_total` is not in the text form.
- Go runtime values (goroutines, GC, heap classes) have no Blood equivalent. The port keeps every field, so dashboards do not lose keys: resident memory where a field means "memory in use", read four times a second, and 0 for the others. `go_version` is `blood`.
- `GET /api/v1/debug/duckdb-memory` (admin; also when the metrics are public): what DuckDB holds in memory and in its temporary files, by tag, the sum of the memory, and whether `database.external_file_cache` is on: `{"by_tag":[{"tag","memory_bytes","temp_bytes"}],"external_file_cache","timestamp","total_bytes"}` [O]. It is about the instance of the queries. In the port it does not take a connection of theirs, so it answers when they have all. 504 after 30 seconds and when the server stops, 500 when DuckDB refuses; the log says which. `external_file_cache` is never `null`, as it can be in Go Arc when DuckDB did not say it at the start. What DuckDB has freed and not yet given back to the system is in none of these numbers.
- `/api/v1/debug/memstats` and `/free-os-memory` are 404. Most of `memstats`, and all of the other, is about the memory of Go's runtime, which the port does not have. **Not yet** in the port are the parts of `memstats` that would mean the same here: resident memory by kind and its peak, glibc's heap, and on Linux what DuckDB's allocator (jemalloc) holds, with what DuckDB has freed. How much the process holds in all is `arc_memory_sys_bytes` in `/metrics`. There is no pprof either (`ARC_DEBUG_PPROF`).
- Time series: one ring per type (one for all in the port), `retention_minutes x 60 / interval_seconds` points (30 min, 5 s → 360). A point is `{"timestamp":...,"values":{...}}`; the key lists are in `timeseries.go:115-205`. An unknown type is 400; no data is `null` [O]. Points are taken by one background task, and their time is local with fractions, as in Go. An interval below 1 or a retention without room for one point ends Go Arc with a panic; the port does not start and names the key. More than 1,440 minutes are not kept, because nobody can ask for them.

## 6. Shared JSON rules

Maps are written with sorted keys, structs in field order. `time` in `/health` and `/ready` is UTC with whole seconds; log and time-series times carry the local offset. `uptime` is a Go duration string (`5.062499958s`), `uptime_sec` a float. `<`, `>` and `&` are written as `\u003c`, `\u003e`, `\u0026`.

`/health`: `{"status":"ok","storage":{"hot":{"backend":"local","credentials":"none","state":"ok","last_write":"ok","consecutive_write_failures":0,"last_write_ok_at":"..."}},"time":"...","uptime":"...","uptime_sec":5.06}` [O]; `license` and `tiering` appear when they apply [R]. `/ready`: `status`, `time`, `uptime_sec`; `/ready/write` and `/ready/read`: `status`, `time` [O]. Not ready is 503 `{"status":"not_ready","time","reason"[,"tier"]}` [R]. Reasons and their texts: `api/server.go`, readiness handlers. `closed_databases` (`{"count":1,"reason":"..."}`) is there only while a database takes no writes until a restart: see "A closed database" in [ingest.md](ingest.md).

## 7. Telemetry (`telemetry/`): specified, not implemented

Go sends a report at startup and every 24 h (`telemetry.enabled`, on by default) with an instance id kept in `<data_dir>/.instance_id`, version, OS, CPU, memory, enabled features and client installation ids. **The port sends nothing**, creates no id file, and accepts the `telemetry.*` keys without effect. When `telemetry.enabled` is true it logs once that this build has no telemetry.

## 8. Needed from other units

- **storage**: hot and cold state for `/health` and credential state for `/ready`.
- **auth**: `validate`, the access check for the logs and metrics routes.
- **query**: pool numbers for `/api/v1/metrics/query-pool`.
- **every unit**: its config rules, its metric families, and `run_background()` where it has one.

## 9. Slices

1. Loader with the coercion table, warnings, the generated key list, server and log keys, TLS and token checks.
2. Logger, request logging, `/api/v1/logs`. Done.
3. Metric registry, text and JSON forms, HTTP and process families, time series. Done.
4. Remaining rules as their units land.
