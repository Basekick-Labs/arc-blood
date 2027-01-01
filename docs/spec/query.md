# Query path

Reference: Go Arc commit `047188b2`, built with `-tags=duckdb_arrow` (Makefile:6, Dockerfile:33), DuckDB 1.5.6.
Without that tag Go falls back to database/sql encoders. Do not port those.

**[O]** = observed: I ran the reference binary, or a Blood 0.0.28 program, on macOS arm64. **[R]** = read in the source only.
Paths are under `internal/`; `query.go` means `api/query.go`. "Verbatim" means copy the list or regex from the cited lines.
Out of scope: arcx. Its router hook is skipped entirely.

## 1. Routes

| Route | Handler | Success |
|---|---|---|
| POST `/api/v1/query` | query.go:2612 | JSON, row arrays |
| POST `/api/v1/query/msgpack` | query.go:2562, same handler with a flag | MessagePack, **columnar** |
| POST `/api/v1/query/arrow` | query_arrow.go:537 | Arrow IPC stream |
| POST `/api/v1/query/estimate` | query.go:6274 | JSON |
| GET `/api/v1/query/:measurement` | query.go:6865 | as `/query` |
| GET `/api/v1/measurements` | query.go:6610 | JSON |
| GET `/api/v1/databases/:database/measurements/:measurement/schema` | query.go:1596 | JSON |
| POST `.../schema/rebuild` | query.go:1638 | 202 JSON |

Registration: query.go:2489-2535, query_arrow.go:1396. [R] Every route needs "read on any resource" auth, and `schema/rebuild` needs admin.
When auth is disabled the check is a pass-through. The replication-ready gate runs after auth on every route except `rebuild`.

Request body: `{"sql": "..."}`. Headers: `x-arc-database`, `x-arc-decimals`, `x-arc-profile: true`, `x-arc-freshness: flush`;
Arrow also reads `x-arc-arrow-dictionary` (`true`/`1`) and `x-arc-arrow-compression` (empty/`zstd`/`lz4`).

## 2. Order of checks

`/query` and `/query/msgpack` (query.go:2612-3174) [R; every 400 below O unless noted]:

1. Freshness header (section 9). 2. `x-arc-decimals`. 3. Cluster forward decision (not ported). 4. Governance (429 + `Retry-After`).
5. Body parse. 6. SQL validation (section 4). 7. `x-arc-database` is a valid identifier. 8. No `db.table` when that header is set.
9. SHOW with freshness is refused. 10. SHOW is answered here. 11. RBAC on the parsed refs (403). 12. Deadline = governance or
`query.timeout`; **one deadline covers transform and execution**. 13. Freshness wait. 14. Enter the read gate. 15. Pin "now" (UTC, truncated to µs).
16. Transform (section 5). 17. RBAC again on the refs the transform actually emitted. 18. Register in the query registry, which sets `X-Arc-Query-ID`
(absent when there is no registry [O]). 19. Disconnect watcher. 20. Execute.

Quirk: governance runs *before* body parsing here, but *after* permissions on `/arrow`, `/estimate` and `/:measurement`. [R]

| Case [O] | `error` text |
|---|---|
| bad JSON | `Invalid request body: unexpected end of JSON input` (Go decoder text) |
| no body | `Invalid request body: Unprocessable Entity` |
| bad decimals | `invalid x-arc-decimals header "zz": use "exact" or "default"` |
| exact decimals off Arrow | `x-arc-decimals=exact is supported only for Arrow IPC and Flight SQL` |
| bad db header | `invalid x-arc-database header: name contains invalid characters (allowed: alphanumeric, underscore, hyphen)` |
| db.table plus header | `Cross-database queries (db.table syntax) not allowed when x-arc-database header is set` |

Identifier rule: `^[a-zA-Z_][a-zA-Z0-9_-]*$`, max 128 (query.go:1085). The default database is `default`.
`x-arc-decimals` is trimmed and case-sensitive; sending it twice is a 400 (decimal_mode.go:35). [R]

## 3. Response formats

### 3.1 JSON
Error or non-streamed body, with `Content-Length` [O]:
`{"success":false,"columns":null,"data":null,"row_count":0,"execution_time_ms":0,"timestamp":"2026-12-31T04:32:59Z","error":"..."}`

Streamed success, chunked, with `Vary: Accept-Encoding` [O]:
`{"success":true,"columns":["a"],"types":["int32"],"data":[[1]],"row_count":1,"execution_time_ms":0,"timestamp":"...","profile":{...}}`

- Key order: success, columns, types, data, row_count, `rows_capped:true`,`row_cap` (governance), execution_time_ms, timestamp, profile, `truncated:true`,`truncation_reason`.
- `timestamp` is request start, UTC, whole seconds. `execution_time_ms` is an integer.
- **Two string encoders.** Error, SHOW and estimate bodies use Go `encoding/json` rules, so `<`, `>`, `&` become `\u003c`, `\u003e`, `\u0026` [O]
  (also U+2028/2029 [R]). Streamed values escape only `"`, `\` and bytes below 0x20 (`\n \r \t \b \f`, else `\u00xx`); 0x7f, U+2028 and `<>&` stay raw [O].
- Flush every 1000 rows. After two batches Go encodes in parallel, up to 4 in flight (query_arrow_json.go:330) [R].
- Compression applies to streamed JSON and msgpack, never Arrow: zstd first, then gzip/x-gzip; `q=0` disables a coding [R; gzip O].
  In the port (`pkg/query/compress.blood`): each piece of about 64 KiB leaves at once, so rows arrive while the query runs and the time limit counts as before. zstd comes from `std.compress`. It makes gzip only as a whole, and several members in a row are read to the first one's end by some clients. So the port writes one member itself, with the fixed codes of RFC 1951: the answer is larger than Go's (about a third of the plain JSON of a series of numbers), and the content is the same **[diff]**. When a JSON answer fails in the middle, its end says so as without compression. When the client is gone or a MessagePack answer runs out of time, the end of the compressed stream is missing, so that a part is not taken for the whole.

Values (json_append.go:49):

| Type | JSON | `types` entry |
|---|---|---|
| integers, bool, NULL | plain; full 64-bit digits [O] | `int8`..`uint64`, `bool`; untyped NULL is `int32` [O] |
| DOUBLE, FLOAT | shortest digits, **never an exponent**: `1000000000000000000000`, `0.0000001`, `-0`, `1`; FLOAT widens first: `0.10000000149011612`; NaN/Inf → `null` [O] | `float64`, `float32` |
| TIMESTAMP(TZ), DATE | `2024-01-02T03:04:05.12Z` (fraction trimmed); DATE is midnight `Z` [O] | `timestamp[us]` (s/ms/us/ns), `date32` |
| TIME, INTERVAL | `03:04:05.000000`; `"{\"months\":1,\"days\":2,\"nanoseconds\":0}"` (a string) [O] | `string_encoded` |
| BLOB, BIT | base64 [O] | `binary` |
| UUID | text [O] | `utf8` |
| ENUM | text [O] | `unknown:dictionary<values=utf8, indices=uint8, ordered=false>` |
| LIST, STRUCT, MAP | a **string** holding JSON: `"[1,null,3]"`, `"[{\"key\":\"k\",\"value\":1}]"` [O] | `list`, `struct`, `map` |

Inside a nested string: struct keys are **sorted alphabetically**, decimals are quoted (`"1.5"`), timestamps have no `Z` [O].

Decimals (query_arrow.go:1158-1293, decimal_*.go): scale 0 → `int64`, otherwise `float64`, and `types` reports the cast type [O]. HUGEINT is DECIMAL(38,0) [O].
Float conversion: if |unscaled| < 2^53 and |scale| ≤ 22, divide by 10^scale; otherwise parse the decimal text (decimal_float.go:29) [R].
A scale-0 value outside int64 in the first batch → 400 [O]:
`decimal value beyond the int64 range: column "x" (DECIMAL(38,0)/HUGEINT) at row 0; cast it in SQL: ::DOUBLE (approximate) or ::VARCHAR (exact digits)`

In a later batch the body stays 200 with `success:true`, `truncated:true` and that text as the reason, except the column shows as `"..."` [O].
Quirk: once parallel encoding starts, the last good batch before the failure is dropped too (failure at row 9000 gave `row_count` 6144, not 8192, in 25 of 25 runs; at row 15000, 12288, not 14336). Earlier failures keep the full prefix (row 5000 → 4096) [O].
Pin "rows are a prefix, and `row_count` matches them", not the number.

### 3.2 MessagePack [O]
`application/msgpack`. A map in the same key order; `data` is one array **per column**. Map length 7, +1 with profile, +2 when capped [last two R].
Everything drains before headers are sent, so late failures still get a real status code [R].
Encodings: int64 always 9 bytes `d3…`, uint64 always 9 bytes `cf…`; other integers and counters use the shortest form; float32 `ca`, float64 `cb`; BLOB `bin`;
timestamps and DATE use ext -1 in 4-, 8- or 12-byte form; nested types are the same strings as JSON.
Error map: `success, error, execution_time_ms, timestamp` (4 keys).

### 3.3 Arrow IPC [O unless noted]
`application/vnd.apache.arrow.stream`, chunked, header `Trailer: Arc-Stream-Truncated, Arc-Execution-Time-Ms, Arc-Rows-Capped`. One flush per batch [R].
A normal stream ends with EOS and trailer `Arc-Execution-Time-Ms: 0`; the other two trailers appear only when set.
- Errors are only `{"error":"...","success":false}` (alphabetical keys).
- All fields are nullable. Batches follow DuckDB chunks (2048 rows). Unlike JSON, INTERVAL, MAP, LIST, TIME and ENUM keep native Arrow types.
- `exact` leaves scale-0 decimals wider than 18 digits as `decimal128(38, 0)`.
- No matching files: a schema with zero fields, then EOS. Empty result: schema, then EOS [R].
- Mid-stream failure while the client is still connected: write `FF FF FF FF 40 00 00 00 00`, no EOS, and the truncation trailer [R].
- Dictionary mode [R; output O]: decided on the first batch, which needs ≥256 rows; string columns with distinct values ≤ min(rows/4, 4096); int32 indices; the dictionary carries across batches.
- SHOW → 400 `SHOW TABLES/MEASUREMENTS is not supported on the Arrow endpoint; use /api/v1/query instead` (or `SHOW DATABASES …`).
- Bad compression → 400 `invalid x-arc-arrow-compression: must be zstd or lz4`.

### 3.4 Estimate
`{"success":true,"estimated_rows":1,"warning_level":"none","warning_message":"✅ Small query: 1 rows.","execution_time_ms":0}` [O].
Runs `SELECT COUNT(*) FROM (<sql>) AS t`. **Quirk: a DuckDB error is a 200** with `success:false`, `estimated_rows:null`, level `error`,
`Cannot estimate query: query failed: …` [O]. Validation and SHOW are 400 with the same shape [O]; timeout is 504 [R].
Levels, with thousands separators [R]: >1,000,000 `high`, >100,000 `medium`, >10,000 `low`, else `none`. Texts: query.go:6274-6598, verbatim.

### 3.5 GET routes
- `/measurements` [O]: `{"count":2,"execution_time_ms":0,"measurements":[{"database","measurement","file_count","total_size_mb","storage_path"}],"success":true}`;
  bad `?database=` → 400 `{"error":"invalid database parameter: …","success":false}`; an unknown one → empty list.
  Local storage only (others return an empty list), sorted, skips names starting `.` or `_` and Iceberg warehouse directories [R].
- Schema [O]: `{"database":"t","fields":[{"name":"time","type":"TIMESTAMP WITH TIME ZONE"},…],"measurement":"cpu"}`; 404 `No registered field schema for this measurement yet; it is built by ingest, or by POST .../schema/rebuild`.
  Rebuild: 202 `{"database","measurement","status":"queued"}` [O], 409 already queued, 503 queue full (query.go:1638-1689) [R].
- `/query/:measurement`: `database=default`, `limit=100` (0..1000000), `offset=0`, `order_by=time DESC`, `where`. Checks in this order: names, limit, offset, order_by, where, then 403, then 429 [R].
  Builds `SELECT * FROM db.m [WHERE …] ORDER BY … LIMIT n OFFSET n`, then transforms it. Validators: query.go:1129 and 1143, verbatim.
  Texts [O]: `Invalid limit: must be a positive integer up to 1000000`; `Invalid order_by: order_by contains invalid characters or format`; `Invalid where clause: where clause contains forbidden pattern: ;`.
- `SHOW DATABASES`: column `database` (plus `tier` while tiering is on and licensed: `hot`, `cold`, `cold,hot`, or `local` for a database without files [R]); directories without data are hidden unless they hold `.arc-database` [R].
  `SHOW TABLES|MEASUREMENTS [FROM db]`: database, table_name, storage_path, file_count, total_size_mb. A missing database gives zero rows [O].
  The port (`pkg/query/show.blood`) asks `auth.Access` first, for the database and then for each measurement, and asks storage only about what the caller may read. Deliberate differences:
  - It looks at `query.timeout` and at whether the client is gone before each database or measurement and at the end; Go Arc has no limit here. Listing the files of one measurement is not interrupted.
  - A database name in another spelling than on disk is a 400, as in a query, where the volume treats both as one name.
  - A measurement whose files cannot be listed is a 500 that names it. Go Arc counts what it can read, and the numbers are then too low.
  - Files whose names start with a dot are not counted, because storage does not list them for anybody.
  - `tier` comes from what the stores and the lists of cold files say at that moment, not from the rows of `tier_files`, which only a scan brings up to date here. `cold` stands also for a database that may have files there, as long as that is not decided. When the hot store cannot be asked about a database, `hot` is missing.
  - Not yet: registered databases, the Iceberg warehouse, a 503 when permissions cannot be read, and log lines.

## 4. SQL validation (query.go:3486-4044)

First failure wins, in this order [R; starred texts O]: length > `query.max_sql_length` bytes; replace Unicode spaces outside quotes with ASCII (`sql/unicode_space.go`);
*`SQL query is required`; NUL byte; unquoted backtick; reserved placeholders `__STR_ __IDENT_ __FROM_MASK_`; nested block comments; leftover Unicode space;
*`Multiple SQL statements are not allowed`; *`Dangerous SQL operation not allowed` (regex at 992-1036, verbatim); `U&"…"` identifiers;
*`Only read statements are allowed (SELECT, WITH, FROM, VALUES, PIVOT, UNPIVOT, SHOW, DESCRIBE, SUMMARIZE, EXPLAIN)` (tokenizer in read_statements.go:35);
*`File I/O function not allowed in user SQL: read_csv()` (3924-3962 plus `database.DeniedExtensionFunctions`, verbatim); dynamic-SQL functions (4008);
side-effect functions (read_statements.go:202); `histogram(` as a table; a string literal as a table; an invalid quoted identifier as a table.

All checks run on masked text, so words inside literals never match. Masking (`sql/mask.go`) replaces string literals with `__STR_n__` and quoted identifiers with
`__IDENT_n__`, and understands `''`, `E''`, dollar quotes and comments. Port it first, with Go's `mask*_test.go` cases; sections 5 and 6 depend on it.
More texts [O]: `SQL query exceeds maximum length (10000 characters; query.max_sql_length)`; `SQL query must not contain a NUL byte`; `Nested block comments are not allowed`;
`backticks are not identifier quotes in DuckDB; quote identifiers with double quotes ("name")`; `SQL must not contain the reserved sequences __STR_, __IDENT_ or __FROM_MASK_ outside a string literal or quoted identifier`;
`Unicode-escaped identifiers and strings (U&"...") are not allowed`; `Dynamic SQL function not allowed in user SQL: query()`; `Function not allowed in user SQL: getvariable`; `Table function not allowed in user SQL: histogram()`;
`String literal not allowed in table position (replacement scans are disabled); reference a table by name`. One trailing `;` is accepted [O].
`DESCRIBE db.table` passes validation but is not rewritten, so it fails in DuckDB with a 400 [O]. Keep that.

`pkg/arc_sql` is the port: `validate(sql, max_length)`. The caller passes the configured limit; Go accepts 1000 to 1 MiB. Deliberate differences:

- Keywords fold ASCII letters only. Go's `(?i)` patterns also read U+017F as `s` and U+212A as `k`. DuckDB folds ASCII only.
  One effect: `SHOW TABLES FROM` such a letter is not answered as a SHOW statement here.
- A quoted name after an empty one (`FROM "", "x"`) is checked too. DuckDB refuses an empty name, so the client gets a 400 in both; the text can differ.
- Nested WITH clauses are read in a loop and a run of `$` is walked once, so a statement at the 1 MiB limit is safe.

## 5. Transform to read_parquet (query.go:4047-5776)

Skipped if the SQL contains `read_parquet`, or has neither `from` nor `join`. Steps [R]:

1. Regular expressions: the port passes them on unchanged.
2. `time_bucket` and `date_trunc` → integer arithmetic (550, 656). `INTERVAL '1 hour'` becomes [O]
   `make_timestamptz(946857600000000 + ((epoch_us(time) - 946857600000000) // 3600000000 - CASE WHEN (epoch_us(time) - 946857600000000) % 3600000000 < 0 THEN 1 ELSE 0 END) * 3600000000)`. Months are left alone, as are columns containing `(`.
3. The port passes the WHERE clause on unchanged.
4. Mask literals, then mask `FROM` inside `extract/substring/trim/overlay` and `IS [NOT] DISTINCT FROM`; strip comments.
5. Collect CTE names and aliases (458; table_alias.go). The port also knows `AS [NOT] MATERIALIZED (`, and `"a"` and `a` are one name.
6. Replace table refs in this order: comma joins, `FROM db.t`, `JOIN db.t`, `FROM t`, `JOIN t` (regexes at 84-104, verbatim). Skip CTE names, function calls,
   and `read_parquet*`, `information_schema*`, `pg_*`, `duckdb_*`. Each ref becomes a NUL sentinel and all are expanded at the end (deferred_refs.go), so emitted paths are never rescanned.
7. Unmask.

Emission [O]: `read_parquet('<glob>', hive_partitioning=false, union_by_name=true)`, or a list with the **schema anchor first**: `read_parquet(['<anchor>', '<path>', …], …)`.
**Never drop `union_by_name`**: the anchor may hold the narrowest type, and without it DuckDB silently casts. Quotes in paths are doubled.
A ref whose name is used as a qualifier gets `AS "name"` (comma joins: [O]).
During a compaction, wrap as `(SELECT * EXCLUDE (__arc_file) FROM read_parquet(…, filename='__arc_file') WHERE __arc_file NOT IN (…))` [R]. The port does not: see section 8.1, "Files of a query".

Glob: `<root><db>/<m>/**/*.parquet` (storage/util.go:178). `_`-prefixed databases are refused.

Transform cache: 16 shards by FNV-1a, 10,000 entries, 60 s TTL, no LRU (a full shard drops up to 10 expired entries, else does not store).
Key `[headerDB:]<epoch>:<open-compactions generation>:<sql>`. Not stored when the result is volatile, the SQL is over 10,000 bytes, or the volume folds names (4069-4160; sql_transform_cache.go) [R].

## 6. Partition pruning (`pruning/`) [R; results O]

**Reading time bounds** (time_bounds.go:101). Only when the statement has exactly one `FROM`, one `WHERE`, no JOIN/UNION/INTERSECT/EXCEPT/WITH, no subselect, no comma join and
no top-level `OR`. Each top-level `AND` term may be `time OP operand`, `operand OP time` or `time BETWEEN a AND b`. Operands: string or TIMESTAMP literals,
`epoch_ms/make_timestamp/to_timestamp(n)`, `now() [± INTERVAL]` with second to month units, months clamped to month end.
- `<=` and the BETWEEN end add 1 µs; `to_timestamp` widens by 1 s; a literal with an offset spans both readings (wall clock and applied).
- Start only → end = now + 24 h, "assumed". End only → start = 1970-01-01, "assumed".

**Paths** (partition_pruner.go:570). Every hour glob `…/YYYY/MM/DD/HH/*.parquet` from the truncated start to the end, plus one day glob `…/YYYY/MM/DD/*.parquet` per day (compacted files).
Over 50,000 paths → no pruning. Day globs come from Go map order, so **do not pin list order across days**.
- Assumed end: list the tree and add partitions past it (open_end.go; more than 10,000 → no pruning).
- Keep only globs that match files. Local uses glob; object stores list parent directories with a 5 s timeout, and an unlistable day becomes `…/DD/**/*.parquet`.
- Nothing left → use the full glob. Only with `query.empty_range_anchor_scan` on (default off, needs `stable_schema`; cmd/arc/main.go:4400) may a **proven empty** range (exact, two-sided, ≤ 7 days, standard layout, listing ≤ 2 s old) read the anchor alone. By default a 2020 range answered 200 with columns, types and `"data":[]` [O].
- Current-hour file pruning (file_time_pruning.go:154): if the range starts in the current UTC hour, on local storage, expand that glob and drop files whose name time is before start − margin; cap 1000 files.

Caches: glob 30 s, partition 60 s, 10,000 entries each, swept every 30 s. Negative entries for the live hour (now − 5 min to now) are never cached.
Epoch = current hour, plus start and end hour for `now()` queries. Ingest and compaction bump a per-measurement generation (4096 FNV-1a stripes), which invalidates entries (publish.go).

## 7. DuckDB instance

**Startup order** (duckdb.go:797-1370) [R]: in-memory open with `allow_persistent_secrets=false`; pool size max_connections, idle limit 10 min; then `SET GLOBAL` memory_limit, threads, temp_directory
(created 0700), TimeZone='UTC', parquet_metadata_cache=true, enable_external_file_cache, preserve_insertion_order; object-store extensions and secrets; optional `spatial` (the only allowed name);
GeoParquet conversion off; ca_cert_file; then lockdown (sandbox.go:47): autoload/autoinstall off, `allowed_directories` (each with a trailing slash), `enable_external_access=false`, read back, and **fail startup if not applied**.

**Without `database.memory_limit` [diff].** Go Arc leaves it to DuckDB, which takes four fifths of the memory of the machine or container for queries. The port does the same from 7.5 GiB up. Below that queries get the memory less 1.5 GiB, and two fifths of it at least: 2.5 GiB of 4, 0.8 GiB of 2. With four fifths for queries the system ended the server at 4 GB when CSV imports ran beside heavy queries, because the rest of it needed more than was left. With less memory a query writes more of its work to `database.temp_directory`, and one that can't is refused for lack of memory. A value that is set is used as it is, less the part for Parquet imports (arc_import.md). Parquet imports and compaction jobs keep the memory they have with DuckDB's default. What is taken from the limit of the queries shrinks with it: a rewrite for a delete gets half of it, 256 MiB at least. The start logs the amount and the reason.

**Execution is materialised**, not streaming: prepare → pending → execute → fetch chunk (duckdb-go `statement.go:778`). So `error('boom')` at row 900,000 is a clean 400 on JSON and Arrow [O]. Keep this.

**Profile** returns `{"total_ms","planner_ms","execution_ms","rows_scanned","latency_ms"}`. Observed 54/0/54/0/0 for a 55 ms query, so planner, rows and latency look always zero here. Copy it. In the port: the header counts when it is exactly `true`, also with blanks around it, on `/query` and `/query/msgpack`. `total_ms` and `execution_ms` are the whole milliseconds from when the query has a connection to its first rows. That includes finding its files, which Go does before **[diff]**; the other three are always 0. Nothing is profiled, so the header costs no time. Arrow, estimates, `/query/:measurement`, SHOW, failures and the answer for a measurement without files have no profile, as in Go.
**Slow queries** (`query.slow_query_threshold_ms`): a query on `/query`, `/query/msgpack`, `/query/arrow` or `/query/:measurement` that was answered whole and took that long or longer is logged with level warn as `Slow query detected`, and counted in `arc_slow_queries_total`. The time is the one of the request with the sending of its rows, but without a wait for flushes. The line has `sql`, `execution_time_ms`, `row_count` and `token_name` (empty without authentication). `sql` is the text that DuckDB ran, in which strings and comments are `...`; numbers and quoted names stay. The files of a table are `getvariable('...')` in it, where Go has a list of masked paths **[diff]**, so neither names the table. As in Go, these are not logged: estimates, SHOW, HEAD requests, queries that fail, run out of time or lose their client, and a measurement without files, except on `/query/arrow`.

### 7.1 `pkg/duckdb`
The package comments are the reference. What the port relies on, each pinned by a test there:
- Each connection has its own C thread. The calling task waits on a pipe with `std.sys.Poll`, which frees its task slot.
- The waiting task sends the interrupts, every 500 ms until the statement ends (as duckdb-go `context.go:77`), so one can never reach the next statement.
- One statement per call: the shim refuses more than one, and a NUL byte. A `PIVOT` without an `IN` list, which DuckDB splits into several statements, works.
- Releasing a pooled connection ends an open transaction. Session settings stay: use a dedicated connection for them.
- A result is outside DuckDB's `memory_limit`, as in Go Arc. Governance's row cap bounds what is sent, not what DuckDB holds.
- DuckDB gives no chunk both at the end and when it fails to give one. `next` then asks the result for an error, and as a second check compares the rows it gave with the row count of the result. A streamed answer then ends with `"truncated":true` and that reason.
- `Error.kind` comes from the message prefix, as in Go. `message` is DuckDB's complete text.
- `lock_down` is a separate last step, after settings and extensions. It bounds files, not functions that change shared state. After `enable_logging` with a path outside the allowed directories, DuckDB fails every statement and ends the process when it closes, from a destructor that no handler can catch. Client SQL must pass section 4 first.
- Nested values arrive as typed children. The query unit writes them as arrow-go `ValueStr` text (section 3.1), **not** as DuckDB's VARCHAR cast, which prints `{'x': 1}`.

## 8. Errors, timeout, disconnect

Text [O]: `arrow query failed: <DuckDB text>` with everything from `\n\nLINE 1:` cut. `sql/clienterr.go` [R]: at most 5 lines and 1000 characters plus `…`, storage paths replaced by `<path>`.

| Condition [R unless marked] | Status |
|---|---|
| Parser, Binder, Catalog, Conversion, Invalid Input [these O], and the other statement classes (query_error_status.go:10) | 400 |
| IO, HTTP, Network, Connection, Out of Memory | 503 |
| anything else, corrupt files | 500 |
| no files match a whole-measurement glob: `"columns":[],"types":[],"data":[]` [O] | 200 |
| a file vanished mid-query (retention, compaction, delete) | 503, `Retry-After: 1` |
| deadline / shutdown | 504 `Query timed out` / 503 `Server shutting down` |
| cancelled, Arrow route | 500 `Query cancelled` |
| transform (4532): timeout / cancelled / cold tier missing / provenance / other | 504 / 503 / 503 / 500 / 400 |
| gate, only in a cluster, so not ported: `cluster_state_not_synced` / `replication_catch_up_in_progress` | 503, `Retry-After: 1` / `5` |

Disconnect (query.go:1243, query_disconnect.go:18) [R]: every 250 ms, a non-blocking socket peek; EOF cancels the query, pending bytes stop the watch (pipelining).

### 8.1 `pkg/query`: what is there and what differs

**Stores on S3** (`Settings.object_stores`). DuckDB reads them with its extension `httpfs`, which is not part of the library.

- The extension is loaded before the lockdown, and only when there is such a store. The server never downloads it. It takes `httpfs.duckdb_extension` beside its own executable, which `scripts/fetch-httpfs.sh` makes, else the one that is installed in DuckDB's folder, and never one in the working directory. When that file cannot be loaded, or there is none, the start fails (with a cold store only while tiering is on) with a message that names the version, the platform, the file and the script. A broken file beside the server is not replaced by an installed one. DuckDB takes only a file with a signature of its makers; one changed byte is refused **[run]**. Go downloads it over plain HTTP when it is missing, and also loads `aws`, for keys from the environment and roles **[diff]**.
- The keys are a secret in memory with the scope `s3://bucket/prefix/`. The longest scope wins, and two stores with the same one are refused. With `lock_configuration` the keys can still be replaced (`set_secret`). An error about them never repeats what DuckDB says.
- `httpfs` copies keys from `AWS_*`, and the endpoint, the KMS key and "requester pays" from `DUCKDB_S3_*`, into settings, and takes a proxy with its password from `HTTP_PROXY`. All of these are emptied before the first query **[run]**. The secret names its own region, endpoint, style and TLS.
- curl inside `httpfs` reads `http_proxy`, `HTTPS_PROXY` and `ALL_PROXY` by itself, and no setting stops that **[run]**. The server writes without a proxy, so it does not start with a store on S3 while one of them is set for its scheme.
- Only the scope can be read: other prefixes, also one that starts with the same letters, other buckets and `https://` are refused **[run]**. This check of DuckDB does not see through `..`, and what follows a `?` in a name is taken for settings, so each name in a listing is checked before its path goes into a query. One with `* ? [ ] { }` is a 503 that says so, never a gap in the answer: Go puts a pattern of the whole table into the query and reads such files **[diff]**. Names that no key can have, such as one with `..`, are not in a listing at all ([storage.md](storage.md)), as with local storage; a table with only such files is an error and not empty.
- A listed file that is gone when DuckDB opens it (HTTP 404) starts the query again, as with local storage, and after three starts it is a 503 with `Retry-After`. Other failures of the store are a 503 without its address, bucket or keys.
- **A data file that DuckDB has in memory costs no request.** By itself DuckDB asks the store whether the file is still the same: one `HEAD` for each file, in every query. When all data is on S3 it does not ask (`validate_external_file_cache = 'NO_VALIDATION'`), and the server puts a hash of version, size and time from its own listing into the path: `s3://bucket/k.parquet?s3_requester_pays=false&s3_requester_pays=<16 hex digits>.parquet`. A file with another content has another path, so it is read. DuckDB does not document that it takes the first of two values and does not send them; `scripts/file_versions.py` checks both, and has to pass before DuckDB is upgraded **[run]**. There is no setting for "requester pays" that this could override.
  - **Data files must not be changed in place.** DuckDB reads a file a part at a time. When somebody replaces one during a query, the answer can have parts of both contents, without an error; the next query is right again, except for the times of a file that the server has written itself: it goes on leaving it out by the old ones until the next start, see "Files of an hour" below. The server itself never uses the name of a data file for a second content: `scripts/lossy_store.py` checks that for the writes of the kill, compaction and delete tests on S3.
  - Row deletes and retention read the files by the same paths.
  - **Schema files** (`_schema/`) are replaced under their names, so DuckDB never reads them from the store. For each query the server gets the whole file, with one `GET` up to the block size, and gives DuckDB a file on the disk, `<database.temp_directory>/arc_schemas/<server>/<SHA-256 of the content>.parquet` (0600, in a directory with 0700). One that was replaced goes after an hour, or after `query.timeout` and 5 s when that is longer (a query that runs longer, because it has no limit or a longer one of its own, can lose it and then starts again or gets 503); all of them go when the server stops. What a killed server left goes at a start a day later. When the store does not give the file, or it cannot be written, the query gets 503: without it the columns could be others. With `delete.enabled`, `database.temp_directory` must not hold `*`, `?`, `[` or `\`, or the server does not start.
  - Seen from outside: the column `filename` has this path **[diff]**. `filename LIKE '%.parquet'` finds the same rows as before, a comparison with the whole name does not. Errors and logs have no such path, `EXPLAIN` does.
  - With data on a disk it stays off, also with a cold store on S3, and so it does with two stores on S3: DuckDB would then also use what it knows of local files.
  - **A cold store beside local data**: DuckDB keeps size, ETag and time of each object that it has read until the server ends (`enable_http_metadata_cache`), and asks once for them, with one `HEAD`. A query that is repeated sends no request for what is in memory, also one that reads files on the disk too; without the file cache (`database.external_file_cache = false`) it sends only the `GET`s. Local files are checked as before **[run]**.
    - It holds because a name of an object there stands for one upload ([tiering.md](tiering.md), section 1). Which objects a query reads comes from the lists of this server and never from that memory, so an object that was given up, removed or taken from a list is in no later query.
    - **What somebody else does to an object by hand goes unnoticed** while its parts are in memory: a query still gives the rows of an object that was replaced or deleted. It also answers while the store does not, or no longer takes the keys.
    - When a part has to be read, a missing object is a 503. A replaced one makes a query fail with 503 and is read anew by the next. But a shorter one can fail in every query until the server is started again: the store answers 416 when a part lies behind its end, and DuckDB goes on with the old size then **[run]**. So start the server again after changing objects by hand. After a start nothing is remembered.
    - A continuous query reads by it too, and stores its result. So after changing an object by hand, start the server again, and then run the continuous queries again over the time of that object.
    - A row delete never decides by it. Its statements run on a connection of their own with the setting off (`ask_store_anew`; the setting is the only one in `allowed_configs`), so each of them asks the store about each object. They read it under a name of their own (`for_deletes`, a parameter that DuckDB does not send), because DuckDB keeps parts of files by name and compares versions only when it opens one: so what a query has in memory never gets into a count, and a delete takes nothing from the memory of queries. An object that somebody replaced is counted as it is now, and a query that is repeated after it still sends no request **[run]**.
    - Moving files does not rely on it: a copy is checked with the server's own requests and not by DuckDB.
    - This memory has no limit and grows with the number of different objects that were read since the start, by about half a gigabyte for a million (461 bytes for each in a small program with the same map on a Mac). It does not count for `database.memory_limit`.
  - **The first read of small files costs one `GET` each**, instead of a `HEAD` and two `GET`s. Four connections beside the pool have DuckDB's setting `force_download`, made before the settings are locked; in everything else they are like those of the pool. A query runs on one of them when all its files are on S3, none is larger than 1 MiB, all together are at most 32 MiB, and one is free; otherwise it reads in parts as before. It keeps its place in the pool meanwhile, so `database.max_connections` still bounds how many run, and the metrics count the pool only.
    - DuckDB keeps the parts that the query used. The same query again costs nothing, on either kind of connection; one that needs another column asks again.
    - A query for one narrow column gets every byte of these files, up to 32 MiB, and not only that column. That counts where traffic costs money.
    - What is loaded this way is in memory that DuckDB's `memory_limit` does not count, until the query ends. So one query may load at most a 64th of that limit, and the four together a 16th: 32 MiB of files each from 2 GiB on. While a file arrives there are two copies of it, so it is a little more than the files.
    - The sizes are those of the server's listing. When somebody else replaces a file after it, the new content is read whole and of one version, and nothing bounds its size then.
    - Continuous queries, row deletes and retention always read in parts, and so does every query with `database.external_file_cache = false`.
  - **A large file among small ones**, as on a day that is not over: the small ones are read first, whole and by a statement of the server (`bit_xor(hash(COLUMNS(*)))`), on one of these connections. Then the query runs in parts and finds them in memory. This is done when at least four small files for each of DuckDB's threads are new to the server, in all tables of the query together. A table with fewer new ones than threads is left out, and of more than 32 MiB the newest are taken. With fewer files the extra round takes longer than it saves.
    - The server remembers up to 65,536 files that it has read ahead, by path and version, and looks at the newest 10,000 of a table. Files that came one at a time and were read in parts are not among them: once they are enough, they go through the extra read too, which asks only for what DuckDB does not have. When DuckDB has dropped one from memory meanwhile, the query reads it in parts, as it does with files that another query is reading ahead at this moment.
    - All columns are read, so that the next query for another one sends no request. A query that needs few of them or few rows, as with `LIMIT 10`, pays for that with the bytes of all these files, and with files near 1 MiB it can take longer than in parts. `EXPLAIN` reads them too.
    - For each table it may take a quarter of the time that the query has left. When that is over, the query goes on in parts.
    - When the store fails in this read, or the query is cancelled, the query ends as it would by itself. Any other error, such as a damaged column that the query does not need, is a line in the log, and the query goes on.
  - The size of the files decides, not what is in the cache already. So four queries that need nothing from S3 can hold all four connections, and a first read that comes meanwhile takes three requests for each file. Nothing shows that.
  - Memory does not grow with the versions: DuckDB drops the oldest within its `memory_limit`.
- `duckdb_secrets()` shows the key id but not the secret or token. SQL of clients may not call it, nor `which_secret`, `duckdb_settings` and `current_setting`.
- `ca_cert_file` replaces the certificates of the system for all of these stores. It must be an absolute path to a file with certificates in PEM form and nothing else. Certificates are always checked: one from an unknown authority or for another host is refused **[run]**.

`query.routes` and `query.handle(engine, mut req)` answer `POST /api/v1/query`, `/api/v1/query/msgpack` and `/api/v1/query/arrow`, with the same checks, and the routes of sections 3.4 and 3.5. `query.open_database(settings)` applies every setting, then the lockdown, and then `lock_configuration`: from then on DuckDB refuses SET and RESET of a setting, on every connection, also those of the server itself. It is a second barrier behind the check of the statement, not a replacement: USE, some PRAGMAs and `enable_logging()` still work under it. `Settings.lock_settings` turns it off for a database that runs no SQL of clients. The list variables still work.
`arc_sql.plan` finds the stored tables of a statement (section 5, steps 2 to 7), and `pkg/storage` gives the pattern of each.
A statement that names more than 5,000 tables is a 400, which Go does not have: the work for each table before DuckDB runs is not under the time limit. So is one whose strings hold too many quotes for its length: the square of their number times the length may be at most 10^13, which allows 21,000 in a statement that is one string and 3,000 in one of 1 MB. DuckDB writes strings out to name columns, in a time that grows with that square, and again for each use of a `WITH` name. With the default `query.max_sql_length` neither can happen. DuckDB plans a statement before it looks at the time limit. A join of 900 tables can so take a few seconds more than `query.timeout` (at about 1,000 DuckDB refuses it), and with a raised `query.max_sql_length` so can a statement that uses a `WITH` name very often: 1 MB with 110,000 uses took 12 seconds, and 23 with as many quotes as are allowed.
`app/units.blood` mounts the route and reads the `database.*` keys, `query.timeout` and `query.max_sql_length`.
Metrics (`pkg/query/outcome.blood`): each request counts once, when its answer is handed to the connection; what the system still holds then can get lost unseen. A refusal before DuckDB runs is an error only, and one that comes before the checks of the query because of the freshness header (section 9) counts only under its reason. A run also counts as an execution, with its time; a statement that DuckDB cannot parse is a failed run. An answer that breaks off is a failed one. SHOW counts as a request, and as an error when it is refused. A request that finds no room is a request and an error.
Differences from Go Arc: a SHOW whose storage fails is an error. A time limit that ends an answer does not count as a client that has gone. A client that goes counts once, under `arrow_json` while a JSON answer is sent, always under `arrow_ipc` on the Arrow route, and else under `sql_json`. A SHOW that the Arrow route refuses because it has no form for it is no error there either.
The pool opens all its connections at the start, so `arc_db_connections_open` is always the maximum and the idle ones are more than in Go Arc, which opens them when they are needed. Connections outside the pool are not in it. A wait counts when it is over. The numbers are read at one moment, up to 250 ms before, and written one after the other, so a scrape in between can see two moments, as in Go Arc.

**Leaving out files by time** (`pkg/arc_sql/times.blood`, `pkg/query/times.blood`). Nothing builds paths, looks for directories or keeps a list between queries: a query lists the files of a table, and one is left out when the hour or day that its directory stands for lies outside the times that the statement asks for. With the data on a disk such a directory is not read either, so what a query of the last hour costs grows only with the years and months of its table, not with its files. All files are listed when the statement has no start time, when the table has no anchor, when the disk has no file for the times (also if cold storage has some), and always on S3.

What is said about a directory counts for everything below it: a file in `YYYY/MM/DD/other/` or `YYYY/MM/DD/HH/other/` is left out with the day or the hour. Arc writes none there; only files that somebody else put there, or a restore of a backup that had them, can be in such a place. A statement without a start time reads them. A DELETE reads the same files as a query with its condition. Files directly in the directory of the table, of a year or of a month, and in directories with any other name, are always looked at.

- The bounds come from DuckDB's own syntax tree of the text that runs, and DuckDB works out their values. They are `time` compared with `= > >= < <=` or BETWEEN to constants, casts, `now()`, intervals, `date_trunc`, `epoch_ms`, `make_timestamp` or `to_timestamp`, in the parts of a WHERE clause that all must be true.
- They count for a table that alone stands in FROM, also inside a subquery, a WITH or one side of a UNION, where Go gives up **[diff]**. A table that is used more than once gets the times of all uses together. In a join nothing is left out yet, as in Go.
- An end alone leaves nothing out, as in Go, where such a range begins in 1970 and has too many paths. A damaged file outside of it is then reported (golden `delete/time-in-the-path-off`).
- A table without a schema anchor is read whole **[diff]**: its files alone say which columns there are. If one of them is left out, a name can stand for something else, and Go then gives another answer.
- With `USING SAMPLE` or `TABLESAMPLE` nothing is left out: DuckDB takes the sample before it filters.
- A text with an offset is another time for a column with a time zone than for one without, so both count. `now()` is asked before the statement runs, so as an end it does not count. As a start it can only be too early, except when months or years are taken from it: the same month before March 28 to 31 ends on February 28. Then the start is a day earlier. `now()` is taken 5 s earlier, for a clock that is set back between the two moments; by more than that is not covered.
- What is not understood reads more files, never fewer. A file in a directory of another form is read, unless that lies below a day or an hour that is left out. Rows are taken to be in the directory of their hour or day, as the server and compaction write them; Go relies on this too. `time` is taken to be a timestamp in microseconds, as both write it.
- When no file is left, all are read, as in Go: they give the answer its columns.
- **Files of an hour** (`query.file_time_pruning`, on by default) are left out by the times of their rows, and not by their names as in Go **[diff]**: rows with a time ahead of the server's clock are found at once. Ingest notes for each file that it stores the first and the last time of all its rows, and a number for its columns: their names, types and order (`pkg/ingest/file_times.blood`). It holds 262,144 files in memory; the oldest go first, and after a start there are none. Files of a compaction, a delete or a continuous query are not noted, nor those that others put there or whose write had no certain end. What is not noted is read.
- Of the noted files with the same columns, the first by name is always read, also when none of its rows can match: so a statement sees the same columns, types and order as with all files. Times count only when the anchor's `time` is a timestamp, and a bound is taken one microsecond wider. With a file of somebody else whose `time` is text, DuckDB compares texts, and a condition then finds more or fewer rows with the setting than without it. Nobody should put such a file there.
- A statement with `file_index` or `COLUMNS` in its text leaves out directories only: DuckDB numbers the files that it reads.
- A restore forgets all notes, because a file of the backup can have the name of a noted one. A delete or a compaction writes under a new name.
- A delete and its dry run take their files with the same function.
- `query.file_time_pruning_margin_seconds` and `query.empty_range_anchor_scan` have no effect, and the start says so when one of them is set. The metrics `arc_query_file_time_pruning_*` stay 0.

**Estimate, measurements and schemas** (`pkg/query/measurements.blood`, `pkg/arc_sql/clauses.blood`), as in sections 3.4 and 3.5, with these differences:

- `/query/:measurement` and the estimate go the way of every other statement: the text that runs is the one that is checked. An estimate is wrapped before that check. The `where` of a measurement can hold a query of its own, and each table in it needs the permission.
- `/measurements` lists an object store too, where Go answers with an empty list **[diff]**. When storage fails for one database or measurement, the whole answer is an error; Go leaves it out or says that it has no files **[diff]**. A measurement that is only in cold storage is listed as in SHOW TABLES, and while nobody can tell which ones have files there the answer is a 503. `query.timeout` holds here too **[diff]**.
- The schema route reads the stored anchor each time and never writes one. On a volume that does not tell some spellings apart, a name in another spelling than the stored one is a 400, or a 404 when only the anchor is left; Go shows the columns **[diff]**.
- All of these routes are under the rule for too many requests. An estimate is a 503 also while a compaction manifest is unreadable, and when a file is removed while it runs **[diff]**. Any other DuckDB error stays a 200.
- An estimate of a PIVOT without an IN list is refused in a 200: such a statement can be checked only when it is the whole text **[diff]**.
- Counters: `/query/:measurement` counts as a query. The other routes count no request and no success. Every refusal of an estimate counts as an error, except for the freshness header, which has its own counter as in Go; Go leaves out some, such as a statement that is not allowed **[diff]**. A refused listing counts as an error, the schema route never counts. A HEAD request for a measurement that succeeds counts as a success with its rows; Go books it as an error, though nothing failed, and does not tell when it reached a row limit **[diff]**.
- Neither an estimate nor a HEAD request is in the list of running queries, as in Go.

**Ordering a schema file**

- `POST .../schema/rebuild` only gives an order, which `pkg/ingest` carries out later (ingest.md, section 5c). It answers 202 also for a measurement that does not exist, as in Go: the work finds that out. The stored file is not read before the answer, and an object store is not asked at all, so one that hangs does not hold the request. The database name `_schema` is a 400: its files are no data. Go takes the order **[diff]**. On a volume that does not tell some spellings apart, a name in another spelling than the stored one is a 400, where Go says 202 **[diff]**. That comes before the 404 for `query.stable_schema`.

**A store on S3 that does not answer** (`pkg/query/httpfs.blood`, `Engine.cold_reads`):

- DuckDB's `http_timeout` is 5 seconds instead of 30 **[diff]**. It is the longest time without data, for the first byte too; a slow but steady answer can take longer. DuckDB tries four times, so a statement ends after about 20 seconds instead of 120. Nothing else ends such a request: not `query.timeout`, a cancel, or a client that has gone. With two minutes, the server could not end within `server.shutdown_timeout` and close its log in order. A store that needs more than 5 seconds for a first byte gives an error here and an answer in Go.
- A query that has passed its limit or was cancelled says so, also when the request ends later with an error of its own.
- At most half of the connections read files in cold storage at once **[diff]**: one for continuous queries, the others for the query routes, which have at least one. With one or two connections that can be all of them. One more such query gets a 503 with `Retry-After`, without waiting, since it already has a connection. A DELETE has a connection of its own and does not count. Only a query that reads a cold file after the choice by time counts, also when it reads them for the columns alone because no file has a time in the range. The log has a line for each such refusal.
- A bucket that does not exist is named as the reason, if the store says so; SeaweedFS answers as for a missing file. A single missing file is a 503 too, and the log says which settings to look at when it is so for all files.

Not yet: the hooks of section 10. The transform cache is left out on purpose: checking and transforming a statement takes about 0.03 ms, and 0.5 ms for one of 10,000 bytes, the longest that Go Arc caches (an Apple M-series processor, `-O3`).

Before anything is read, `auth.Access.may` is asked for every stored table of the plan; a refusal is a 403 with `access denied: no read permission for <db>.<measurement>`.

The schema anchor `_schema/<db>/<measurement>.parquet` stands first in every `read_parquet` call when the file exists (`query.stable_schema`). Ingest writes it; the service `query.Anchors` finds it. Go gives DuckDB a cleaned copy in the temp directory. Here DuckDB reads the stored file, which ingest cleans in storage when it first reads it. The app answers `query.Anchors` from `ingest.Schemas`: a file that cannot be decoded counts as none, and a flush of a narrower type narrows the anchor.

A measurement without files is a 200 with no columns and no rows. A stored file that vanished while the query ran is a 503 with `Retry-After: 1`.

A MessagePack answer holds each column whole, so its rows are read and encoded before the first byte is sent, as in Go. Its size is limited by nothing but memory, also as in Go. The connection to DuckDB is free before sending starts, so `database.max_connections` does not limit how many such answers are held: an answer keeps its memory and its place among the running and waiting queries until it is sent. When `query.timeout` passes, the grace period of a stopping server ends or the client leaves while it is sent, the connection closes without the last chunk: there is no field that could say so. An HTTP/1.0 client sees that the map is not complete. An empty BLOB is an empty `bin`, never nil.

The JSON answer is sent as the rows are read, in pieces of about 64 KiB. A failure before the first rows has its own status. After that the answer stays a 200 and ends with `"truncated":true` and the reason: the time limit, a stopping server, a value that JSON cannot carry, or rows that DuckDB failed to give. The connection to DuckDB is held until the answer is sent, as in Go; `query.timeout` covers sending too and is checked between the pieces, so a slow reader holds it until the limit has passed and the client has then taken about one more piece, or taken nothing for `server.write_timeout`. Go has one write deadline for the whole answer instead. With `query.timeout` 0 there is no such limit. A client that takes nothing for `server.write_timeout`, or that left, is cut off without the last chunk.

The Arrow answer (`pkg/query/arrow.blood`, and `flatbuffer.blood` for the metadata of its messages) is written here and not with the Blood package `arrow`, which has no maps and intervals. Each chunk of DuckDB is one batch, sent at once. A chunk that would need more than 32 MiB is sent in several batches, which Go does not do: DuckDB holds a list once for many rows, and Arrow writes it out for each, so a short statement could take a lot of memory. A row above 1 GiB ends the stream. The first chunk is checked before the answer starts, so a value beyond 64 bits there is a 400. A later failure ends the stream with the nine bytes of section 3.3 and the reason in `Arc-Stream-Truncated`, as printable ASCII. A reader without trailers sees a stream that is cut in the middle of a message. HTTP/1.0 has no trailers. The connection to DuckDB is held until the answer is sent, as for JSON, and the time limit is checked before each batch and between pieces of 64 KiB. An answer that is stopped between pieces ends inside a message, without the nine bytes, and has the reason in the trailer.
A dictionary is sent whole each time it grows, as in Go; the warning above 65,536 words is not there yet. Names of more than 16 MiB together are a 400. pyarrow reads values up to about 30 to 60 levels deep, less than the limit of 64. The offset of a TIMETZ is lost, as in Go.

Tables are checked against DuckDB's parser before a statement runs (`query.check_tables`, `arc_sql.check_tree`). The text is the one that DuckDB runs, after all rewriting.
Each source of rows in its syntax tree must be a name that WITH defines there, a `read_parquet` call with a list variable or paths, and options, that Arc wrote, or one of the functions and catalog views listed in `pkg/arc_sql/parsed.blood`.
Everything else is a 400, in DuckDB's words where it has some. A test compares the list with what the linked DuckDB offers. `query.run_checked` does both steps; whatever else runs client SQL calls it or `check_tables`.
Its cost grows with the text: milliseconds at the default `query.max_sql_length`, but up to about 1.4 GB of memory for a text of 1 MiB. So texts above 10,000 bytes are checked only while all of them together have at most 1 MiB; the others wait, without a DuckDB connection. Waiting and checking count for `query.timeout`, and end when the request is cancelled. The length is that of the text which is checked, after Arc's rewriting. Each name of a table becomes a `read_parquet` call of about 90 bytes, so a statement that names thousands of tables grows several times. A text longer than the whole budget is checked alone, and needs more: 2.5 GB was seen for a client's 1 MiB of `FROM a UNION ...`.
The peak memory of the server while 1 MiB statements are checked, macOS arm64, with the budget and without it:

| Statements at once | Without | With the budget |
|---|---|---|
| 1 | 2.1 GB | 1.4 GB |
| 2 | 4.2 GB | 1.4 GB |
| 6 | 8.0 GB | 1.4 GB |

The tree was also made smaller between the two. The server warns at the start when `query.max_sql_length` is above 150,000, with the memory that one statement can need.

Files of a query (`pkg/query/files.blood`). DuckDB lists a pattern again when it executes, and while a compaction job is not over each row can be in storage twice. So a query fixes its files:

1. It gets a connection, and the statement passes the check. The text names a list variable, `read_parquet(getvariable('arc_files_0'), …)`, one for each table however often the statement names it.
2. It enters `compaction.Readers` with all its tables, so that no job deletes a file it reads.
3. For each table it asks `compaction.OpenJobs` for the view, lists the files, only those of the statement's times where it can (see "Leaving out files by time"), and asks again; when the answers differ it repeats that. A view that refuses is a 503 with its text and `Retry-After: 1`. Files in cold storage come with the view: see `tiering.md`, section 1.
4. The variable gets the anchor, then the listed files without those that the view leaves out, sorted by path. A table without files, or with all of them left out, gets a pattern that matches nothing, so that DuckDB says that there are none, if it comes to read the table at all. When only some tables of a statement are without files, an empty answer would be wrong. Such a table is read as its anchor alone, which has its columns and no rows; without an anchor the query is a 400 that names the table and says to write to it once or to leave it out. That comes after the permission check. A table counts here also when the statement does not use it. When no table has files, the answer is an empty 200, as in Go Arc, also when the statement has rows from elsewhere, such as `SELECT 1 UNION ALL …`. Before a table counts as empty, DuckDB is asked whether it sees files there. If it does and storage still lists none, the query is a 500: the directory is a link, or no name in it is allowed.
5. It runs, and leaves `Readers` once the result is complete, before anything is sent. A slow client holds up no job.

A file can still go: a job waits only for the time limit of queries and 5 s, and deletes by others do not wait yet. Then the query starts again, three times in all and within its one time limit, and after that it is a 503 as before.
Differences from the pattern: files with a name that storage does not list (it starts with a dot, or cannot be a key) are not read when others are there. A linked directory below that of the table is not followed; DuckDB's pattern skips it too. The order is that of the paths, where DuckDB's own is by directory level; it decides the order of columns without an anchor, and of rows without ORDER BY. The limit is not checked while one table is listed.
At the start of the server queries of stored tables are a 503 until `compaction.run_background` has seen that no compaction job is left.
Listed files cost about the same as the pattern up to 5,000 files of a table, and about 1.5 times as much at 20,000 (tiny files, one machine under load).

Deliberate differences:

- DuckDB has no syntax tree for a PIVOT without an IN list. It is taken when it is the whole statement, also after WITH or EXPLAIN, its source is one table or subquery, and no query or set operation stands after ON. Anywhere else it is a 400.
- Catalog views and functions about databases, indexes, settings, time zones and the optimizer are a 400 (`duckdb_databases()`, `duckdb_indexes()`, `duckdb_settings()`): one is on the list only when no column shows anything about stored data, settings, paths, secrets, connections or other queries. `pg_database`, `pg_am` and `pragma_version()` are, because clients ask for them when they connect.
- An unknown table is refused in DuckDB's words, but without its "Did you mean" line, and also in a WITH query that nothing uses.
- Tables that stand after thousands of WITH names are a 400 once they need 5,000,000 comparisons.
- A UNION is `[member,value]`, with the number of the member from 0 on, as text in JSON and MessagePack and in place inside other values; it is null when the value is. Inside other values, a union whose member is a union is never null but `[0,null]`. Its type is `unknown:sparse_union<n: type=int32, nullable=0, …>`, the text of Go's Arrow library. Arrow has a sparse union. With more than 128 members it is a 500, as in Go [O]. GEOMETRY (as little-endian WKB) and BIGNUM (as DuckDB keeps it) are bytes, as in Go: `binary`, base64 in JSON, and in Arrow with the extension names `geoarrow.wkb` and `arrow.opaque`, which are missing on the direct keys and values of a map [O]. A GEOMETRY with a CRS is a 400 in Go; here it is answered, and Arrow has its name as `crs` in the parameters **[diff]**. VARIANT is a 400, as in Go.
- `'-infinity'::TIMESTAMP_S` is written as DuckDB's infinity, not as the year that Go's overflow gives.
- The server does not start when `database.extensions` is set: the linked DuckDB has no `spatial`.
- There are at most 64 DuckDB connections, because each has a thread of its own and all are opened at the start. Zero and less mean 64, where Go has no limit. A larger number is 64 too, with a warning.
- At most 128 requests more than there are connections run or wait at once. The next one is a 503 with `Retry-After: 1`; in Go it waits until its time limit. Each of them holds a worker, and 16 workers stay free for all other requests. Of these, writes that wait for `ingest.max_write_bytes_in_flight` keep at most 8.
- A query always ends when its client leaves. `query.cancel_on_client_disconnect = false` gives a warning at the start.
- `database.thread_count` is at most 1024, with a warning.
- Spill files older than a minute are removed when the engine opens, as in Go, but without a log line. Younger ones can still be in use, and to remove such a file makes its query fail. So the server remembers them, and removes those that have not changed a minute later. Go leaves them until DuckDB closes, if a query has spilled by then, or a later start. Each server needs a `database.temp_directory` of its own: DuckDB gives its files the same names in every process, and a file that another server wrote and then only reads looks unused.
- `open_database` refuses relative paths and zero connections. Go makes paths absolute first; here the unit that reads the configuration must do that, and refuse roots such as `/` and `/etc` (main.go:679).
- `database.allocator_background_threads` is DuckDB's setting of that name. Go also sets the allocator again later on (`allocator_purge`).
- A table name with a character beyond ASCII is no measurement: it goes to DuckDB as it is, and so do all bytes after a comment.
- A storage fault other than a bad name is a 400 without the path.
- `open_database` refuses directories that hold one of the characters `*`, `?`, `[` and `\`.
- A `time_bucket` width beyond 64 bits of microseconds stays a `time_bucket` call.
- A value with more than 64 levels of lists, arrays, maps and structs is a 400. This limit is the port's own.

Limit: DuckDB does not react to an interrupt while it plans, so a statement with hundreds of nested lists can answer its 504 some seconds late.

### 8.2 Query management (`pkg/query/tracking.blood`, `management.blood`)

`GET /api/v1/queries/active`, `/history` and `/:id`, and `DELETE /api/v1/queries/:id` (query_management.go, queryregistry/registry.go) [R]. All need an admin.
The routes exist when `query_management.enabled` is set and the license has `query_management` at the start; else they are a 404, a warning says why, and nothing is tracked. When the license ends later they are a 403.
- A query is tracked from the moment that it would run, so also while it waits for a connection: refusals before that and SHOW are not. Its answer has the header `X-Arc-Query-ID` on all three query routes, also when it fails.
- An end is `completed`, `failed`, `timed_out` or `cancelled`. The error text has what stood in quotes as `...`. `client disconnected` and `server shutting down` stand with `cancelled`; a cancel through the API has no text.
- A cancelled query answers like one whose client left: 500, or a stream that ends early. It does not count as a client that left, where Go counts it as one when the answer is already being sent: nobody has left, and the counter is there to find clients that do.
- `query_management.history_size` ended queries are kept (default 100, also for zero and less), in memory, with their whole SQL.
- `/history?limit=`: 50 by default and for anything that is no number above zero, at most 1000.
- DELETE of a query that has ended is a 409 `Query already <status>`; of an unknown one a 404.

Differences: `/active` is sorted by start. Times are in UTC. When a client leaves and a cancel comes before the query has stopped, the cancel is a 200; in Go it is a 409. `forwarded_to` and `partition_count` never appear: the units behind them do not exist here.
There is no comparison with a running Go Arc, because it needs a license.

## 9. Config (config.go:2853-3181) [R]

| Key | Default |
|---|---|
| database.max_connections | 2 × CPUs, clamped to 4..64 |
| database.memory_limit / thread_count | "" / 0 (DuckDB decides; in the port queries get less below 7.5 GiB of memory, section 7). In the port queries get less than a limit that is set: a quarter, at most 512 MB, is for Parquet imports ([arc_import.md](arc_import.md), section 4) |
| database.temp_directory / extensions | `./.tmp` / [] |
| database.preserve_insertion_order | false |
| database.external_file_cache | `auto` (on with a store on S3, off otherwise) |
| database.allocator_background_threads | true |
| query.timeout | 300 s (0 = none) |
| query.cancel_on_client_disconnect | true |
| query.slow_query_threshold_ms | 0 (off, as is a negative number): see section 7 |
| query.max_sql_length | 10000 bytes |
| query.file_time_pruning / _margin_seconds | true / 300 (values under 1 s are raised to 1 s) |
| query.stable_schema / _bootstrap / _bootstrap_max_files | true / true / 500 |
| query.empty_range_anchor_scan | false |
| query.enable_s3_cache / s3_cache_size / s3_cache_ttl_seconds | false / 128MB / 3600. Without effect in the port, and the start says so **[diff]**. Both servers have DuckDB's own cache (`database.external_file_cache`), and no limit in size or time for it but `database.memory_limit`. In Go Arc this key adds a second one with such limits, an extension that it downloads at the start; it goes on without it when that fails. A size that cannot be read stops Go Arc's start, not this one |
| query.fresh_flush_enabled / _min_interval_ms / _max_waiters | false / 5000 / 64 (max 1024) |
| server.max_payload_size | 1GB |

Freshness (fresh_flush.go): the only value is `flush`. When off → 403 with `X-Arc-Freshness: false`, `X-Arc-Freshness-Reason: disabled` [O]. Reasons and texts: lines 42-77 and 152-409, verbatim.

**In the port** (`fresh.blood`): a 200 with `X-Arc-Freshness: flushed` has every row that the server acknowledged before the request.

- Order: value (400), switched off (403), route (400, only `/query` and `/query/msgpack` can wait), storage not local or on a volume that folds names (400), tiered storage on (400). These count no query. Then the checks of every query, among them SHOW (400) and permissions (403, `forbidden`), then more than 64 measurements (400, each counted once), then the wait. A name that cannot be a measurement is refused before it.
- `Fresh.OfBuffer` waits with the three steps of `ingest.Buffer` (ingest.md, section 4), at most 30 s or what is left of the query's time limit, and looks at the client and at the stop of the server every 50 ms. `Fresh.halt` is called when the signal to stop comes, so nobody holds the stop up.
- The time limit covers the wait and the query. `execution_time_ms` and the query's latency begin after the wait, and the request is left out of the HTTP latency: `arc_query_fresh_flush_seconds` has the wait.
- `X-Arc-Freshness-Wait-Ms` is there whenever the query waited, also with an error, and 0 when it reads no measurement. Every failure of such a query without a reason of its own says `false` and `query_error`; only the server's own 503 while it stops, before the query is looked at, has no such header.
- `Retry-After`: 5 when too many wait, `wal.recovery_interval_seconds` but at most an hour when rows wait for a replay.
- A waiting query takes one of the places for queries (`query_requests`, at least 129). So at most half of them wait, also when `query.fresh_flush_max_waiters` is higher **[diff]**; the start logs the number. A query that finds no place is a 503 with `false` and `query_error` **[diff]**.
- Flushes are waited for without regard to ASCII case: a query of `cpu` also waits for rows of `CPU`, and is refused when their flush failed (ingest.md, section 4) **[diff]**.
- `not_confirmed` and `cluster` never occur: a flush whose file is not confirmed has failed here, and clusters are not ported.

## 10. Needed from other units

- **HTTP**: a streaming response with flush, trailers, a disconnect callback and per-request cancel; auth, RBAC batch check (`db`, `measurement`, `read`) and token info.
- **Storage**: root and `GetStoragePath`, list one level (directories and files), recursive list, exists, name-folding guard, object-store settings and credential refresh for DuckDB secrets.
- **Ingest**: `anchor(db, m) -> path?` (`_schema/<db>/<m>.parquet` [O]), field list, rebuild queue; `file_published(db, m, hour)`; `wait_keys_flushed(keys, interval)`; file-name time parser.
- **Compaction/retention**: open-compactions generation and exclusion list; a read gate that delays deletes while queries run; cache invalidation calls.
- **Tiering**: tiers per measurement, cold backend, "cold may hold data in range". **Cluster**: not ported, this is a single server. **Governance**: rate limit, row cap, timeout; done, see governance.md. **Registry**: register, finish, cancel.

`/api/v1/queries/*` (query_management.go) is in this unit: section 8.2.

## 11. Blood findings (all [O] unless noted)

| Area | Result |
|---|---|
| FFI | With 14 task slots and 64 queries running on the task pool, a task forked **afterwards** did not start until it was joined, up to 3 s later. With `pkg/duckdb`, 40 running queries left `/health` answering 200 of 200 requests, also with `BLOOD_THREADS=2`. |
| Streaming, trailers, disconnect | `pkg/http` cannot send trailers from a worker, closes the connection after a stream, and stops watching the client during execution. `pkg/server` replaces it. |
| arrow | Map, Interval and Float16 are refused (README [R]) but Go sends Map and Interval. Write those messages ourselves, or have the shim emit IPC. `StreamWriter` cannot be drained between batches; the public `write_schema_message`, `write_dictionary_message` and `write_record_batch_message` could be used instead [R]. |
| msgpack | Timestamp bytes match Go in all three sizes. Integers are always shortest, so write int64/uint64 with `write_raw_bytes`. |
| Floats | Same digits as Go but `1e21`, `1e-7`, `1.0`; needs a small reformatter to Go's no-exponent form. |
| regex | `(?i)`, `\b`, lazy groups and captures gave the expected groups on three of the patterns. The full set is untested. |

Linux is untested for all of this.

## 12. Slices

1. Shim, pool, startup settings and lockdown; `POST /query` for SQL without tables; JSON encoder, float and decimal rules, error mapping. Goldens: section 3.1.
2. Masking and SQL validation, with Go's test tables ported.
3. Transform for one local table and the header database; `x-arc-database`; empty results; anchors when ingest provides them.
4. Joins, comma joins, CTEs, aliases, `time_bucket`/`date_trunc`, LIKE and regexp rewrites.
5. Timeout, interrupt, disconnect, streaming flush, compression, truncation.
6. Partition pruning and its caches, then empty-range proof and current-hour file pruning.
7. SHOW, `/measurements`, `/query/:measurement`, `/estimate`, schema routes.
8. MessagePack.
9. Arrow IPC with trailers, dictionary, compression, exact decimals (needs the trailer and Map/Interval decisions).
10. Object stores, open compactions.
11. Tiering hooks, as that unit lands.
