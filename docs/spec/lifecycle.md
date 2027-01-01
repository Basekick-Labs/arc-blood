# Lifecycle: databases, delete, retention, continuous queries, schedulers

Reference: Go Arc at commit 047188b2. Paths are relative to that repo.
**[run]** = observed by calling a build of that commit (local storage, single node, auth off and on). **[read]** = taken from the source only. Untagged lines are [read].

Scope is a single node. Cluster and cold-tier behaviour is listed in section 9 and is not in the slices.

## 1. Shared rules

- Errors are `{"error":"..."}`, except `/api/v1/delete`, which always answers with its own struct (section 4). [run]
- An unparsable body is 400 `Invalid request body: <Go parser text>`. The text comes from Go's encoding/json, e.g. `invalid character 'b' looking for beginning of object key string`. No body and no content type gives `Unprocessable Entity`; an empty JSON body gives `unexpected end of JSON input`. [run]
- JSON is Go's encoding/json: keys match case-insensitively (`{"NAME":"x"}` works [run]), unknown keys are ignored, a repeated key keeps the last value, and `<`, `>`, `&` are written as `\u003c`, `\u003e`, `\u0026` [run].
- Object key order: structs in declaration order, maps sorted by key. Bodies below show the real order. [run]
- Routes ignore case and a trailing slash. A path parameter is **not** percent-decoded: `/databases/a%2Fb` answers 404 `Database 'a%2Fb' not found`. [run]
- 405 body: `{"error":"Method Not Allowed"}`. Unregistered path: 404 `{"error":"Cannot GET /api/v1/retention"}`. [run]
- Auth (when on): no token is 401 `{"error":"Authentication required","success":false}`; a token without admin is 403 `{"error":"Permission denied: admin required","success":false}`. [run]

| Route group | Level |
|---|---|
| GET `/api/v1/databases` | any read grant (list is filtered by RBAC) |
| GET `/api/v1/databases/:name`, `/:name/measurements` | read on that resource |
| POST and DELETE `/api/v1/databases...` | admin |
| `/api/v1/delete`, `/api/v1/delete/config` | admin |
| `/api/v1/retention...`, `/api/v1/continuous_queries...` | admin |
| GET `/api/v1/schedulers` | any valid token |
| POST `/api/v1/schedulers/cq/reload`, `/retention/trigger` | admin |

### Config

| Key | Default | Effect |
|---|---|---|
| `delete.enabled` | false | gates row delete and DELETE database |
| `delete.confirmation_threshold` | 10000 | see 4.2 |
| `delete.max_rows_per_delete` | 1000000 | see 4.2 |
| `delete.time_pruning` | true | read only the partitions the WHERE time range can touch |
| `retention.enabled`, `continuous_query.enabled` | true | false: routes are not registered at all (404) [run] |
| `retention.db_path`, `continuous_query.db_path` | `./data/arc.db` | same file as auth by default. The port opens another file for each request, and does not start with `:memory:`, `file:...` or an empty path, when the path cannot be opened, or when the file is not a SQLite database. It finds that out before it creates anything. When that file disappears while the server runs, requests answer 500 and no new file is made |
| `scheduler.retention_schedule` | `0 3 * * *` | 5-field cron, local time |

Env form is `ARC_` + key upper-cased with `.` as `_` (`ARC_DELETE_ENABLED`). (`internal/config/config.go:3117-3190`)

### Names

- Create-time database rule: `^[a-zA-Z][a-zA-Z0-9_-]*$`, max 64. Measurement: same pattern, max 128 (`lineprotocol.go:60-68`).
- Path-segment rule (reads, delete, retention): no empty, `.`, `..`, NUL, `/`, `\`, no leading dot, at most 250 bytes (`storage/local.go:1397`, `api.isSafeStoragePathSegment`).
- Glob rule, wherever a name reaches `read_parquet`: none of `* ? [ ] { }` (`storage/local.go:1431`).
- Roots starting with `_` or `.` are Arc's own and are never databases (`storage/util.go:220`). In use here: `_schema`, `_compaction_state`, `_delete_retired`.
- On a volume that folds case, creating `DEMO` beside `demo` is 400 `database "DEMO" exists in storage as "demo": this storage volume does not distinguish names that differ only in case, so use the existing spelling`. [run]

## 2. SQLite tables

Same handle as auth when the paths resolve to one file (`auth.go:2327`); otherwise a separate file opened with WAL, `busy_timeout=5000`, `foreign_keys=ON`, immediate transactions, directory mode 0700. The shared file is 0600; a separate file and its `-wal` and `-shm` get the process umask, typically 0644. [run] **Deliberate difference:** the port makes those 0600 too, also when they already exist with a looser mode.

```sql
CREATE TABLE retention_policies (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT UNIQUE NOT NULL, database TEXT NOT NULL,
  measurement TEXT, retention_days INTEGER NOT NULL, buffer_days INTEGER DEFAULT 7, is_active BOOLEAN DEFAULT TRUE,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE retention_executions (id INTEGER PRIMARY KEY AUTOINCREMENT, policy_id INTEGER NOT NULL,
  execution_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP, status TEXT NOT NULL, deleted_count INTEGER DEFAULT 0,
  cutoff_date TIMESTAMP, execution_duration_ms FLOAT, error_message TEXT,
  FOREIGN KEY (policy_id) REFERENCES retention_policies (id));
CREATE TABLE continuous_queries (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT UNIQUE NOT NULL, description TEXT,
  database TEXT NOT NULL, source_measurement TEXT NOT NULL, destination_measurement TEXT NOT NULL, query TEXT NOT NULL,
  interval TEXT NOT NULL, tag_columns TEXT, retention_days INTEGER, delete_source_after_days INTEGER,
  is_active BOOLEAN DEFAULT TRUE, last_processed_time TIMESTAMP,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE continuous_query_executions (id INTEGER PRIMARY KEY AUTOINCREMENT, query_id INTEGER NOT NULL,
  execution_id TEXT NOT NULL, execution_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP, status TEXT NOT NULL,
  start_time TIMESTAMP NOT NULL, end_time TIMESTAMP NOT NULL, records_read INTEGER, records_written INTEGER DEFAULT 0,
  execution_duration_seconds FLOAT, error_message TEXT, FOREIGN KEY (query_id) REFERENCES continuous_queries (id));
CREATE INDEX idx_cq_executions_query_id ON continuous_query_executions (query_id);
```

- `tag_columns` is a JSON array in text, or NULL. Older files lack it: run `ALTER TABLE continuous_queries ADD COLUMN tag_columns TEXT` and ignore "duplicate column".
- Two text forms of time live in these tables: `CURRENT_TIMESTAMP` columns hold `2026-12-31 04:31:13`; values Arc binds (`start_time`, `end_time`, `last_processed_time`) hold `2026-12-31T04:31:13Z`. The API prints both as `2026-12-31T04:31:13Z`. [run] Accept both on read; never compare one form with the other in SQL.
- Go Arc also creates, on every node: `retention_policies_dormant`, `retention_executions_dormant`, `retention_cluster_ids`, `retention_cluster_state`, `continuous_queries_dormant`, `continuous_query_executions_dormant`, `continuous_query_cluster_ids`, `cq_cluster_state` [run]. They are only used in a cluster (`retention.go:403`, `cq_cluster.go`). Leave them alone in an existing file; do not create them until the cluster port.

## 3. Databases (`internal/api/databases.go`)

A database exists if `<db>/.arc-database` exists or it holds at least one file (1957). The marker is `{"created_at":"2026-12-31T04:30:03Z"}`, mode 0600, no newline. [run]

| Call | Answer |
|---|---|
| GET `/databases` | 200 `{"databases":[{"name":"demo","measurement_count":2}],"count":1}`, sorted; none: `[]` [run] |
| POST `/databases` `{"name":"demo"}` | 201 `{"name":"demo","measurement_count":0,"created_at":"..."}` [run] |
| GET `/databases/:name` | 200 `{"name":"demo","measurement_count":2}` [run] |
| GET `/databases/:name/measurements` | 200 `{"database":"demo","measurements":[{"name":"cpu"}],"count":1}` [run] |
| DELETE `/databases/:name?confirm=true` | 200, below |

- Create errors, in order: `Database name is required`; `Invalid database name: must start with a letter and contain only alphanumeric characters, underscores, or hyphens (max 64 characters)`; `Database name 'System' is reserved` (`system` and `internal`, any case; `_internal` is on the list too, but the name rule refuses it first [run]); all 400. Then 409 `Database 'demo' already exists`. [run]
- Get and measurements: leading dot is 400 `invalid database name ".x"`; `_schema` and unknown names are 404 `Database 'nope' not found`. [run]
- A create also takes `application/x-www-form-urlencoded` (`name=demo`) and a content type with parameters; `text/plain` or none is `Unprocessable Entity`. `{"name":null}` and a `null` body count as an empty name. [run]
- Without a read grant on the database, get and measurements are 403 `access denied: no read permission for database 'demo'`, decided after the name checks and before storage is asked. If the grants cannot be read, the list is 503 `Permission store unavailable; retry later`, and get and measurements are 403. These are the handler's own answers; the route check below normally answers first.
- **Quirk:** on a volume that folds case, a name in another spelling is 400 for get, create and delete, but `/measurements` answers 500 `Failed to list measurements: invalid prefix: database "LIVE" exists in storage as "live": ...`. [run]
- The route's own read check runs before the name check: a caller without access gets 403 `{"error":"Permission denied: read required","success":false}` even for a malformed name. If the grants cannot be read, a read-anything check is 503 `{"error":"Permission store unavailable; retry later","reason":"hub_unavailable","success":false}`. It also reads `x-arc-measurement` and `?measurement=` (`auth/middleware.go:289-337`).
- Storage failures: list 500 `Failed to list databases: <text>`; get and measurements 500 `Failed to check database` or `Failed to list measurements: <text>`; create 500 `Failed to check if database exists` or `Failed to create database: <text>`. List, get and measurements replace storage paths by `<path>`; create shows them. [run] In the list, a database whose check fails is listed.
- **Difference:** a name that is not UTF-8 makes its database exist, also when it is that of an empty directory or starts with a dot; Go Arc counts only files without a leading dot.
- **Difference:** Go Arc stops a local listing at the 30 s limit; the port lets it end and then answers the same 500.
- A bucket that does not exist yet reads as empty, except for the full file listing in the list call.
- The local backend's listing leaves out dot-named files; the object stores return them, so there a database holding only `db/.foo` exists.
- The list checks databases that hold no file 16 at a time (2087).
- **Files in cold storage count as those in the hot store**: a database or measurement that has no other files is in the lists, is found by its name, and counts. `/measurements` has the names of SHOW TABLES, and a table whose list cannot be used is among them. **[diff]** While nobody can tell what is in cold storage, the list answers 503 with `Retry-After`, as SHOW DATABASES does, and so do the other GETs and the create for a database that has a list. That is so for a moment after a start with lists. It lasts when the lists cannot be read, for which the log has the reason: something that is no list is in their place, or the hot store is an object store (`tiering.md`). Go Arc leaves the names out, and answers 500 when it cannot tell whether a database exists. **[diff]** When no database has a directory, the files are not listed, so a store that does not exist is no error there beside databases in cold storage. A list whose files were all taken out adds nothing.
- Iceberg: directories of the warehouse are hidden from every listing, and a database named after one is refused (68-125). `Store.own` says which these are, see "Names that are not data" in `iceberg.md`. Nothing is hidden until the server sets the names: then also on a store that Go Arc exported to, whether the export is on or off.
- **Quirk:** a file lying directly in a database directory counts as a measurement in the list, not in `/measurements`. [run]
- **Quirk, the list counts files, get and measurements count directories.** After every `cpu` file is deleted its empty directories remain: `/databases/demo/measurements` still lists `cpu` (count 2) while `/databases` says `measurement_count` 1. [run]
- A database without a marker disappears when its last file goes, even if directories remain. [run]
- List walks the whole storage listing once to count (1714). All storage calls of one request share a 30 s limit.

DELETE order (1068): 403 `Delete operations are disabled. Set delete.enabled=true in arc.toml to enable.`; name check; 400 `Confirmation required. Add ?confirm=true to delete the database.` (only the exact text `true`: `TRUE` fails); 403 `Cannot delete reserved database '_schema'`; 404. [run] Then:

1. Flush the ingest buffer for the database. Failure: 503, `Retry-After: 30`, `database deletion rejected: <err>; retry shortly`.
   **Difference:** on an object store the port then ends the open uploads to the database, so that none of them finishes later. Failure: the same 503, and nothing is deleted.
2. Delete all files (batch, then one by one), then staged partial uploads. Time limit 30 s x (files + 2).
3. Only if nothing failed: drop the `_schema/<db>` anchors and the buffer's memory of the database, delete the marker, remove empty directories bottom-up (also `_schema/<db>` and `_compaction_state/<tier>/<db>`), clear query caches.
4. 200 `{"cold_files_deleted":0,"files_deleted":2,"hot_files_deleted":1,"message":"Database 'demo' deleted successfully"}`. [run]
   **Quirk:** `files_deleted` counts the marker and partials, `hot_files_deleted` does not.
5. Any failure: 500 `{"error":"Partial deletion - some files could not be deleted","deleted_count":n,"errors":["file: err"]}`; the marker stays so a retry works.

**Differences** of the port (`pkg/lifecycle/delete_database.blood`):

- It first takes the lock on the files of the database. After five seconds without it: 409 `database deletion rejected: ...`, and nothing is changed. The 409 comes at once when a restore that is not finished keeps the files until a restart. When nobody can tell which files of one of its tables count, because of cold storage (`OpenJobs.blocked`), it is a 503 with `Retry-After`.
- **Files in cold storage** go with the database (`ColdFiles`), a table at a time and before the hot files, each table with one write of its list. That asks neither the cold store nor the license, so it works while the store is down. When a table's list cannot be changed, the answer is the 500 of a partial deletion: the hot files and the marker stay, so the database is still listed and a second delete goes on. A database exists also when all its files are in cold storage. `cold_files_deleted` counts them, and `files_deleted` has them too. A hot copy that is left goes with them and is not counted again. Which files there are comes from the lists alone, not from `OpenJobs.view`, which also refuses for other reasons. Before the hot files go, the lists are asked again, and a file that still counts is a 500. **[diff]** The objects are deleted later, when the store answers and belongs to this server: then `cold_cleanup`, also in a 404, says how many of this database are left, those of earlier deletes included, and that `cold_files.to_remove` in the status of tiering and the metric `arc_tiering_cold_objects_to_remove` count them for all databases. Their lists stay until then, also for a new database of the same name.
- The 500 of a partial deletion also has `iceberg_cleanup` when exported tables are still there **[diff]**.
- From the flush to the end no request can write to the database: a write gets 503 with `Retry-After: 1`. After the delete a write makes the database anew.
- The flush comes before the check whether the database exists. So one whose rows are all still in memory is deleted; in Go it is a 404, and the rows are stored later.
- A database without a marker gets one before its first file is deleted. So it stays listed until everything is gone, also when the server is killed, and a second delete finishes. In Go only databases made with POST have one.
- On S3 the request that writes this marker can get no answer and arrive after the end of the delete. Then the database is listed again, without rows, and a second delete removes it.
- `_schema/<db>` is dropped in every ASCII spelling, unless a database has that spelling itself, and also when the answer is 404: retention can delete the last file and leave it.
- Tables exported for other engines go with the database, once the port has an Iceberg export. They can no longer be found before the first file of the database is deleted, so that no other engine reads a table whose files are gone; Go drops them after the files, and only when all files are gone. They go also when the answer is 404, as in Go, because retention can delete the last file. A delete that is refused, or that the end of the server stops before its first file, leaves them as they are. After one that failed in part, what is left is exported as a new table, until the delete is repeated. When the tables could not be dropped, the 200 and the 404 have Go's field `iceberg_cleanup`: `pending: the database's Iceberg tables were not dropped (<why>); repeat the DELETE to drop them`.
- A server that stops ends the delete between two files, with the 500 of step 5 and `the server is stopping; repeat the delete to finish it`.

## 4. Row delete (`internal/api/delete*.go`)

GET `/delete/config`: `{"enabled":true,"confirmation_threshold":10000,"max_rows_per_delete":1000000, "implementation":"rewrite-based","performance_impact":{"deletes":"expensive (file rewrites)","queries":"zero overhead","writes":"zero overhead"}}` [run]

POST `/delete` takes `{database, measurement, where, dry_run, confirm}` (`allow_unreachable` is cluster only). It answers:

```json
{"success":true,"deleted_count":1,"affected_files":1,"rewritten_files":1,"execution_time_ms":26,"dry_run":false,"files_processed":["cpu_..._497785000.parquet"]}
```

Optional keys after `files_processed`, omitted when empty: `failed_files`, `unreachable_files`, `unflushed_nodes`, `cold_deleted_files`, `cold_files`, `cold_rows_not_deleted`, `cold_not_examined`, `error`.
**Quirks [run]:** `files_processed` is `null` in errors and `[]` when nothing matched; an error from a dry run says `"dry_run":false`; a file deleted whole still counts in `rewritten_files`; names listed are the files before the rewrite.

### 4.1 Checks, in order (444-1057)

1. 403 disabled. 400 `database is required`, `measurement is required`, `database name contains invalid characters`, `database name is reserved for Arc's own storage`, `measurement name contains invalid characters`. [run]
2. Turn Unicode spaces into ASCII; rewrite `cpu.host` to `host` (`delete_qualifier.go:31`).
3. WHERE rules (4.3), 400.
4. Full-table WHERE without `confirm`: 400 `Full table delete detected (WHERE 1=1). Set confirm=true to proceed.`
   **Quirk:** this applies to dry runs too. [run]
5. Real run without `confirm`: 400 `Confirmation required for delete operation. Set confirm=true or use dry_run=true to preview.` [run]
6. Real run: flush this measurement first (`delete_records.go:80`); on failure 503, `Retry-After: 30`, `Delete rejected: ...; retry shortly`.

### 4.2 Count, limits, answer

- No matching rows, no such measurement or no such database: 200 with zeros and `[]`. [run]
- Over `max_rows_per_delete`: 400 `Delete would affect %d rows, exceeding maximum of %d. Adjust delete.max_rows_per_delete in arc.toml or refine WHERE clause.`
- Over the threshold without `confirm`: 400 `Delete would affect %d rows (threshold: %d). Set confirm=true to proceed.` Only a dry run can reach it, because of check 5.
- Dry run: 200, `deleted_count` is what would go, `rewritten_files` 0. [run]
- Some files failed: 207, `success:false`, `error` `%d of %d files failed to process`, `failed_files`.
- **A table with files in cold storage**, when a query with the same clause would read at least one of them (`pkg/lifecycle/delete_cold.blood`):
  - One statement counts the hot and the cold files that the query would read, so names, types and the current time mean the same for all. It decides about the cold files. The hot rows are found once more after it, so with `now()` in the clause they are those of a later moment, which can be minutes with a slow store. Meanwhile the lock on the table is held: another DELETE of it is a 503 after its wait, and compaction and a backup wait too. Writes, queries and DELETEs of other tables go on. It does not count among the queries that may read cold files at once.
  - A cold file goes when as many rows match as its own footer says it has, and its list says no other number: with one write of the list, before the first hot file changes, and without the license. Its object is deleted later. It is in `cold_deleted_files`, and its rows are in `deleted_count`. The limits count them before anything changes.
  - A file in which only some rows match stays, because nobody writes a cold file again: 207, with its name in `cold_files` and `failed_files`, its matching rows in `cold_rows_not_deleted`, and a text that says that a retry does not help. A dry run with such a file is a 200 with the same keys.
  - When all rows match and the list says another number than the footer, the file stays: 207, also for a dry run; the text names up to five such files with both numbers, and the log names all. When the list cannot be written, or it is not clear whether it was: 207, and the same delete finishes it. Those names are in `failed_files`.
  - When a query with the clause fails, also because of a value in a cold file, the answer is that of a DELETE of hot files: nothing is deleted.
  - When the store does not give a file, a cold file is damaged, or the count takes more than 300 s, only the hot files are counted and changed: 207 with the reason in `cold_not_examined`, also for a dry run and when no hot row matches. The same delete can be repeated later. A reason for a 503 comes before all of these **[diff]**: Go gives a 207 for that as well.
  - **[diff]** Go looks at all objects in the store below the table, deletes the object first, and leaves a file whose hot copy is still there. It counts each file again when one cannot be read, and deletes the others; here one missing or damaged file keeps all cold files of the table until it is repaired. `affected_files` also counts the files that stay for one of these reasons. The texts have other words. Here the list says which files count, and such a file counts once and goes with its copy.
  - While the lists are not known: 503. When the column types of a file are not recorded or cannot be used: 500, because a retry does not help. They are recorded as Arc writes them. For a cold file that Arc did not write, a column of 8 or 16 bits, an unsigned one, a `TIME` or a JSON one can count as another type, and so can a `time` that is not a `TIMESTAMP` in microseconds with UTC; then a condition on it can mean something else for the hot rows than in a query.
  A condition has to mean what it means in a query, where each column has the type that fits the cold files too. So where hot files are read without the cold ones, DuckDB also gets files without rows that have their columns, from the lists in memory. The store is not asked for that. Without them nothing is changed.
- A column no file has: matches nothing, 200, and so does a clause that DuckDB cannot apply to the types, such as `host + 1 = 2` with a text. [run] Unknown functions, syntax errors and values that cannot be converted, such as `v = 'text'`: 500 `Failed to find affected files: could not count the rows of <key>: <DuckDB text>`. [run]
- **Quirk:** `where: "WHERE 1=1"` with `confirm` passes the full-table check and then fails 500 with a parser error. [run]

### 4.3 WHERE rules (`checkWhereClause`, 1092), first hit wins

String literals are masked before pattern checks, except the parenthesis count, which sees them.

1. Empty: `WHERE clause is required. To delete all data, use WHERE clause '1=1' with confirm=true` [run]
2. Unquoted backtick; `__STR_`, `__IDENT_`, `__FROM_MASK_`; Unicode space (texts at `query.go:336-347`)
3. `;`, `--`, `/*`: `WHERE clause contains forbidden pattern: ;` [run]
4. Whole words, any case: DROP DELETE INSERT UPDATE EXEC EXECUTE UNION SELECT CREATE ALTER COPY ATTACH DETACH LOAD INSTALL PRAGMA CALL SET: `WHERE clause contains forbidden keyword: SELECT` [run]
5. `U&` escapes; file functions `WHERE clause contains forbidden file I/O function: read_parquet()` [run]; dynamic SQL functions; side-effect functions; query-table macros; a string literal where a table goes (`query.go:3756-4025`)
6. `WHERE clause has unmatched quotes`, `WHERE clause has unmatched parentheses` [run]

Full table means the trimmed, upper-cased text, after an optional `WHERE `, is `1=1`, `TRUE` or `1`. `1 = 1` is not caught. Steps 2 and 5 are the query unit's validators. Reuse them; do not write a second copy.

### 4.4 Which files

- Take the time range of `SELECT * FROM t WHERE <where>` with the query unit's extractor, widen it by 1 h, keep files whose `YYYY/MM/DD/HH/` or `YYYY/MM/DD/` path overlaps. Unknown path shapes are kept (`delete_window.go:58-122`).
- `now()` is pinned only on a cluster that records deletes; otherwise DuckDB reads it in each statement. `current_timestamp`, `localtimestamp`, `current_date`, `current_time`, `localtime` mean a **column** if any file or the schema anchor has one by that name, otherwise the pinned time (`delete_time_keywords.go`). If that cannot be decided: 503.
- Count in groups of 64 files (`delete_window.go:212`): `SELECT filename, COUNT(*) FROM read_parquet([...], hive_partitioning=false, filename=true, union_by_name=true) WHERE ... GROUP BY filename HAVING COUNT(*)>0`. When a group fails to bind, retry it with one file that did bind added for its schema; with no such file, it matches nothing.
- Use a connection with `parquet_metadata_cache=false` and discard it after. The port leaves the setting out for the counts: the settings of its database are locked. The footers then stay in DuckDB's cache, inside its `memory_limit`, until it needs the memory.

### 4.5 Rewrite (`delete.go:1452-1711`), one at a time per process

1. Survivors are `WHERE NOT COALESCE((<where>), false)`: a row whose clause is NULL is **kept**.
2. No survivors: delete the file. Otherwise COPY to `<dir>/.tmp/<name>.new`.
3. Rename to `<name without any earlier _rewrite_N>_rewrite_<unix nanos>.parquet` and fsync. Repeated deletes replace the suffix rather than stacking it. [run] The nanos must be unique in the process (`storage/filename.go:70`).
4. Write the journal record, delete the old file (retry after 100 ms and 400 ms), delete the record.

COPY options: `FORMAT PARQUET, COMPRESSION ZSTD, COMPRESSION_LEVEL 3, ROW_GROUP_SIZE 122880`, insertion order preserved, and `KV_METADATA` carrying over only `arc:tags`, `arc:dedup_exact`, `arc:decimals`, `arc:dedup_time`.

A file too wide for the shared memory limit goes to a private one-thread DuckDB instance with half the memory, at least 256 MB (`delete_rewrite_wide.go:84-252`). Its scratch directories `delete-rewrite-*` are removed at startup.

**Journal.** Key `_delete_retired/<first 16 bytes of sha256(path), hex>.json`, body `{"v":1,"path":"<old key>", "replaced_by":"<new key>","at":"<RFC3339>"}`. A record counts only if it is stored under its own path's key and the path is a `.parquet` file at least three segments deep outside reserved roots (`storage/delete_retired.go`).

- At start and every minute, delete each recorded old file still present, then its record (`delete_leftovers.go:632,705`).
- Before counting, leave out journaled old files. Among files sharing one name apart from `_rewrite_N`, keep the one with the fewest rows; on a tie, keep all and warn (244-318).
- After any change, clear the query caches: a cached file list naming a removed file breaks queries.

**Differences** of the port (`pkg/lifecycle/delete_request.blood`, `delete_scan.blood`):

- A delete concerns exactly the rows that a query with the same condition returns. So the port plans the condition as a query of the measurement (`query.over_files`) and runs one statement over the files of that query: with the schema anchor, each column with the type it has in the table, NULL where a file lacks it, the measurement's name as a qualifier, and a bare time word (`current_date` and so on) as a column if the table has one.
  - A clause that fits single files but not the table is a 400. One that fits neither matches nothing, as in 4.2.
  - A measurement whose name no query can use, such as `café` or `a..b`, is a 400. A clause that a query could not have (one with `read_parquet` in it, also in a text), or that reads another measurement, a file or a setting, is a 400. Functions such as `range(3)` and lists of values are fine.
  - A table with a real column named `filename` or `file_row_number` is a 400: DuckDB uses these names to say where a row is. So is a clause with `file_index`, unless the table has such a column: the number of a file is another one in each statement. A clause with `filename` or `current_query` is a 400 while one of the files that it needs is in cold storage: a delete reads those under another name than a query ([query.md](query.md), section 8.1), so it could take out other rows than the query returns. Nothing is deleted then, no hot rows either, also when the store does not answer. With hot files only, or without a cold store in the settings, it works **[run]**.
  - A file whose name starts with a dot, or which no key can address, stops the delete when it ends with `.parquet`: queries read it. Go leaves it out.
  - A file named `.PARQUET` in capitals is left out, because queries do not read it. Go deletes from it.
- It reads the files that a query with the same WHERE reads, chosen once by the same function (`query.chosen_files`) for the count and the removal. That is every file of the table, or with a schema anchor and a lower time bound those whose directory can hold such a time. The files that are read decide the type of a column that has several, and so which rows match. `delete.time_pruning` does not matter, and when it is set to `true`, the start says that it has no effect. Go's own choice is another one, so that:
  - without a lower bound or an anchor, a broken file outside the time range stops the delete here, and not in Go;
  - also then, a row in the range counts although its file is in the directory of another time. With both, such a row is left alone, because the query does not return it;
  - a column that only files outside the range have still counts as known when the anchor has it, so `extra IS NULL AND time < ...` matches here, and nothing in Go.
- A directory whose name is not UTF-8 stops the delete.
- A running count ends at once when the client leaves, but at a stop of the server only when the time for running requests is over.
- Letters outside of ASCII next to a keyword: Go refuses `xſet = 1`, because its patterns read `ſ` as `s`, and the port refuses `set` followed by the Kelvin sign. DuckDB reads each as one ordinary name.
- Files that a journal record names count like the others, because queries read them. The port writes no records.
- The count leaves out the files that a query leaves out: those of a compaction that is not over, and those about to be removed. When a query of the measurement would be refused because nobody can tell which files count, a dry run is a 503 with the same reason. The delete itself asks `OpenJobs.blocked` too, once it has the lock.
- A clause with a NUL byte is refused: DuckDB would read only the part before it. A clause with `?` or `$1` is a 500 with another text than Go's.

### 4.6 Deleting in the port (`pkg/lifecycle/delete_run.blood`, `rewrites.blood`)

The rows removed are exactly those that a query with the same condition returns, and the dry run counts the same ones.

1. End the jobs of an earlier compaction or delete of the measurement, waiting up to 30 s for queries that still read their files. Then lock its files. When a job is there now, because it ran until the lock was free, unlock them and do this once more in what is left of the 30 s. When a job is left or the lock is taken: 503 with `Retry-After`.
2. Store the rows of the database that are in the buffer. **A delete covers every row whose write was answered before the delete arrived.** A row written meanwhile may stay. When they cannot be stored within 30 s, or a crash could still bring them back from the write-ahead log: 503, and nothing is deleted.
3. Count over the files that a query with this clause reads, and check the limits. Then find the rows once more, in one statement, on a DuckDB instance of its own with half of the memory. The limit counts these rows too. Until here no file has changed.
   Then the cold files in which every row matches are taken out (section 4.2).
4. Delete the files in which every row matches, all at once for queries. That waits up to 1 s for queries that read them. When one still does, these files are replaced like the others.
5. For each other file with such rows: write the others to `compaction.temp_directory`, in their order and with the column types of that file, and let compaction put the new file in the place of the old one (`docs/spec/compaction.md`). Its name is `<name without _rewrite_N>_rewrite_<N>.parquet`, where N is the time in ns, and always higher than the last one.
6. Remove the old files, now if no query reads them, or else in the background. Queries leave them out from the moment the new file counts.

- **A kill at any moment** leaves each file as it was or done. No row counts twice, and deleted rows do not come back. The rest of the files stay as they were, so the same delete finishes it. One exception: when a file that is gone was the only one where a column has another type, the clause can mean something else for the rest, as it then does in a query. The log names each file that is done. `pkg/delete_crash` tests this at every disk call, and at many moments of a server that takes writes with the write-ahead log on.
- A file in which every row matches, but which a query was reading, is replaced by one without rows. Queries leave out both, and both are removed when no query reads the old one any more.
- **When the table is exported for other engines** **[diff]**, the files of step 4 wait, once no query reads them, for a published version without them, once for all and at most 5 s. Writes to the measurement go on meanwhile; a compaction or another DELETE of it waits for the lock, and any other DELETE for its turn (below), both as long as they always do. With a slow export they give up more often than without. Then they go, whatever the answer was: the export never keeps a delete from its work, and on a full disk this is what makes room. Those that went after a no are noted and counted (`docs/spec/iceberg.md`, section 5). The old files of step 5 stay until the background task has asked for such a version, and the request does not wait for that. A DELETE that comes soon after can have to: for at most 10 s (step 1).
- When the disk does not confirm that whole files are gone, the answer is a 207 that says so: after a power loss their rows could be back.
- One delete at a time finds and writes rows, because each has memory of its own. Another one waits up to 30 s, and is then a 503. The same goes for two deletes of one measurement.
- What a killed delete leaves in `compaction.temp_directory` holds rows. The next start removes it, and also the files with the column types of cold files in `database.temp_directory`, which hold none.
- With `delete.enabled` the server does not start when `compaction.temp_directory` has one of `* ? [ \` in it: DuckDB would read them as a pattern.
- Each file keeps its own column types, also when those of the measurement differ. Only a time in milliseconds is written in microseconds.
- A file whose row groups do not fit into the memory of that instance can take very long. After 30 minutes the file counts as failed, and is unchanged.
- When some files fail, the answer is a 207 with `failed_files`, as in Go. `files_processed` names the files that are done, by their old names. A delete that a stop of the server or the end of the client interrupts is a 503 that says so. So is one that cannot say yet what became of a file: `deleted_count` has only rows that are gone for certain, and the error says how many files are open.
- A file outside of the directory of an hour or a day cannot be replaced. When only some of its rows match, it stays as it was, and the answer says that a retry does not help.
- Before another server uses this directory, let this one start once and finish its open jobs.

## 5. Retention (`internal/api/retention.go`)

```json
{"id":2,"name":"p3","database":"auto","measurement":"old","retention_days":20,"buffer_days":5,"is_active":true,"last_execution_time":null,"last_execution_status":null,"last_deleted_count":null,"created_at":"2026-12-31T04:30:28Z","updated_at":"2026-12-31T04:30:28Z"}
```

| Call | Answer (all [run]) |
|---|---|
| GET `/retention` | array, newest first; **none: `null`** |
| POST `/retention` | 201 policy; duplicate 400 `Retention policy with name 'p1' already exists` |
| GET `/retention/:id` | 200; 404 `Retention policy not found`; 400 `Invalid policy ID` |
| PUT `/retention/:id` | 200 policy; `{}` 400 `no fields to update`; duplicate 400 `... with name "p3" already exists` (double quotes) |
| DELETE `/retention/:id` | 200 `{"message":"Retention policy deleted successfully"}`; also deletes its executions |
| GET `/retention/:id/executions?limit=50` | 200 `{"executions":[],"policy_id":2}`, newest first |
| POST `/retention/:id/execute` | below |

- **Defaults on create are `buffer_days` 0 and `is_active` false**, not the column defaults 7 and TRUE. [run]
- PUT changes only the keys present. `measurement: null` or `""` means the whole database. Other nulls are 400 `name may not be null`. An implementation must tell absent, null and value apart. [run]
- Other 400 texts: `name is required`, `database is required`, `retention_days must be greater than 0`, `buffer_days may not be negative`, `retention_days must be greater than buffer_days` (also checked against stored values on PUT) [run], `invalid database name "a/b": may not be empty, contain a separator, or start with a dot` [run], `database name "_x" is reserved for Arc's own storage` [run], `invalid measurement name %q: may not contain a separator or start with a dot`.
- **Rows that do not fit their columns.** A policy with a NULL `buffer_days` or `is_active`, or with a number of days that is no whole number, is left out of the list and is 404 by id; the other rows still answer. The port logs such a row, Go Arc does not. A number in a TIMESTAMP column is Unix seconds (milliseconds beyond 10^12), and text that is no time is `0001-01-01T00:00:00Z`. **Difference:** numbers of seconds beyond the year 2262 also give that time; Go goes on. Text that is not UTF-8 comes out with U+FFFD. [run] **Differences** in values that only another program can have written: a BLOB or a fraction in a TIMESTAMP column is `0001-01-01T00:00:00Z` (Go shows the raw value), and a cut character can give one U+FFFD where Go gives two.
- At the start Go Arc logs stored policies whose names cannot be a storage path (`warnUnusablePolicies`).

Execute takes `{dry_run, confirm}`: 400 `Confirmation required for retention policy execution. Set confirm=true`; 400 `Retention policy is not active`. A missing body is 400. **It works without a licence** (only the scheduler is gated).

```json
{"policy_id":2,"policy_name":"p3","deleted_count":1,"files_deleted":1,"execution_time_ms":2,"dry_run":true,"cutoff_date":"2026-12-06T04:30:28Z","affected_measurements":["old"]}
```

- Cutoff is now (UTC) minus `retention_days + buffer_days` days. A file goes only if its whole content is older: `MAX(time) < cutoff`, asked of DuckDB per file. `deleted_count` is rows. [run]
- Files that cannot be read are logged and skipped. `affected_measurements` lists every measurement looked at, even if nothing was deleted [run]; its order is not fixed in Go, and the port sorts it. A file directly under the database counts as a measurement of its own and is deleted when old. When nothing was looked at the value is `null`; a pinned measurement is always named. [run] `skipped_files` and `skipped_reason` appear when keys were unusable.
- Chunks of 1000 files; the policy is re-read before deleting, and a change gives 409. Other failures: 500 `retention aborted at measurement %q: ...`.
- Empty directories are removed up to the measurement directory, which stays. [run]
- A file that cannot be deleted stays, is not counted, and the run is still `completed`. [run]
- Dry runs record nothing. Runs record `running`, then `completed`, `completed_with_errors` or `failed`; `error_message` is `""`, not null, on success. [run]

**Differences** of the port (`pkg/lifecycle/retention_run.blood`):

- It takes the file locks of compaction, one day (`db/measurement/YYYY/MM/DD/`) at a time, while it waits for queries and deletes, and lists the day again under the lock. A day that is in use, or that an unfinished compaction names, stays for the next run: `completed_with_errors`, and `skipped_reason` says `left for the next run, because their files are in use: cpu`, also without `skipped_files`. When a compaction outside of this server is in the way, such as a child that an earlier server left behind, the reason follows in brackets. An unfinished compaction stays until recovery has run.
- **Of a table that is exported for other engines, many days go at once** **[diff]**: Go deletes first and exports later. The run takes the lock for the whole measurement, leaves out the days that are in use, hides the files of the others, and asks for a published version without them. It waits in vain for at most 30 seconds in a run, and for 1 second for each lot of a table that said no before, or when the 30 are used up. Then the files go, whatever the answer was; those that went after a no are counted in `arc_iceberg_removed_unpublished_total`. Whole days go together, until a lot has 1000 files or more; after each lot the lock is given back, and the next one lists its days again. When the lock for the measurement cannot be had, because a compaction works on one day, the next day goes alone, as for other tables, with a version of its own, and then the lock is tried again. All waits for locks share the 10 seconds of the run, and the lock for a measurement takes at most one of them. After a no, or when a file could not be deleted, the export looks at the table again at once.
- When a compaction has merged files of a day since the run listed them, the run looks at that day again under its lock, and deletes the merged file when it is old enough. A dry run looks again without a lock.
- When the server stops, a run ends between two files. The first part of `server.shutdown_timeout` lets it finish. The record says `interrupted` with the rows that are gone, the answer is 503, and the next run does the rest. After a crash the record says `running` until the next start, which makes it `interrupted`. Go leaves it. **Deliberate difference.**
- A stored policy with a name that no create accepts is a 500 `Failed to discover measurements: the policy has an unusable database or measurement name; update or delete it`. Go gives 500 for some of them and looks at files for others.
- Files that could not be read or deleted are in the answer, also in that of a dry run, as `skipped_reason`: `2 files could not be read or deleted; see the log; the next run tries again`. The run is then `completed_with_errors`. Go only logs them, and the run is `completed`. **Deliberate difference:** with files on S3 one lost answer is enough to leave old rows, and nothing would say so. `skipped_files` still counts only names that are unusable.
- Under its lock the run compares the size and the time of each file with those from before it read how old the file is. When one differs, such as after a restore, another file has the name: the run looks at the day again and judges the file by its own rows, or leaves the day to its next run when it is in use. Whoever puts a file under an old name while the server runs needs the lock on it too.
- Before files are deleted that count in the hot store, uploads of them to cold storage that have begun are forgotten (`compaction.OpenJobs.before_delete`). When that fails, nothing of them is deleted: retention reports them like files that could not be deleted, a row delete replaces them one by one, and the deletion of a database is a 503.
- **Files in cold storage** (`pkg/lifecycle/retention_cold.blood`): after the hot files of a measurement, those go whose newest row is older than the cutoff by what their list says, with one write of the list for a table, or for a day when another day is in use. The answer has Go's keys `cold_files_deleted`, `cold_rows_deleted`, `cold_files_skipped` and `cold_skipped_reason`, each only when it is not empty; `deleted_count` and `files_deleted` include them, and so does a dry run. `affected_measurements` has tables that are only in cold storage too. What is left makes the run `completed_with_errors`. **[diff]** Go reads the age of each file from the store, deletes the object first, and needs the license. Here neither the store nor the license is asked, the rows are gone with the write of the list, and the object is deleted later: `cold_files.to_remove` in the status of tiering counts those. While nobody can tell which files are in cold storage, those stay, and `cold_skipped_reason` says `cold tier not processed: ...`. The hot files of the tables that this concerns stay as well, because one can be the copy of a cold file: they are left like files in use. A file whose time or rows the list does not say stays for good; it is deleted with its database. A dry run leaves out hidden files and such days too. `affected_measurements` is sorted as a whole, and names a table with a list also when nothing in that is old; Go puts tables that are only in cold storage last, and only when they have old files. A table whose first files are moved while a run goes on is left to the next run.
- A file that is hidden from queries when its day is deleted is left out without a word. It is the output of a continuous query that is not published yet: it shows, or is removed, when that run is settled, and the next retention run after that looks at it.
- The cutoff is never later than the start of the run, whatever the number of days. A stored policy with fewer than 1 day or a negative buffer is a 500; no create accepts one.
- A run that a client started waits at most 10 seconds for locks, in all.
- The old files of a day disappear from queries together, before the first of them is deleted. Queries that began before are waited for, at most 30 seconds in all. The write-ahead log is waited for in the same time (see "The write-ahead log" in `compaction.md`). When one of them still needs the files then, the files count again and stay for the next run, and `skipped_reason` says so. A file that cannot be deleted counts again too. The 30 seconds are for the whole run, so a first run over very many days beside steady queries can need several runs. A query that is more than 5 seconds over its own time limit is not waited for.
- Meanwhile the day stays locked, so deleting the database can be a 409.
- A file without rows goes with the first run that deletes. It counts in `files_deleted`.
- Until the server knows which compactions are not over, and so which files queries leave out, a run deletes nothing.
- **Rows in files on S3** are deleted as on a disk, with these differences. A file in which every row matches is replaced by one without rows too, and never just deleted: a request to delete that got no answer can still arrive. The new files are written to `compaction.temp_directory` first, and no room is reserved there. New keys of the store are used from the next file on. The look for the rows is one statement: when it lasts longer than the keys that it began with, the DELETE fails and changes nothing. When the store does not answer, the DELETE fails, or ends with 503 while it is not known which file stays. Rows of a flush that failed without an answer can still appear later, and a DELETE in between does not cover them; the log names such a file. Azure, GCS and wide files are not supported yet; retention only sees the hot store.

## 6. Continuous queries (`internal/api/continuous_query.go`)

```json
{"id":3,"name":"ok","description":null,"database":"prod","source_measurement":"cpu","destination_measurement":"cpu_1h","query":"...","interval":"1h","tag_columns":["host"],"retention_days":null,"delete_source_after_days":null,"is_active":true,"last_execution_time":null,"last_execution_status":null,"last_processed_time":null,"last_records_written":null,"created_at":"...","updated_at":"..."}
```

The calls mirror retention, with `Continuous query not found`, `Invalid query ID`, `Continuous query deleted successfully` and `{"executions":[...],"query_id":2}`. Differences:

- A database that is a directory of the Iceberg warehouse is refused, as in Go Arc (`continuous_query.go:458`), when the query is defined and when it runs. So is a destination measurement in which the warehouse lies; Go stores those rows, and nobody ever sees them **[diff]**. A change of only one of the two names is not checked until the run.
- `tag_columns` is JSON in the table. A damaged value counts as none.
- GET list takes `database` and `is_active` (anything but `true` means false). None: `null`. [run]
- **`is_active` defaults to true.** `retention_days` and `delete_source_after_days` are stored; no code read here uses them.
- **`interval` is not checked on create:** `"banana"` is accepted (201) and the job never starts. [run]
- 400 texts [run]: `query must contain {start_time} and {end_time} placeholders`; `invalid query: Dangerous SQL operation not allowed` (query unit's `ValidateSQLRequest`); `invalid destination_measurement: must start with a letter and contain only alphanumeric characters, underscores, or hyphens`; `invalid source_measurement: ...` for a dot or glob character; the create-time database rule with a lower-case `invalid database name: must start...`; `tag column "time" is reserved: time is always part of the dedup key and must not be listed`; `invalid tag column "_a": names starting with an underscore are not stored`; `invalid tag column "a b": only alphanumeric, underscore, and hyphen are allowed`.

Execute takes `{start_time, end_time, dry_run}`, no `confirm`, no licence:

```json
{"query_id":3,"query_name":"ok","execution_id":"cq-exec-70f66cc9","status":"completed","start_time":"2026-12-31T03:31:13Z","end_time":"2026-12-31T04:31:13Z","records_read":null,"records_written":2,"execution_time_seconds":0.0028645,"destination_measurement":"cpu_1h","dry_run":false,"executed_at":"2026-12-31T04:31:13Z"}
```

- Start: given, else the watermark (`last_processed_time`), else one hour ago. **Deliberate difference:** a watermark that is no time, which only another program can have stored, fails the run with 500, without a history row, until one with a `start_time` sets it again; Go Arc computes everything since the year 1. End: given, else now, cut to the second. **Deliberate difference:** an end ahead of now is now, as the answer and the history say. Rows with a later time can still arrive, and the next run begins where this one ended.
- 400 [run]: `Invalid start_time format`, `start_time must be before end_time`, `end_time may not be more than a minute in the future`, `Continuous query is not active`.
- Placeholders become `'2026-12-31T03:31:13Z'`, quotes included. Dry run: status `dry_run` plus `executed_query`. [run]
- An empty window since the watermark: 200, 0 records, `execution_id` `""`, no history row. [run]
- Failure: 500 `Execution failed: <reason>`, a `failed` history row, watermark unchanged. [run]
- Success writes the history row and the watermark in one transaction. **Quirk:** an explicit older window moves the watermark **back**, so the next run covers everything since and writes those results again. [run]
- One run at a time per query, 10-minute limit. Scheduled runs use `cq-sched-<8 hex>`.

Running the query (1447-1740):

1. Replace `FROM db.measurement` with `read_parquet(..., union_by_name=true)`, schema anchor first, skipping files an open compaction owns. JOIN and quoted names are not rewritten.
2. No `time` column in the result: every row gets the window start. **Quirk:** the first run's default start keeps its microseconds (`03:31:13.041198Z`). [run]
3. Types: UUID to text, DECIMAL to float64, DATE and TIMESTAMP to microseconds. A repeated column name: the last wins.
   **Quirk:** `sum()` of an integer column is HUGEINT and fails: `failed to write records: column value cannot be stored: measurement "cpu_1h": unsupported column type for 'n': *big.Int`. Users must cast. [run]
4. Write through the ingest buffer. `tag_columns` present in the result become `arc:tags` (`["host","ghost"]` gave `host` [run]); with none, the rows are marked `arc:dedup_exact`.

### 6.1 Running a query in the port (`pkg/lifecycle/cq_run.blood`)

1. Wait for the end of another run of the same query, within the 10 minutes.
2. Ask whether rows would be taken now. If not, nothing is computed (see the end of this list).
3. Wait until the rows of the source that were accepted before are in files, for at most 30 seconds. The end of the window is fixed before that. **Deliberate difference:** Go Arc reads only what is in files already. The source is the `source_measurement` of the definition; no other table can be read, because nothing else is rewritten. A measurement is stored before its time at most once in 5 seconds. When the rows are not in files in time, the run is a 503 with a `failed` row in the history, the window stays, and the next run covers it. That also holds for the first run of a query: its start becomes the `last_processed_time`. Then compute the rows from the files. When nobody can tell which files count, the run is a 503 without a row in the history.
   - **Rows that arrive after the run with a time before its end are still left out**, as from a client that sends late. A `query` that looks further back than `{start_time}` covers them.
4. Write the rows to files under `_continuous_queries/{database}/{run}/`, where nobody looks for data. Go answers once they are in the write buffer. Here they go neither through the buffer nor through the write-ahead log, and marked rows never share a file with others.
5. Take the lock on the files of the destination, for at most a minute, and look whether the files are still there: a deletion of the database removes them.
6. In one transaction, note the run in the history, the start of the next one, and how many files are to be published (`continuous_query_outputs`, this port's own table). **From here on the run counts.** Without a file, as for a query that was deleted during its run, there is no row either.
7. Make this transaction durable, hide the names of the files from queries, copy the files to their place, and write a marker beside the originals (`_published`). Then show all files at once, remove the note, make that durable, and remove the originals.

- **Each window is stored exactly once, also when the server is killed or loses power.** Before the first query is answered and before a compaction begins, a start of the server settles the runs that were cut off; the table in `pkg/lifecycle/cq_start.blood` has the cases. It does so with `continuous_query.enabled` off too. Tests kill the server at every call of storage and SQLite (`app/cq_kill_tests.blood`), and a real one at random moments (`scripts/cq_kill.py`).
- The file `_owner` of a run names the SQLite file with its note: a random identity, which that file keeps when it is moved or copied, and its path. A run counts when the file at that path, or the one that is used now, has its note. When the file at that path is gone or another one, or either cannot be read, nothing of a run without the marker shows, nothing is removed, and the log names the run at each start. If its SQLite file is gone for good, stop the server and delete its directory together with the files of the same names in the database: that can be a part of the window only.
- **On S3 an upload can arrive long after the server that sent it has given up or was killed.** So before a run writes a file to its place, and before a start removes one, the store must have ended all earlier uploads to that name. Otherwise the rows could come back after a compaction or a delete has removed the file. While the store cannot say so, the rows do not show; the next run or start tries again, and for a removal only the next start. (`scripts/cq_late_upload.py`; `storage.md` says which stores keep this promise.) A request to delete cannot be ended: if the start removes a run because an older SQLite file is there, gets no answer, and then the newer file is put back and publishes the run, the old request can still take its rows.
- An older copy of the SQLite file that is put back does not know the later runs. The start removes what was published of a run that had not finished. Windows of runs that had finished come twice, because the watermark in the copy is older; restore data and SQLite file together.
- When `_continuous_queries/{database}/` cannot be listed at a start, after five tries, queries of this database are refused until the next start, because half a run could show.
- A long run that was cut off holds up the start: each hour of output is a file that is read, written and synced, and queries of stored tables get a 503 meanwhile.
- A query sees all files of a run or none. A statement of several parts, or a query that reads its files while the last step happens, sees them as they were when it began.
- **When step 7 fails**, for example on a full disk, the answer is a 500 that says so, and the history has the run as `completed`. The rows do not show until the next run of this query, or the next start, has finished the step. Until then no other run of this query begins, and a row delete does not see these rows. When the query is deleted before that, the next start publishes them. When it is not known whether step 6 took effect, the answer is a 500 that says this; the next run finds out.
- When the files of a noted run are gone, because the database was deleted, its row in the history becomes `failed`, and the log names the time range. The next run does not begin earlier: the run counted, and its rows went with the database. The same can happen with a copy of `arc.db` that was made by hand: look whether the rows of this range are there. A backup by Arc has them. If they are missing, delete the rows of the destination from its start on, and run the query from there: a run for the range alone would also move the start of the next run back to its end.
- The column types of the output are saved before its files are written, because after a kill nobody would know them. When they cannot be saved, the run is a 503 and stores nothing. When the run is dropped after that, queries show its new columns with NULL only, and a later write of text to a column that would have been a number is refused.
- `arc compact` by hand refuses a database that has output here: it cannot tell which files count.
- **Before another server uses this directory, let this one start once and finish its open jobs.** The files under `_continuous_queries/` need the SQLite file with their notes, so move or copy both together.
- Names in the storage root that begin with `_` are nobody's database: queries, listings, writes, compaction, retention, row deletes, backups and the scan of the tiers leave them out. Only the deletion of a database removes `_continuous_queries/{database}/`, after all of its data files.
- **Differences** in what a column may hold: JSON is stored as its text (Go refuses it). DATE 'infinity', and a `time` that is NaN or outside of 64 bits, are refused (Go stores a wrong number). Some texts of DuckDB's errors about an unknown table differ. Everything else was compared with Go Arc for 104 queries. [run]
- When the server takes no writes, the run is a 503 with the headers of a refused write and a `failed` row in the history. A write buffer at 90% of `ingest.max_buffered_bytes` counts as well; Go stores such a run.
- A `start_time` after the watermark leaves out what lies between them, and an `end_time` before it moves the next run back.
- The whole result is in memory, outside of DuckDB's limit. Give a long time range in several runs.

## 7. Schedulers (`internal/scheduler/`, `internal/api/scheduler.go`) - licence required

Keep these gates. Both schedulers need a valid licence, at startup and again on every tick, reload and trigger (`license.go:107-116`). Without one at startup they are never created. Go Arc also has the reason `License tier does not include CQ scheduler feature`; it cannot occur, because every valid licence opens both. This section is [read] except the unlicensed answers.

- GET `/schedulers`, unlicensed: `{"cq_scheduler":{"enabled":false,"reason":"Enterprise license required"}, "retention_scheduler":{"enabled":false,"reason":"Enterprise license required"}}`. [run]
- Reload and trigger, unlicensed: 403 `CQ scheduler is not running: Enterprise license required`, and `Retention scheduler is not running: ...`. [run] Not running for another reason: 503.
- Running CQ status: `running`, `license_valid`, `job_count`, `jobs[{cq_id,cq_name,interval}]` (interval as a Go duration, `1h0m0s`). Retention: `running`, `schedule`, `license_valid`, `next_run`.
- Reload: 200 `{"message":"CQ scheduler reloaded successfully","job_count":n}`. Trigger runs all policies before answering: 200 `Retention triggered successfully`, 409 if one is running, 500 `Retention trigger failed: ...` (other policies still run).
- CQ jobs: one ticker per active query. Interval is a Go duration, raised to 10 s if shorter (`cq_scheduler.go:507`). First run after one interval. Create, update and delete adjust jobs at once; update waits for a run in progress.
- Retention: cron in **local** time, 30-minute limit for the whole cycle, overlapping runs skipped.
- Shutdown: a CQ run in progress is cancelled. In Go Arc a retention cycle is not cancelled; stopping waits for it. **Deliberate difference:** the port cancels the cycle, but only between steps that leave manifest, storage and history consistent. The execution is recorded as interrupted, never as completed or still running; the next run finishes the rest; the stop stays within the server's shutdown budget. Tests stop the cycle at each step.
- **Deliberate difference:** after 30 minutes a cycle begins no more policies, but the one that runs goes on to its end. The next cycle begins with the policies that were left. If a run were stopped while it still reads the ages of its files, it would delete nothing, and so would each later one. A run by hand has no limit either.
- Both schedulers are in the port: `pkg/lifecycle/schedules.blood` for retention, `pkg/lifecycle/cq_schedule.blood` for continuous queries.
- What a query has missed, because its last run took longer than the interval or the server was off, is one run from the watermark on, not one per interval. After a start the first run comes one interval later. At most 8 queries run at a time; one that is due meanwhile waits.
- A query does not run by its interval before the start has settled the runs of an earlier server, so it does not compute a window again whose rows this start still publishes. The one exception is a SQLite file that was exchanged for an older copy: see section 6.1.
- **Each window ends at the time of its run, and rows that are in the write buffer then are stored first** (section 6.1, step 3). Rows that arrive later with an earlier time are left out for good: a query for them needs a `query` that looks further back than `{start_time}`.
- While the rows of a source cannot be stored, each run is put off. One cause is a failed flush, of any measurement, whose rows wait for their replay from the write-ahead log: nobody can tell then which rows are missing. The run asks for the replay. Another is an `ingest.max_buffer_age_ms` of more than 30 seconds on a busy server, which stores few measurements before their time. The history gets a `failed` row when this begins or its reason changes, not with every try, and the log one line.
- An update or delete ends a scheduled run that goes on, unless its window counts already: then its rows are published. The answer of an update comes after that, the answer of a delete does not wait. While the run waits for files of the destination, it looks every 5 seconds whether it should end. A run by hand goes on. An update also begins the interval anew. A query whose interval cannot be read has no job, and the log says so.
- A reload reads the queries again and begins all intervals anew. It is needed only when the SQLite file was changed by something else. When the file cannot be read, the jobs stay as they are and the answer is a 500.
- When the queries cannot be read at the start, `running` is false and the scheduler tries again every 10 seconds. Go starts without a scheduler then.
- When a scheduled run is refused for now (the server takes no writes, the files are changing or in use) or cancelled, it has no row in the history, and the next one covers its window. During a restore it is due again after a minute, or after its interval if that is shorter, and the next ones count from that run: see section 5 of [backup.md](backup.md). The log says it once for the same reason. A run that fails has a row and a line in the log each time.
- A schedule that cannot be read is an error in the log, and the server starts without the scheduler, as in Go. `@daily` and the like cannot be read.
- The clock is looked at twice a second, so a cycle also starts when the machine slept through its time. When the clock is set back by more than a minute, the next time is computed again; a smaller step repeats nothing.
- The license is checked again before each policy, as in Go. A trigger that the stop of the server ends gets 503, as a single run does. The text after `Retention trigger failed: ` is that of the execute route, so it differs from Go's in its wording.

## 8. Needed from other units

| Unit | Needs |
|---|---|
| server | Router matching section 1 (case, trailing slash, raw parameters, JSON 404/405); auth levels; RBAC filter |
| server | One Go-compatible JSON decoder: case-insensitive keys, repeated keys, encoding/json error texts, absent/null/value |
| storage | List, list directories, stat, read, write, delete, batch delete, rename, fsync, remove empty directory, staged partials; name rules; case-folding check |
| ingest | Flush one database or measurement and wait; refuse while a flush failure or WAL recovery is pending; forget a database; write typed rows with tags |
| query | Literal masking; `ValidateSQLRequest`; the WHERE validators; time-range extractor; `db.measurement` rewrite; cache clear; client-safe error text |
| DuckDB | Dedicated connection, session settings, private instance, row iteration with types, **interrupt** for time limits, error class (binder or not) |
| auth | Shared SQLite handle; licence client |
| compaction | Files owned by an open compaction |
| schema | Anchor lookup and removal under `_schema` |

## 9. Cluster and cold tier, for later

- Databases: forwarding create, delete and list to the primary; the replicated database registry; peer flush before delete.
- Delete: 503 off the primary; compare-and-swap manifest changes; record-based delete; `allow_unreachable`; Raft batches of 1000.
- Retention and CQ: definitions replicated through Raft, adoption of each node's rows (the `*_dormant` tables), primary-only runs, watermark confirmation, `can_run` and `gate_role` in scheduler status.
- Files in cold storage: a row delete is in section 4, retention in section 5.
- Also absent on a plain single node: edge-sync receipts, re-home claims, Iceberg catalog cleanup.

## 10. Blood v0.0.28, tried in scratch packages

| Need | Result |
|---|---|
| Open a database file written by Go Arc | Works with `sql.sqlite`: read, insert, AUTOINCREMENT, foreign keys, WAL; `sqlite3` then reports integrity `ok` |
| Duplicate name | `sql.Error.UniqueViolation` |
| Absent, null or value in JSON | Works: an enum with its own `std.Json` impl and a declared default of `.Absent` |
| Case-insensitive JSON keys | **Gap:** `{"DAYS":7}` is read as absent. Repeated keys fail (documented, not tried) |
| `0 3 * * *` in local time | `schedule.CronSchedule` gives the right next run at a fixed offset; DST needs `next_after_with_offset` (not tried) |
| Keyword regex `(?i)\b(...)\b` | Works with `regex.is_match` |
| `http` router | **Differs:** `/databases/` and `/API/V1/Databases` are 404, `a%2Fb` and a name ending in a dot (`foo.`) never reach the handler, 404/405 bodies are plain text. `a%20b` stays raw, as in Go |
| Cancelling a DuckDB query | Not tried; the FFI shim needs `duckdb_interrupt` |

Nothing blocks slices 1 to 3. The JSON and router gaps need one shared fix in the server unit.

## 11. Slices

1. **Databases read and create:** list, get, measurements, create, marker file. Needs storage and server.
2. **Retention policies:** tables, create, read, update, delete, executions list. Needs SQLite only.
3. **Continuous query definitions:** the same shape, plus validation.
4. **Database delete.** Needs ingest flush.
5. **Retention execute:** dry run, then real. Needs DuckDB.
6. **Delete, dry run:** WHERE rules, time window, counting. Needs the query unit's validators.
7. **Delete, real:** rewrite, journal, leftovers, one-minute drain. Test by killing the process between each step of 4.5.
8. **CQ execute:** window, watermark, type mapping, write.
9. **Schedulers:** status and unlicensed answers first, then the CQ tickers and retention cron behind the licence.
10. **Wide-file rewrite and object storage rewrite.**

Pin every line marked **Quirk** with a test. The Go tests to port first: `databases_test.go`, `retention_test.go`, `retention_partial_update_test.go`, `continuous_query_test.go`, `delete_validation_test.go`, `delete_window_test.go`, `delete_journal_test.go`, `delete_leftovers_test.go`, `scheduler_test.go` in `internal/api`, and `internal/scheduler/*_test.go`.
