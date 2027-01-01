# Compaction: behaviour spec

Reference: Basekick-Labs/arc at `047188b2`. Paths are relative to that repo; `C/` = `internal/compaction/`, `A/` = `internal/api/`.

**[O]** = observed by running that commit (macOS arm64, local storage, standalone, DuckDB 1.5.6). **[R]** = read in the source only. A section's mark covers everything in it unless a line says otherwise.

Not run: S3/Azure/GCS storage, clusters, edge sync, Linux, non-admin tokens.

## 1. What it does

Compaction merges many small Parquet files of one partition into fewer, sorted, ZSTD-compressed files.

| Tier | Partition | Output goes to | Output suffix |
|---|---|---|---|
| hourly | `{db}/{meas}/YYYY/MM/DD/HH` | the same hour directory | `_compacted.parquet` |
| daily | `{db}/{meas}/YYYY/MM/DD` (all hours below it) | the day directory | `_daily.parquet` |

Each job runs in a child process (the same binary, `arc compact --job-stdin`) with its own in-memory DuckDB, so its memory goes back to the OS when it exits.

## 2. Config

Defaults: `internal/config/config.go:3070-3091` [R]. Env form `ARC_COMPACTION_<KEY>` [O for the keys used in the rig].

| Key (`compaction.`) | Default | Notes |
|---|---|---|
| `enabled` | true | false: no manager and no routes, so every route is 404 `{"error":"Cannot GET /api/v1/compaction/status"}`; 401 without a token [O] |
| `hourly_enabled`, `daily_enabled` | true | |
| `hourly_schedule` | `5 * * * *` | server-local time [O] |
| `daily_schedule` | `0 3 * * *` | server-local time [O] |
| `hourly_min_age_hours` | 0 | **values < 1 become 1**, with a warning at every default start [O] (`C/hourly.go:60`). The sample `arc.toml` sets 1 |
| `hourly_min_files` | 10 | 0 → 10 |
| `daily_min_age_hours` | 24 | ≤ 0 → 24 |
| `daily_min_files` | 12 | 0 → 12 |
| `daily_skip_file_age_check_days` | 7 | ≤ 0 → 7 |
| `max_concurrent` | 2 | 0 → 2; negative fails startup |
| `cycle_timeout` | `30m` | Go duration, > 0, else startup fails: `Failed to load config: invalid compaction.cycle_timeout "0s": must be a positive Go duration` [O] |
| `exclude_databases` | `[]` | exact names; applies only to cycles with no database scope |
| `refuse_misfiled_inputs` | true | §6.4 |
| `max_files_per_batch` | 30 | valid 2..500: < 2 → 30, > 500 → 500 (`C/tier.go:48`) |
| `temp_directory` | `./data/compaction` | made absolute at startup |
| `memory_limit` | `""` = auto | absolute size with B/KB/MB/GB/TB; `%`, bare numbers and MiB fail startup |
| `threads` | 0 = auto | negative fails startup |
| `completion_watcher_interval_ms` 1000, `completion_dir` "", `completion_orphan_timeout_ms` 600000 | | cluster only |

- **Auto memory** (`config.go:3839-3910`): with `database.memory_limit` set, that value / `max_concurrent`, floored to 2 decimals, same unit. Otherwise `detected memory × 0.8 / (max_concurrent + 1)` written as `<bytes>B`. Form observed.
- **Auto threads** (`config.go:3941`): `max(1, usable cores / max(2, max_concurrent))`.
- Also reads `ingest.sort_keys` (per measurement) and `ingest.default_sort_keys` (default `time`). `time` is appended when absent (`C/manager.go:2973`).
- A bad cron expression is fatal at startup: `expected exactly 5 fields, found 1: [bad]` [O].

In the port (`compaction_api.unit_settings`):
- Detected memory is what DuckDB takes by itself for the server, which is 80% of the memory or of the container's limit. It stays that where queries get less because the memory is small ([query.md](query.md), section 7). When DuckDB does not say, a job gets no limit of its own.
- `max_concurrent` above 64 becomes 64, with a warning.
- The start fails with `Failed to load config: invalid compaction.<tier>_schedule: ...`, but only for a tier that is on.
- `exclude_databases`: spaces around a name are cut, and empty and repeated ones dropped. A name that no database can have gives a warning.
- `temp_directory` is made at the start with mode 0700, and the start fails when that is not possible.
- `completion_*` is not read.
- An empty schedule is `5 * * * *` for both tiers.
- A license with `max_cores` lowers `threads` to that number, also when it was set by hand.

## 3. HTTP API

Group `/api/v1/compaction`, admin token on every route (`A/compaction.go:127-165`); no auth check when auth is disabled. The handlers' 503 `{"error":"Compaction not initialized"}` cannot be reached from `main`, which registers no routes without a manager [R]. JSON object keys are emitted in **sorted order** (Go maps), whole floats print as `1` and `0`, and `<`, `>`, `&` are escaped as `\u003c`, `\u003e`, `\u0026`. No token: 401 `{"error":"Authentication required","success":false}` [O].

### 3.1 Reads [O]

`GET /status`
```
{"manager":{"active_jobs":0,"total_completed":0,"total_failed":0},"schedulers":{"daily":{"enabled":true,"next_run":"2026-12-31T03:00:00<offset>","running":true,"schedule":"0 3 * * *"},"hourly":{...}}}
```
`next_run` is present only while running and carries the local offset.

`GET /stats`
Body: `compaction-fixtures.md`, "Stats".
- Key is spelled `total_manifests_recover`.
- Before any cycle, `last_cycle` has zeros and `"status":""`.
- `recent_jobs`: last 10, oldest first.
- **Per-tier totals are always 0**: `RecordCompaction` (`C/tier.go:355`) has no caller.

`<job>` rows, one per *attempt*:
Bodies: `compaction-fixtures.md`, "Job rows". A job error has `success:false`, `error`, `compression_ratio:1`. A crashed child has no byte or file counts at all. A job that wrote nothing is `success:true` without `compression_ratio`, plus `misfiled_inputs` when that is why.
`compression_ratio` = 1 − after/before.

`GET /candidates` (30 s timeout): `{"candidates":[{"database":"db1","file_count":13,"measurement":"cpu","partition_path":"db1/cpu/2026/11/10","settled":false,"tier":"daily","too_wide":false}],"count":1}`. Failure: 500 `{"error":"Failed to find candidates: ..."}` [R].

`GET /jobs`: `{"active_jobs":1,"jobs":[],"unit":"attempts"}`. `jobs` is always empty, even with a job running.

`GET /history?limit=&cycle_id=&boot_id=`: limit default 10, bad or < 1 → 10, max 100.
```
{"boot_id":"..","capacity":100,"matched":1,"page_size":1,"recent_jobs":[<job>],"retained":1,"total_jobs":1,"truncated":false,"unit":"attempts"}
```
- `total_jobs` counts **completed** jobs only: three failed attempts gave `retained:3,total_jobs:0`.
- With `cycle_id`: adds `cycle_id`, `cycle_status`, `cycle_failed_batches`, `cycle_started_batches`; failures add `cycle_failed_partitions`, `cycle_failed_partition_count` and, when cut, `cycle_failed_partitions_truncated` [R].
- Unknown cycle: **200**, `cycle_retained:false`, `oldest_retained_cycle`, `newest_retained_cycle`, `message`.
- Wrong `boot_id`: **200**, `boot_id_mismatch:true`, `cycle_retained:false`, empty rows, no `retained`/`total_jobs`/`truncated`.
- Bad `cycle_id`: 400 `{"error":"cycle_id must be a positive integer"}`.

`GET /cycles?limit=` (default 10, max 500), newest first: `{"boot_id":"..","cycles":[<cycle>],"newest_retained":2,"oldest_retained":1,"retained":2}`; `running_cycle_id` while one runs [R]; no `oldest`/`newest` when empty. The `failed_partitions` map is left out here, its count is kept [R].

`GET /cycles/:id?boot_id=` → `<cycle>` + `boot_id`:
```
{"boot_id":"..","cycle_id":2,"databases":["db1"],"discovered_batches":1,"discovery_errors":0,"duration_seconds":0,"failed_batches":0,"finished_at":"2026-12-31T04:32:58Z","interrupted_batches":0,"measurement":"cpu","skipped_too_wide":0,"source":"api","started_at":"2026-12-31T04:32:58Z","started_batches":1,"status":"completed","succeeded_batches":1,"tiers":["daily"],"unstarted_batches":0}
```
- `databases` is `null` for an unscoped cycle. Times are UTC, whole seconds; `duration_seconds` is their integer difference.
- Running: no `finished_at`. Failed: adds `error` (`"compaction cycle: 1 batch failures, 0 discovery failures"`), `failed_partitions` (`{"db8/cpu/2026/11/10":1}`), `failed_partition_count`.
- Claimed but not yet recorded: 200 with `"status":"claimed"` and a message [R].
- Bad id: 400 `{"error":"cycle id must be a positive integer"}`. Unknown: 404 `"error":"no retained record of this compaction cycle on this node"`, with three messages (none recorded, never seen, evicted; `A/compaction.go:944-960`). Wrong boot: 404 `"error":"no record of this compaction cycle in this process"`, `boot_id_mismatch:true`.

`GET /too-wide`:
```
{"count":1,"current_settings":"memory_limit=1MB threads=<n> max_concurrent=2 max_files_per_batch=30 cycle_timeout=30m0s","partitions":[{"failures":1,"files":12,"first_failure":"..","last_failure":"..","partition":"db8/cpu/2026/11/10","reason":"memory_error","settings":"..","skipped":true,"tier":"daily"}],"scope":"this node"}
```
`GET /misfiled`: `{"count":1,"files":[{"found_at":"..","max_time":"..","min_time":"..","partition":"..","path":"..","tier":"daily"}],"scope":"this node"}`.
`DELETE /too-wide?tier=&partition=` and `DELETE /misfiled?tier=&path=`: `{"cleared":1}`; no filter clears all.

### 3.2 `POST /trigger?database=&measurement=&tier=&wait=` [O unless marked]

Checks, in this order (`A/compaction.go:348-500`):

1. 400 `{"error":"wait must be a positive duration such as 90s or 5m"}` (capped at 10 min [R])
2. 400 `{"error":"Invalid database name: must start with a letter and contain only alphanumeric characters, underscores, or hyphens (max 64 characters)"}`
3. 400 `{"error":"measurement requires database"}`
4. 400 `{"error":"Invalid measurement name"}` (`^[a-zA-Z][a-zA-Z0-9_-]*$`, max 128)
5. 503 role gate: not ported (section 10)
6. 503 `{"error":"the server is shutting down","message":"compaction is not taking new cycles; retry once the server is back","stopping":true}` [R; in the rig the listener was already closed, so clients got a refused connection]
7. 409 `{"error":"compaction is paused cluster-wide",...,"paused":true}`: not ported (section 10)
8. 409 `{"boot_id":"..","cycle_id":2,"error":"Compaction cycle already running","is_running":true,"message":"A compaction cycle is already in progress. Please wait for it to complete."}`

- `tier` is comma-separated; empty = all enabled. **An unknown tier is accepted**: 200 and a completed cycle that did nothing.
- Success: 200 `{"boot_id":"..","cycle_id":2,"database":"h1","message":"Compaction triggered","status":"running","tiers":["daily"]}`. `database`/`measurement` only when given; `exclude_databases` only when unscoped and non-empty.
- `wait=60s`: polls every 250 ms, returns the `<cycle>` body with 200. On timeout, 202 with the trigger body and `"message":"the cycle is still running after the wait; it carries on. Poll /api/v1/compaction/cycles/{id}?boot_id= for its outcome"`. On shutdown, 202 `"status":"unknown"` [R].

## 4. Finding candidates

Pure function of (object list, now, config). No I/O beyond one listing per measurement. [R unless marked]

1. Databases = top-level directories, minus names starting with `_` or `.`, minus `compaction`. Measurements = their subdirectories.
2. Group files by partition. Hourly needs ≥ 5 path parts with range checks. Daily needs ≥ 4 and does **not** range-check (month 13 rolls over, as Go's `time.Date`).
3. Skip partitions newer than `now − min_age`.
4. Skip a partition whose newest **file-name** time is after that cutoff. Name parser: `C/daily.go:357` (tail `YYYYMMDD_HHMMSS_nanos_bN`, without nanos, nanos, `_YYYYMMDD_daily`, plain ingest names). Outputs count too, so a partition just compacted waits another `min_age` [O]. Daily applies this only to days up to `daily_skip_file_age_check_days` old, so older days compact at once [O].
5. `ShouldCompactByFileSuffix` (`C/tier.go:371`): total ≥ min_files **and** uncompacted ≥ min_files. Suffixes are tested after removing a `_rewrite_<digits>` DELETE suffix. For the daily tier only hour-level files count as uncompacted, but the candidate carries every file of the day.
6. **Settled day** (`C/daily.go:190`): older than the skip threshold, newest name time ≤ cutoff, ≥ 1 hour-level file, and either a daily output exists or there are < max(min_files, 2) hour-level files. A day with no readable file-name time is never settled. Its inputs are the hour-level files only, and one file is enough. Observed: 3 hourly outputs gave `"settled":true`. An old day that already has a daily file is never rewritten: late files go into another daily file. Settled candidates run after the others, ≤ 500 per tier per cycle; a run with the same files is not repeated for 7 days (in memory).
7. Split into batches of `max_files_per_batch`; a last batch of 1 joins the previous one. 62 files → 3 batches [O]. `batch_number` starts at 1.

Go iterates maps here, so partition order varies. The port orders partitions by path.

Differences in `pkg/compaction`, none reachable with names Arc accepts and sane settings:
- Ages above a million hours or days count as a million. Go is exact up to 2,562,047 hours and 106,751 days, then overflows.
- A year, month or day beyond ±10^9 is ignored.
- A job id over 200 bytes is cut before a multi-byte character, not inside it.
- A fraction of a second in a file name (`_060000.5_`) is accepted, as in Go, but not used when comparing times.
- The partition path is kept as it is in the storage key. Go cleans it (`a//b`, `..`).

The code is checked against Go's own output: [compaction-golden.md](compaction-golden.md).

Misfiled files are left out **before** files are grouped (`SetExclude`, `C/tier.go`), so a day is judged on the files a job could take. `GET /candidates` also leaves out pending files first.

Per-candidate filters inside a cycle, in order: files named by manifests → superseded DELETE rewrites and the `_delete_retired/` journal → misfiled → *pending registration* → *edge-sync eligibility* → too-wide.

## 5. Child process protocol

`arc compact --job-stdin` is handled before config is loaded (`cmd/arc/main.go:246, 7319`). Without the flag: stderr `error: --job-stdin flag required`, exit 1. Bad JSON: `error: invalid job config: ...`, exit 1. A job that fails still exits **0** with `"success":false,"error":"failed to compact files: ..."`. A setup failure exits 1: `error: failed to create storage backend: unsupported storage type: nope`. [O]

Job on stdin (`C/subprocess.go:30-102`); this exact shape was run:
```
{"database":"c1","measurement":"cpu","partition_path":"c1/cpu/2026/11/10","files":["c1/cpu/2026/11/10/05/x.parquet"],"tier":"daily","temp_directory":"/abs/compaction","batch_number":1,"sort_keys":["host","time"],"memory_limit":"1GB","threads":2,"storage_type":"local","storage_config":"{\"base_path\":\"/abs/arc\"}","partition_time":"2026-11-10T00:00:00Z","check_input_window":true}
```
Optional: `parent_finalizes_manifest`, `sort_keys_explicit`, `credentials`, `job_id`, `output_name`; cluster: `completion_dir`, `staged`, `inputs`.

Result on stdout:
```
{"success":true,"files_compacted":3,"bytes_before":3042,"bytes_after":501,"output_file":"c1/cpu/2026/11/10/cpu_20261231_043554_1798691754382226000_b1_daily.parquet","compacted_inputs":["..."],"sources_deleted":true,"metrics":{"storage_write_bytes":1115,"storage_writes":2}}
```
Optional: `error`, `misfiled_inputs`, `manifest_path`. The parent adds `metrics` to its own counters.

- stderr is JSON log lines. The parent re-logs each at its own level, the raw line as the message, plus `subprocess=compaction` [O].
- Storage credentials travel only in the job JSON: never argv, environment or logs.
- Setup: `SET GLOBAL TimeZone='UTC'` and `SET GLOBAL enable_geoparquet_conversion = false` (either failing fails the job); `memory_limit`, `threads`, `temp_directory={temp}/{jobID}/duckdb-spill` (failing only warns).
- SIGTERM/SIGINT cancels the job. The parent cancels with SIGKILL.
- Parent error text matters, because it is shown and classified: `subprocess failed: signal: killed (stderr: ...)`, `subprocess failed: exit status 1 (stderr: ...)`.

### 5.1 The child in the port

`run_in_child` starts this binary, and `child_main` is what runs in it. For an object store see section 5.2.

- The request has the names above and three more. `stop_at_eof`: the parent keeps standard input open until the child has ended. `leave_inputs`: the child stops when its output is published, and the parent deletes the inputs and the manifest. `wal_directory` is for a job by hand (section 11, the write-ahead log). Unknown names are ignored. Without `stop_at_eof` the end of the input means nothing, so a request can come from a file.
- The result has the names above except `metrics` and `manifest_path`, with every field always present, and `outcome`, `held`, `open`, `repeated_rows` and `notes`. The child logs nothing: what is worth a line is in `notes`. Errors of the setup go to standard error with exit code 1. The text after `invalid job config:` is the port's own.
- **By hand** (without `stop_at_eof`) a job runs only while no server and no other job runs, or it ends with `the storage is in use by a server or another compaction job` and exit code 1. It keeps them away in turn: a server gets `Busy` until it is over. For this a server keeps `{storage}/.compaction-jobs-held.lock` locked (shared) from `run_background` to its end, as does every hold, and the job takes it exclusively. For the time before that it also tries `.arc-server.lock`, which a server has from the beginning of its start, and gives it back at once.
- **The child keeps `{storage}/.compaction-jobs.lock` locked (shared) while it runs.** The kernel frees the lock when it ends in any way. It is next to the data because the temporary directory can be another one after a restart. Another file, `.compaction-jobs-{pid}.lock`, is locked by this child alone and tells its process id. A job runs without it when it cannot be made. A child that is killed leaves it behind, unlocked; the next start of a server removes it.
- **A stop** is SIGTERM, SIGINT, or, with `stop_at_eof`, the end of the input, which means that the parent is gone. It is heeded during the merge and before the manifest is written, and the outcome is `stopped`. After that the job goes on to its end.
- **The parent kills the child** (SIGKILL) at the time limit or when it is told to stop. The limit also counts while the child does not read its request. That is not a failure to retry: the outcome is `Stopped`, or `Failed` with `open` when a manifest is there.
- **After any end without a result the parent looks at storage.** If there is a manifest of this job or for one of its files, or storage cannot say, the job is `open`: its output may be there. An open job is never split or tried again before recovery. The parent then removes the job's temporary directory.
- **After a published output the parent deletes the inputs**, then the manifest. First it waits for the queries that began before the output was there, and for the write-ahead log (`Readers`, section 11). That time does not count for the job's limit, and the child has ended by then. When the parent is told to stop meanwhile, the inputs and the manifest stay for recovery. When the table is published for other engines, they stay for the background task (`Published`, section 11).
- `run_split` splits as section 8 says, under one hold for all parts. It ends at the first job that failed for good, was stopped, was held or is open.

**When the server dies and its child does not.** The hold in `FileLocks` died with the server. So a new server gives no hold, to anyone, until the lock file was free once. Recovery, jobs, DELETE and retention wait for the old child this way, and get `Busy` when it takes longer than they can wait. A child that hangs for ever blocks them for ever, and has to be killed by hand ; the reason in `Busy` names its process id. A second server on the same directory waits before it reads anything ([storage.md](storage.md#one-server-for-each-directory)). Not supported is a network file system without `flock`.

Kills are tested on a real child in `pkg/compaction_crash`: at each call that writes, syncs, renames or removes a file; the same for the calls of the server itself, which deletes the inputs; while the server waits for a query; and with a child that hangs in each of them until its server dies or its time is over. Every row is counted afterwards, and also as a query sees it: while the child hangs, and after a kill before recovery. CI runs these. Kills at random moments, which also hit DuckDB's own writes, are run by hand.

### 5.2 Files in an object store

`run_on_copies` instead of `run_in_child`, when the hot store is no local directory. The child sees nothing of the store:

1. The server copies the inputs into `{temp_directory}/{job id}/store/`, under their keys. A size other than in the listing ends the job. A file that is gone is left out.
2. The child of section 5.1 merges them there, as if that were the storage. So no other process than the server changes the store, and the child gets no credentials.
3. The server stores the child's manifest and then uploads the output. Both are under the names that the child gave them.
4. From there it is as on a disk: wait for queries and the log, delete the inputs, delete the manifest.

- **Before the manifest** the server looks at the store again. The job ends when an input is gone or has another size, another manifest names it, or the output or the manifest exists already. The merge has taken time, and rows that were deleted meanwhile would come back.
- **Each step is confirmed before the next.** A manifest whose write got no answer is read back, and without it no upload begins. It can still arrive later. Then it keeps its files from other jobs until the background task looks for new manifests, every 5 minutes, and ends it. When that look fails, nothing changes. After an upload that failed or got no answer, `settle` makes sure that it cannot appear any more, and the size of what is there decides. When `settle` or the look fails, or the store confirmed an upload that is not there, the manifest stays, and recovery goes on from there.
- **Recovery never takes an output back.** A request to delete an input that got no answer can still arrive, and then the output has the only copy of its rows. So a store that does not answer, or an output with another size than in the manifest, leaves everything as it is. An upload is there as a whole or not at all, so another size is not the job's doing: it needs an operator. After a DELETE the log says then that deleted rows are visible again. A file without rows does not matter: the job goes on. Section 7 describes what happens on a disk.
- **An output that is not there** is only taken as missing after `settle`. An upload of an earlier server can end while the new one runs, so queries count from the moment when recovery first saw the output, not from its start.
- **Time.** The limit of the job, and a stop, count before each part of a copy or an upload. One part can take as long as the store's client waits. The wait for queries does not count, as on a disk.
- **Room.** Before each copy the volume of `temp_directory` must have room for the files that are missing and once more for all of them, and keep 1 GiB, or a tenth of the volume if that is less. Otherwise the job fails and changes nothing. Jobs at the same time each look for themselves, and what DuckDB writes to disk during the merge is not counted.
- A failure of the store, a failed copy, or a change in the store during the job is no reason to halve the job or to leave the partition alone. A settled day is tried again in the next cycle. A disk that is full during the merge itself counts as on local storage.
- **Permissions.** Besides reading, listing, writing and deleting objects, the credentials need to list and abort multipart uploads. Without that, `settle` fails, and an interrupted job stays open.
- Keys that differ only in letter case cannot be copied to a volume that takes them for one. Such a job fails. Arc makes no such names.

- **`replace_file`** has a new file instead of the copies. It stores the manifest and the new file as in step 3, and leaves the local file for its caller. It does not look at the store again before the manifest: its caller has had the hold since before it read the file. `stop` ends it before the first change or before a part of the upload. It says that nothing was changed when it had not begun an upload, or when the new file cannot appear any more and the manifest is not there. Otherwise the job is `open`: queries read one of the two files, and `settle` decides which stays.
  - The manifest of a replacement that has failed can still arrive. It does nothing to the files. But until the background task has found it, within 5 minutes, another DELETE of rows of the measurement gets 503. When a later one had already worked, the log says that a record without files was removed.

Not on an object store: `arc compact` by hand. Two servers on one bucket and prefix are not supported.

## 6. The job

Order (`C/job.go:361`): temp dir `{temp}/{jobID}` (0700) → get inputs → validate → DuckDB → write manifest → publish output → delete inputs → delete manifest → remove empty directories up to the measurement → remove temp dir.

### 6.1 Names
- Output: `{meas}_{YYYYMMDD}_{HHMMSS}_{unixnano}_b{N}_{compacted|daily}.parquet`, UTC [O]. The stamp is strictly increasing within a process (`internal/storage/filename.go:70`).
- Job id: `{db, "/"→"."}_{partition, "/"→"_"}_{unixnano}_b{N}` [O]; over 200 bytes: first 183 + `_` + 16 hex of its SHA-256 (`C/staged.go:337`).

### 6.2 Inputs
- Local: read in place; a missing file is skipped. Remote: 4 parallel downloads to `{index}_{basename}`.
- Valid = ≥ 12 bytes with `PAR1` at both ends. A corrupt file is skipped and left in place while the rest compacts [O]. None valid → `no valid parquet files found`.
- A path with glob characters fails the job.
- No column named exactly `time` → success, nothing written, inputs kept; the partition is a candidate again next cycle [O].

### 6.3 SQL [O for effect, R for text: `C/dedup.go:196-340`]

`<norm>` = `COALESCE(TRY_CAST("time" AS TIMESTAMPTZ), make_timestamptz(TRY_CAST("time" AS BIGINT))) AS "time"`
`<read>` = `read_parquet([...], hive_partitioning=false, union_by_name=true)`
`<opts>` = `FORMAT PARQUET, COMPRESSION ZSTD, COMPRESSION_LEVEL 3, ROW_GROUP_SIZE 122880`

Plain: `COPY (SELECT * FROM (SELECT * REPLACE (<norm>) FROM <read>) <order>) TO '<out>' (<opts>)`

Exact dedup:
```
CREATE OR REPLACE TEMP TABLE arc_compaction_staged AS SELECT * REPLACE (<norm>) FROM <read>;
CREATE OR REPLACE TEMP TABLE arc_compaction_dupkeys AS SELECT <tags>,"time" FROM arc_compaction_staged GROUP BY ALL HAVING count(*) > 1;
COPY (SELECT * FROM (
  (SELECT * FROM arc_compaction_staged s WHERE NOT EXISTS (SELECT 1 FROM arc_compaction_dupkeys k WHERE <match>))
  UNION ALL
  (SELECT DISTINCT * FROM arc_compaction_staged s WHERE EXISTS (SELECT 1 FROM arc_compaction_dupkeys k WHERE <match>))
) <order or ORDER BY "time">) TO '<out>' (<opts>[, KV_METADATA {'arc:dedup_exact': 'true'}]);
```
`<match>` joins `k.<col> IS NOT DISTINCT FROM s.<col>` with AND.

- **Order:** `"time"` alone, or, when the first key is not time, `epoch_us("time") // 3600000000, <keys>..., "time"`. Keys with no column are dropped (ASCII case-insensitive).
- **When dedup runs:** some input footer has `arc:tags` (comma-separated, union over files; a name outside `[A-Za-z0-9_-]` turns dedup off), or has `arc:dedup_exact` / `arc:dedup_time` = `true`. A footer read error turns it off with a warning.
- Only rows equal in **every** column are removed. 26 rows → 14 with 12 repeats [O].
- Missing columns become NULL through `union_by_name` [O]. Output mode 0600 [O].
- Columns with several types get the type that DuckDB finds for all files. When one of them is a DECIMAL, a date or a time (also inside a list, map or struct) and that type would lose exact values, the port merges nothing: the files stay as they are, the job counts as succeeded, and a warning names the column and its types. The next cycle tries again and warns again, except for settled days (section 8.1). DECIMALs and signed integers are merged when the longest whole part and the longest fraction have 38 digits together at most; an integer counts as 19.

### 6.4 Misfiled inputs [O]
Before merging, read each file's min/max time. If any row is outside the partition's hour or day, the job compacts nothing, succeeds, and reports the file. The parent stores it in `{temp}/misfiled.json`; the next job runs without it.
```
[{"tier":"daily","path":"db5/cpu/2026/11/10/05/x.parquet","partition":"db5/cpu/2026/11/10","min_time":"..Z","max_time":"..Z","found_at":"..Z"}]
```
≤ 100,000 entries; ≤ 500 vanished paths pruned per cycle [R].

### 6.5 Publishing
Local: chmod 0600, fsync, rename into the storage root, fsync the directory. Falls back to a streamed copy when rename is impossible (other filesystem). A failed upload deletes the manifest.

### 6.6 The job in the port

`run_job(spec, db)` returns a `JobReport` and never fails: the outcome says how the job ended, and `notes` holds what the caller should log. It is for local storage so far.

- The caller holds off every other job, DELETE and recovery on these files, from listing them until the job is over. While a manifest remains, nobody may rewrite the files it names before recovery has settled it. The caller also leaves out files that a DELETE has replaced and not yet removed. The job checks what it can:
  - A file that an unfinished job owns ends the job as `Held`, and so does an unfinished job with the same id.
  - Every input must still be the same file, by file id, size and modification time, just before the manifest is written.
  - The output must not exist yet.
- Only files that were read are in the manifest, and only those are deleted. Corrupt files, and files whose key can never be valid, stay.
- A failed publish keeps the manifest, whatever storage shows afterwards. `Failed.open` is true when a manifest can be in storage: the next recovery settles it.
- A copy that fails removes the part that arrived. Recovery does the same for an output that is missing.
- After the copy or move, the size in storage must be the size of the local file.
- `db` must have `TimeZone` UTC, `enable_geoparquet_conversion` false and no `default_collation`, or the job fails: other settings would write other times and types, or find different texts equal.
- A key that is in the list twice, or a file with two names, is read once. Both names are deleted.
- **Repeated rows** are removed as in 6.3. Compacted files carry `arc:tags`, so later passes deduplicate them. The cases `s3/compacted`, `swap/compacted-again`, `swap/compacted+live` and `swap/compacted-again+live` have the mark in `conformance/exceptions.toml`. The mark holds the tags of all inputs that have a column, sorted. Files from a continuous query keep `arc:dedup_exact`.
  - Rows are repeats when DuckDB finds them equal, once each column has one type for all files. So `0.0` equals `-0.0`, two texts that are no time are both NULL, and whole numbers above 2^53 can become equal when another file has the column as DOUBLE.
  - `JobReport.repeated_rows` is the number of rows left out.
  - A tag that is there twice in another case (`Host`, `host`) counts once, as DuckDB sees one column.
  - A bad tag name turns removal off for the job, with a note, and the output has no mark.
  - When the marks or the columns of the inputs cannot be read, the job fails and the inputs stay.
  - On the same four inputs (240,000 rows, 73,461 repeats, missing tags and columns, text times) the output had the same rows in the same order of time and tag as Go Arc's. Go Arc can query and compact these files. Checked by hand, not in a committed test.
- On the same inputs (300,000 rows, text and timestamp times, missing and nested columns, a corrupt file, sorted by tag and time) the output had the same bytes as Go Arc's, and the same files were left.
- The hold is `FileLocks` (section 11). A cycle takes it for each partition (section 8.1).

## 7. Crash recovery [O unless marked]

Manifest at `_compaction_state/{tier}/{db}/{jobID}.json`, mode 0600, 2-space indent, fields in this order:
`output_path, output_size, input_files, database, measurement, partition_path, partition_time, tier, status` (always `"pending"`)`, created_at, job_id`. Full body: `compaction-fixtures.md`, "Manifest".
A name over the storage segment limit becomes the first 16 bytes of its SHA-256 in hex [R].

Recovery runs at the start of every cycle, for all tiers, limited to the cycle's database/measurement:

| State | Action |
|---|---|
| Body does not parse | copy to `<name>.quarantined`, delete the original; an error in the log names both, and `arc_compaction_manifests_parked_unparseable_total` counts it |
| Output key invalid | copied and deleted in the same way; a warning, not counted |
| Output missing | delete the manifest; inputs compact again. The port reports inputs that are missing too |
| Recorded size ≤ 0 | error, kept [R] |
| Size differs, all inputs present | delete the output, then the manifest |
| Size differs, an input is missing | **delete nothing**, keep the manifest, log an error; the cycle ends `failed` with `discovery_errors:1`, every cycle, until someone resolves it. Other partitions still compact |
| Size matches | the port makes the output durable first. Then delete the inputs, then the manifest. A failed delete keeps the manifest |
| `empty` is set (port), whatever the size | as when the size matches, but after the inputs are gone for good the output goes too, and then the manifest |
| No output, `empty` is set and no input is there (port) | the last pass came as far as the output: delete the manifest, nothing is reported as missing |
| The output cannot be made durable (port) | as when the size differs |

- Files named by a manifest are never candidates.
- When deletes fail after publishing, the job still reports success and the manifest stays. With 12 undeletable inputs and the output all present, `count(*)` returned the right 13, because queries leave the inputs out (`OpenJobs`). The next cycle finished the job.
- A parked manifest, or an input whose key can never be valid, needs an operator: its rows may be in the output and in the inputs.
- In the port, `recover` returns what happened to each manifest and the caller logs it. Go's hooks for edge sync are not ported yet. They belong between the size check and the deletes, and before the manifest is removed.
- Recovery must not run while a job runs, in this process or another: a job that has written its manifest and not yet published looks like one that never will.
- The port keeps a manifest whose output is one of its own inputs or a manifest. No job writes one, and following it would delete the only copy.
- A stop while inputs are being deleted ends the pass and keeps the manifest. Go calls that a cancelled cycle.
- Manifests older than 7 days get a warning in Go. The port returns `created_at` for that.
- **Power loss** (not a killed process): the port calls `Storage.sync_removed` after it has deleted the inputs, and deletes the manifest only when that succeeds. Otherwise an input could be back without its manifest, and its rows would be stored twice. The port also calls `Storage.sync` for the output before it deletes the first input, since the job can have ended before its own last sync. When a sync fails, or the job's own publish does, it sets `output_size` in the manifest to 9223372036854775807: a second sync can succeed although the bytes are lost, so every later recovery discards that output, or keeps it when an input is missing. Any error of the sync counts, so at worst a good output is made again. The output of a job that replaces a file for a DELETE is kept when a sync fails, and tried again later: see `replace_file`. A discarded output's removal is made durable before the manifest goes, also when an earlier pass deleted it. Not covered: a disk that also refuses the changed manifest, and volumes that cannot sync directories.
- Manifest bodies that only a damaged or foreign writer produces can be judged differently from Go: hours of one digit, offsets of 24:00, `output_size` of -2^63 and unknown fields nested hundreds of levels deep are parked here and accepted there.
- The port looks at the manifests on every call of `files_in_manifests`. Go keeps the result for 30 seconds.
- At startup every *directory* under `temp_directory` except `.completion` is removed; plain files, such as the two memos, stay (`C/manager.go:3172`) [R].

## 8. Cycles, retries, memos

- One cycle at a time per process. Ids start at 1 per process; `boot_id` is 16 hex digits. In memory: 500 cycles, 100 attempts, 200 failed partitions per cycle. Error text is cut at 512 bytes + `... (truncated)`. [R except ids and boot_id]
- Status: `running`, `completed`, `failed`, `timed_out`, `cancelled`, `paused`, `stopped`. Source: `api`, `scheduler`.
- Up to `max_concurrent` partitions at once; batches of one partition run in order; a tier finishes before the next starts [R].
- **Splitting** (`C/manager.go:1704`) [O]: on a recoverable failure, halve the files and run the halves in order; stop below 4 files or at depth 4. If the first half fails, the second is not tried. 12 files give two outputs of 6 when the first try fails.
- **Classification** (`C/subprocess.go:616`), first match wins; rule 1 tests the error text as it is, the others test lower-cased text:
  1. text has `signal:` and `segmentation fault` → segfault; `killed` → killed; `aborted` without a memory marker → aborted (all recoverable)
  2. `out of memory`, `cannot allocate`, `memory allocation failed`, `bad_alloc` → recoverable, `memory_error`
  3. `binder error`, `catalog error`, `parser error` → permanent
  4. `no files found that match`, `permission denied`, `no such file`, `access denied`, `not found` → permanent
  5. anything else → recoverable, `unknown`

  A child that exits with code 137 or 139 is judged by its text too, by rules 2 to 5.
- **Too-wide memo** `{temp}/too_wide.json` (0600): a partition that fails at the smallest batch. `memory_error` skips after 1 strike, until settings or files change. Other memory signs, and an attempt that used ≥ 90% of the cycle budget, need 2 strikes and expire after 24 h [R]. Fields: `tier, partition, files, reason, strikes, settings, first_failure, last_failure` [O]. The next cycle reports `skipped_too_wide:1` [O].
- **Metrics**: `arc_compaction_{jobs_total, jobs_success_total, jobs_failed_total, jobs_interrupted_total, scheduled_skips_total{tier=hourly|daily|other}, partitions_skipped_too_wide_total, partitions_too_wide, inputs_misfiled_total, files_misfiled, open_jobs_unresolved, files_compacted_total, bytes_read_total, bytes_written_total, manifests_recovered_total, manifests_parked_unparseable_total}` [O]; cluster: `copy_fallback_total, finished_total, wedged_total`.

### 8.1 The cycle in the port

`Cycles` holds the right to run a cycle, the counters and the records. `run_cycle(claim, settings)` runs one and returns when no job of it runs any more. `compaction_api` calls it (section 9.1).

1. While queries cannot read stored files, nobody knows what an earlier server left, so the cycle ends as `failed` with the reason.
2. It ends the open jobs of its databases, as the background task does (section 7). One that cannot be ended makes one discovery error for all of them. One whose files are in use, or that waits for a query, the write-ahead log or `Published` (section 11), is no error. This happens also when none of the wanted tiers is on, but not in a cycle without any tier.
3. Tier by tier it reads all manifests once, lists each measurement and finds candidates. This first look has no hold, so it is only a hint.
4. One of `max_concurrent` tasks takes a hold on the partition alone, waits at most 5 s for it, and looks again. What it finds then is what it compacts. Then it takes the position in the write-ahead log for all its jobs (`log_moment`, section 11). A partition whose files are not free counts as unstarted, and the others of that database are not waited for any more. The number of discovered batches is corrected to the second look.
   More than 64 count as 64.
5. Settled days come last, at most 500 per tier and cycle.

- **Left out before the candidates are found:** files that an unfinished job names, files that are hidden (section 11), both files when an old one and its `_rewrite_` are there, and files that a valid note in `_delete_retired` names. When the notes cannot be listed or read, the cycle fails. When the manifests cannot be listed, the tier is skipped with one discovery error. When one that may be about a measurement cannot be read, that measurement is.
- **Names.** A named database or measurement that is not one path component, or that is no database directory, makes the cycle fail. The route checks names first, with its own answers.
- **The write-ahead log.** When a job is merged but the log is not done after 30 s, no other job begins in that database in this cycle: each would wait in the same way and leave another manifest. Its batches count as unstarted.
- **Ending early.** `Cycles.halt(.Stop)`: running jobs finish, no other batch or half begins, and the cycle is `stopped` if something was left to do. `.Kill`, or the end of `cycle_timeout`: the child processes are killed, and what did not succeed counts as interrupted, never as failed. A child that somebody else tells to stop, such as a service manager that signals all processes, counts as interrupted too, and the cycle is `stopped`.
- **Numbers.** A batch whose files are halved counts once. It succeeded when its last part did. `started` is always `succeeded + failed + interrupted` once the cycle is over. A batch whose files another job has is taken off `started` again; when only a later half meets such a file, it has failed.
- `total_manifests_recover` counts the jobs that a cycle ends, not those of the background task, and not those of a DELETE.
- **What a cycle leaves alone** is in `LeftAlone`. `LeftAlone.Kept(dir, sizes)` keeps the first two lists in `compaction.temp_directory`; `sizes` is `CycleSettings.sizes()`.
  - *Too wide* (`too_wide.json`): a partition whose job failed for lack of memory (`memory_error`, `killed`, `segfault`, `aborted`) when it could not be halved again, or used 90% of the cycle's time. It gets at most one strike per cycle, and goes off the list when a job merged files and no batch failed so. `memory_error` holds for 7 days after the last failure, the others need two strikes and hold for one. When the server itself had no memory to begin a job, that is no strike. It is tried again when there is a new file that is no output of the tier, when `sizes` differ, or when the failed job read an output of the tier and the next one does not.
  - *Misfiled files* (`misfiled.json`): left out before the candidates are found, so a day with too few other files is a settled one. A file with rows of another day that the hourly tier finds is left out by both tiers. At most 100,000 entries. A list of more than 2,000 is written at the end of a cycle and not with each file that is found. Then the cycle also looks for the next 500 of the files in storage and forgets those that are gone; it stops looking when its time is over or the server ends.
  - *Settled days* (in memory): a day whose last job failed for good or found nothing to merge is left alone for 7 days, or until it has a new file. A job that was interrupted, that met a file of another job, that needed more memory, or whose refused files are now on the list does not count.
  - A partition that is too wide or left alone as settled takes none of the 500 places.
  - A cycle over everything, without an error or work left out, forgets the too wide partitions that are not due any more.
  - A list that cannot be read is empty, and one that cannot be written holds until the restart. Both are logged.
- **Metrics.** Each job counts once in `jobs_total` and in one of `jobs_success_total`, `jobs_failed_total` and `jobs_interrupted_total`; a halved batch is several jobs, and one that met a file of another job is none. `manifests_recovered_total` counts what the background task ends too. `scheduled_skips_total` has the tiers `hourly` and `daily`.

## 9. Schedule and shutdown

- Two cron schedulers, hourly and daily, sharing one cycle claim. A real tick was observed (`"source":"scheduler"`).
- A tick that finds a cycle running waits for it and runs once; at the scheduler's next tick it gives up, warns and counts a skip [R].
- Cron grammar is robfig v3, 5 fields. Observed: `@daily` and `@every` rejected; day-of-week `7` rejected; `?` accepted; a `TZ=`/`CRON_TZ=` prefix accepted; `0 0 30 2 *` accepted but never fires.
- Shutdown in Go Arc (`cmd/arc/compaction_shutdown.go`): first, no new cycles, and the running one stops at its next batch. After the ingest flush and WAL close, wait for it. At `server.shutdown_timeout` minus a fifth, SIGKILL the child, then continue. Observed with a 6 s timeout: exit after 5 s, no child left, inputs intact.

### 9.1 In the port

`compaction_api.run_cycles` is one background task. It looks at the clock and for a request's cycle ten times a second, and runs one cycle after another.

- A trigger claims the cycle and leaves it to this task, because a request handler cannot start one that goes on after its answer. So `cycle_id` is known at once, and a second trigger gets the 409.
- A schedule whose time comes while another cycle runs gets one cycle after it. Times that pass meanwhile are skips: they are counted and logged together. A clock that jumps by more than 7 days is no skip.
- With the same time for both, the hourly cycle comes first and then the daily one. Both `running` fields in `/status` are true until the server stops.
- A trigger with `wait` holds a worker of the server. At most 4 wait at a time; the next one gets its 202 `running` at once. A client that has left, or a server that stops, ends the wait.
- **Stop.** With the signal to stop, no other job, cycle or trigger begins, and a trigger that waits is answered at once, with 202 when its cycle still runs. Once the last request has ended, `finish_units` writes the ingest buffer and then waits for the running jobs. Both together have half of `server.shutdown_timeout`. A job that still runs then is killed, and the next start settles what it left. A job that is over but whose old files are still in use or in the write-ahead log leaves its manifest. That is in order: the next server goes on with it.
- **The clock.** When it is set back, the next times are found again from there.
- **At the start**, while no job can run, directories in `temp_directory` that are named like a job are removed. Everything else there stays.

## 10. Clusters

Not ported: the port is a single server. So there is no compactor lease, no role gate, no pause and no staged commit, and none of their fields in the answers. `paused` in `/stats` is always false.

## 11. Interfaces

**Needed from other units**

| Unit | What |
|---|---|
| storage | list with size, read, write, streamed write, stat, exists, delete, batch delete, list directories, adopt-by-rename, remove empty dirs, key validation and segment limit, `StripRewriteSuffix`, `NameTime`, `ReadRetired`; a backend that can be rebuilt from a config string plus credentials in a child |
| duckdb | open in-memory, several statements on one connection, text/int/NULL results, unmodified error text, cancel |
| config | the keys in §2, detected memory, usable cores, sort-key parsing |
| server/auth | admin middleware, 404 fallback, shutdown phases |
| ingest | footer `arc:tags`, `arc:dedup_exact`; ingest file names |
| metrics/log | the counters in §8; JSON log lines with levels |

**Provided to other units**

**`current_files(prefix, stop)`** lists the files that a query of `database/measurement/` would read now, with sizes and times, so that each row is in them once. It gives the listing without what `OpenJobs.view` leaves out, and only when the view is the same before and after it.

- `files` is empty only when the table has no files. The call fails with `Undecided` when the view refuses, storage cannot be read, a directory on the way is a link behind which nothing is listed, or jobs begin and end for 30 s without a pause.
- `unusable` has the files that no key can name. A query can read them all the same, so their caller decides what they mean.
- `changes` is the number of the view. Another number later means that files went or came back. New files of ingest do not change it.
- The caller holds the table in `Readers` or `FileLocks` while it reads the files. Under a hold of `FileLocks` no job changes them.

**`Elsewhere`** is what the unit for cold storage says about hot files. Compaction declares it, and that unit provides it together with `OpenJobs.AndElsewhere` on top of `OpenJobs.Live`; without tiering neither is there. Whoever changes files then learns of it from `OpenJobs`:

- `hidden(prefix)` also has the files that count in the other store, or of which that is not decided. No job takes them. It fails with `Busy` when `blocked(prefix)` has a reason, because nobody can name these files then. Only for the empty prefix it does not: one table must not stop all others.
- `blocked(prefix)` tells why nobody may change the files under the prefix now: a day, a table, or a database, which is blocked as soon as one of its tables is. A cycle leaves the table out with one discovery error.
- `view(table)` has the files in the other store as `elsewhere`, and then `refuse` as well, so that whoever only reads hot files stops. It is `.Some` only when no job and no other owner refuses. Who reads these files too, and leaves out `not_hot`, may pass over that one refusal; queries do. `changes` also counts the changes there.
- `tables_elsewhere()` names the tables that have files there or may have some. It fails while nobody can tell.
- `before_delete(files)` comes right before the old files of a job or a replacement are deleted, under the hold, also when recovery does that. When it fails, the old files and the manifest stay, and the next try asks again.

A job by hand is refused when `_arc_tiering/files/{database}/{measurement}.json` is there, whatever it says. So it is for every table when there is something at `_restore_state/journal`, or when it cannot be looked at: a restore has then exchanged only some of the files.

`wait_for_queries(prefix, stop)` is `wait_for_readers` without the write-ahead log, for files that no flush has written.

**`Published`** is what the unit that publishes tables for other engines (Iceberg) does for compaction. Compaction declares it, and that unit provides it together with `OpenJobs.AndPublished` on top of `OpenJobs.Live`. Without them nobody waits.

- `publishes(measurement)` says whether anything of the table is published. When not, nothing below happens. `changed` and `settle` are about a table that is.
- `changed(measurement)` comes when queries read other files than before: when a job is done or a file was replaced, when the background task finds an open job, and when an open job was ended. It can come more than once, and also for a table that is not published.
- `settle(measurement, limit)` comes when queries leave the old files out, before these are deleted. It answers whether what is published names none of them any more.
- **A finished job does not wait for this**, only for queries and the write-ahead log as always. Then it leaves its old files and its manifest to the background task. So the daily tier takes the output of an hourly job one cycle later than without this.
- **The background task asks** at every look, each table once and 10 s for all together. A table that was not asked comes before all that were. So with many tables that take all their time, the first question for a job can come some rounds late.
- **The old files go in the end, whatever it answers**: at the first no that comes 30 s or more after the first question for their job, or 10 s for a file that a DELETE has replaced. The last question gets at least 1 s. Nobody asks while a query or the write-ahead log needs them.
- A manifest that names no usable files is put aside without a question.
- `missing(measurements)` comes right before files go without a yes: before the first old file of a job or a replacement, and before an output that recovery takes back. It comes once for all files of a job, also in `recover`, where nobody was asked, and not when a check still keeps them. One too many does no harm: the next pass takes it back. The unit writes down that its published version can name files that are gone. That takes some hundredths of a second, and at most one second for all tables of a call, and the files go whatever it says.
- Whoever calls `settle(prefix, limit)` of this unit with a limit waits for these files. It asks for 10 s at most, and they go after a no. With a limit of 0 it leaves them to the background task. So does a cycle.
- `arc_iceberg_removed_unpublished_total` in `/metrics` counts the files that this deleted without a yes, each once, and an output that recovery had to take back while queries could read it, or may have before an earlier try. It is absent while it is 0. There is also one warning for each table and look. Files that a job left on purpose do not count as recovered. A unit that deletes files in another way calls `OpenJobs.missing` before, and after it `OpenJobs.changed` and, when it knows how many went, `OpenJobs.removed_unpublished`.

**`FileLocks`** keeps compaction, recovery, DELETE and retention apart. The app provides `FileLocks.Live(child_lock(root))` once, with the directory of the local storage.

- `hold(prefix, limit)` holds the files under a partition, `db/measurement/`, `db/` or, with an empty prefix, everything. Two holds conflict when one prefix contains the other. Queries and ingest never take one.
- Take it before listing files. Keep it until the last file is deleted and the manifest is closed.
- Requests that conflict are served in the order they came. A request also waits behind an earlier one that is still waiting.
- After `limit` it fails with `Busy`, which names the prefix in the way, or gives the reason when it is a child of an earlier server (section 5.1). With a limit of 0 it tries once. A cancelled wait fails with `Cancelled`. Either way it is out of the queue.
- `keep(hold, why)` instead of `release`: the files stay held until the process ends. Everyone who asks for some of them, now or later, gets `Busy` at once, with an empty prefix, `why` and `forever: true`. Asking again before the restart is of no use, and comes back at once, so a loop must look at that. `why` goes to clients, so it must not have a path. For files that only the next start can put in order; a restore that could not be finished uses it. A stop of the server does not wait for it. A restore holds everything (empty prefix), so until the restart nothing is compacted, deleted or backed up in any database, while the other databases still take writes: see section 5 of [backup.md](backup.md).
- A task that has a hold must not ask for another one, not even for other files: with a third task in the queue, each can wait for the other.
- The names in the prefix must have passed `Storage.check_names`, since prefixes are compared as text.
- Only a cancelled task scope ends a wait early, and not inside a `defer`. A handler passes a short limit and looks at its request's cancel flag afterwards.
- Recovery needs the hold of everything it can touch: `db/` for each database in its scope, even when the scope names a measurement, because it parks broken manifests of the whole database. Without a list of databases it needs the empty prefix.
- It works within one process and is empty after a restart. So whoever rewrites or deletes files also asks `unfinished_files(prefix)`, once it has the hold, and leaves the files alone when that names one of them or fails. It names what crashed jobs left for recovery, and fails when a manifest of that database cannot be parsed or names no usable files.
- That failure ends when recovery parks the manifest. A broken manifest directly under `_compaction_state/` belongs to no database: it fails the call for all of them until a recovery without a list of databases parks it.

**`OpenJobs`** tells queries which files to leave out while a job is not over. The app provides `OpenJobs.Live` once, also when compaction is off, since an earlier server can have left jobs. `OpenJobs.None` is for tests.

- `view("db/measurement/")` gives an `OpenView`:
  - `excluded`: storage keys. Once a job's output is in storage, these are its inputs, until `finish`, and the output too when it has no rows (`empty`). A file that the job was given but did not merge is not among them. When the output has another size than the manifest records and all inputs are there, it is the output, since recovery would delete it.
  - `changes`: goes up when files of the measurement have come or gone: a job is over, a hidden file is removed or shown, a table is opened again.
  - `refuse`: set when rows may count twice and nobody can tell which. The query answers 503 with this text. Except for a closed table it ends by itself, and the log has the text once. The reasons: `run_background` has not let queries read yet, a manifest cannot be read (see below), the table is closed, or storage does not answer about a job's files. The first of these is logged by `run_background`, which gives the reason with `not_ready`.
- A query takes the view, lists the files, and takes the view again. If they differ, it repeats that. See `Readers`.
- `is_open` says that an answer must not be cached. `generation` is for a cache of planned statements.
- `run_in_child` and `run_on_copies` call `begin` and `finish`. They choose the name of the output and send it as `output_name`, so that queries know it before the file exists.
- `sync(hold)` reads all manifests, at the start and after each recovery. It needs a hold because a child of an earlier server can still publish, and the first hold waits for such children. A child stops by itself soon after its server is gone, unless it hangs in a disk call.
- **`hide(files)`** takes files out of the tables before they are removed, for retention: they are in `excluded` then. The caller keeps its hold, waits for the queries that read them, removes them and calls `removed(files)`. When it stops early it calls `show(files)` for what is left. None of this is remembered after a restart.
- `hidden(prefix)` names these files. Everyone who lists files to rewrite, delete or copy them has to leave them out. Compaction and retention ask here; a DELETE and a backup ask `view`, and a DELETE `blocked` too. It fails with `Busy` until `run_background` lets queries read, since nobody knows before that what an earlier server has left.
- `close(owner, prefix, why)` refuses queries under a prefix with that text, until the same owner calls `open` for the same prefix. It outlives the task that called it, but not the process. This text is not logged here.
- `unread()` counts the manifests that cannot be read, for the metric `arc_compaction_open_jobs_unresolved`.

**`run_background(root, looked, first)`** is the background task of the server. `root` is where the locks are: the local storage, or `compaction.temp_directory` with the data on S3. It keeps jobs by hand away until the server ends, takes a hold of everything, calls `first`, `sync` and then `let_queries_read`. `first` settles what a DELETE has left, under that hold; when it gives a reason why it cannot, all of this is tried again. Nothing else lets queries read, so queries only read while no job by hand can start. While an earlier server's child or a job by hand still runs, or another task has files, it tries again, 0.2 s after each try. Queries of stored tables get 503 with the reason meanwhile, and the log has it each time it changes. It closes `looked` after the first try. The server answers no request before that, `/health` and `/ready` included, so no query is refused after a start only because it came early. The server waits at most 10 s for it after the recovery of the log, in case the disk hangs; then it logs a warning and starts.

Then, and every 5 s, it looks for open jobs that no process runs, those of an earlier server too, and ends each one once the queries that began before the first look are over. It does not wait for them with a hold. A job that cannot be ended is tried again after a minute, and the log has the reason each time it changes. A manifest that is broken is parked the same way. All this also happens when compaction is turned off.

**`replace_file(replacement)`** puts a new file in the place of an old one, for a DELETE. It is a job with one input: manifest, output, and later the removal of the input. So a crash leaves the old file or the new one, never both and never neither, unless no row stays. The caller has the hold of the file from before it reads it until `replace_file` returns.

- `Merged`: queries read the new file only. The old file and the manifest are still there, and `run_background` removes them once no query reads the old file. When no row stays, the new file has the columns and no rows.
- `Failed` with `open`: it is not known yet which file will stay. Recovery decides. Without `open`, nothing was changed.
- When no row stays, `Replacement.empty` says so, and the manifest has `"empty": true`. The new file is published all the same: a job without an output looks like one that never published, and the old file would count again. Queries leave out both files. Once the old one is gone for good, the empty one goes too, with the directories that are empty then. A reader that does not know the field keeps the empty file. The field counts only in a manifest with `replaces` and one input. A damaged file without rows does not bring the old one back.
  - When this was the last file of a table, the table has no files. A query of it then gives no columns and no rows, as after retention, and not a row with a count of 0.
- Once queries read the new file, only one thing brings the old one back: the new file is found with another size than the manifest records, so the disk has damaged it. The rows that were to stay matter more. The log then has an error that names the table and says that deleted rows are visible again and the DELETE has to be repeated. That it cannot be synced again is no such reason: its bytes were synced before it got its name. The manifest says so with `"replaces": true`, which Go Arc ignores.
- `Held`: an unfinished job has the file, or it is not known whether one has: ask `unfinished_files` once, under the hold, before the first file. The output of an open job must not be replaced or compacted: if that job were then undone, the old rows would return.
- The new file is called `{old}_rewrite_{digits}.parquet`, without an earlier `_rewrite_{digits}` of the old name. Other names are refused, and so is a number that is not higher than that of the old name.
- The tier in the manifest is `hourly` for a file in the directory of an hour and `daily` for one in the directory of a day. Other files are refused.

**`settle(prefix, limit)`** ends the open jobs under the prefix now. It waits for queries and the write-ahead log without a hold, up to the limit, and then takes a short hold for each job. The work comes on top of the limit, and stops 5 s after it. The caller must not have a hold of these files, nor a `Reading` of them. Whoever rewrites files calls it first, then takes the hold, then asks `unfinished_files`.

**Changing to another Arc server:** see "Before another server uses this directory" in [storage.md](storage.md#before-another-server-uses-this-directory).

**`Readers`** knows the queries that run, so that no compaction job deletes a file that one of them reads. The app provides `Readers.Live(limit)` once, with the time limit of queries.

- A query calls `enter` with all its measurements, fixes its list of files as above, and gives DuckDB that list without the files in `excluded`. The names have to be listed one by one: DuckDB lists a pattern again when it executes. It calls `leave` when the last row is read, or when it ends in another way.
- `wait_for_readers(prefix, stop)` waits for the queries that entered before the call and read files under the prefix. Later ones do not count, so a table that is always in use holds nothing up for ever. A job calls it after its output is published: whoever enters later finds the output and leaves the inputs out.
- Recovery waits the same way before it deletes a file. One moment counts for all manifests, so the waits do not add up, also those for the log. An output that it deletes was not written by a flush, so there it waits for queries only. When it has to delete an output that queries read, it first marks the manifest and tells `OpenJobs.distrust`, so that later queries read the inputs, and then waits again. `OpenJobs` remembers this until the job is over, so a later recovery does not trust the output either when the mark could not be written.
- A job deletes the files that its manifest names, and only while the output has the recorded size. Otherwise, or when it is stopped during the wait, it ends as failed and `open`, and recovery settles it.
- **The write-ahead log.** A file is written first and its rows are recorded as stored after that. When Arc dies in between, the next start looks for the file: if it is there, its rows are dropped from the log, and if not, they are stored again. So no old file is deleted before the log has recorded the rows of its database that were accepted before the file was listed. `Readers.AfterLog` asks `wal.pending_before` for that, and every removal goes through it: jobs, what an earlier process has left, and the rewrites of a DELETE.
  - Queries are right meanwhile: the old files stay hidden.
  - It can take several minutes after a crash: what the log cannot finish at the start, it tries again every `wal.recovery_interval_seconds` (300 by default).
  - A job waits at most 30 s for the log, and is a success all the same. The background task deletes its old files later. The 30 s are its own and begin once its output is published.
  - **All jobs that a cycle runs in one partition share one position in the log.** It is taken after the partition's files were listed, under the hold that began before the list and lasts until the last of these jobs has ended. Old files that are left then are deleted later, with a new position. A row is in the log before it is in a file, so the position is after the rows of every file of these jobs. Each job asks the log again with it, because something can be open again, and waits for queries on its own. With a position for each job, every job would wait for the rows that were written during the one before it, up to `ingest.max_buffer_age_ms` each time. A position means nothing to another process, so it is never stored.
  - `arc_compaction_jobs_waiting_for_log` in `/metrics` is the number of jobs that wait. It is absent when there are none. After a minute there is a warning for each job.
  - A file that a flush has written after the list does not count, and nobody deletes it.
  - A job by hand cannot ask the log. It deletes the old files only when the request has `wal_directory`, as an absolute path to a directory that is there and has no `.wal` file. Otherwise they stay with the manifest, it says why on standard error, and the next start of the server deletes them. A second job by hand cannot finish the first one.
  - What stays in the log of a database keeps all its old files. A row that the log can never finish, for example because every flush fails, keeps them until somebody repairs that; the gauge and the warnings show it.
  - Only the log that is on counts. Whoever turns it off, or changes `wal.directory`, with `.wal` files left has to know that a later start with that log may store the rows of deleted files again. Stop the server cleanly first.
- A query counts for the query limit and 5 s more, from `enter`. Without a limit it counts for 5 minutes from the start of the wait. Then its files go all the same. If it misses one it starts again or answers 503; when a part of the answer was sent already, the answer ends there.
- The hold on the files lasts through the wait, so whoever needs a hold that conflicts waits too. For a job that is its partition. For recovery it is the whole database, or everything.
- Whoever has a `Reading` must not wait for a hold: the one who has the hold may be waiting for that query.
- `enter`, `leave` and the other methods never wait.

Known limits:

- **Failed publishing:** when the disk fails while the output is published, storage can remove it again. A query that listed it in that moment misses a file.
- **Open, before the server runs jobs:** everything that reads stored tables (the query unit, continuous queries) has to use `OpenJobs` and `Readers`, and the app has to run `run_background`.

#### A manifest that cannot be read

Nobody knows then whether an output and its inputs are both in storage. So queries that read these tables are refused, and compaction, DELETE and retention leave them alone. Everything else goes on.

- **Which tables:** the file name contains the job's id, and with it the database and the measurement. Only that measurement is refused. With a name of another form, or a cut one, it is the whole database; when the manifests cannot be listed, it is every table.
- `sync` tries each read three times, 20 ms apart. While something is unread, a query, the background task and `settle` look again, at most once a second. So it ends by itself.
- The log has one error with the text that clients get, and one line when it is over.

**First** make the file readable for the user that Arc runs as: its owner and mode, the mount, the disk. Nothing else is needed.

**If the content is lost**, these steps put things right, unless the job was killed between the first and the last delete of its inputs, or the name does not tell which file it made. Then they say stop, and only a backup of the manifest or of the partition tells which files are still doubled.

1. Stop Arc, and copy the partition's directory. Move files in the next steps, never delete them.
   Then look in that directory for two files whose names differ only in `_rewrite_{digits}`: a DELETE was replacing the one by the other. Move away the one without it, or with the lower number, and go to step 4. Do this for each such pair.
2. The manifest's name is `{database}_{partition with _ for /}_{time}_b{n}.json`. In the directory of that partition (`PARTITION` below) look for files whose names end in `_b{n}_daily.parquet`, or `_b{n}_compacted.parquet` for a manifest under `hourly/`.
   - Leave out files from before the job: the long number before `_b{n}` must not be lower than `{time}`.
   - If the manifest's name has another form, or more than one file is left, stop.
   - If none is left, the job had published nothing: go to step 4.
3. Run this in DuckDB with that file as `OUTPUT`, spelled as DuckDB lists it:
   ```sql
   SET TimeZone = 'UTC';
   CREATE TEMP TABLE a AS SELECT * REPLACE (COALESCE(TRY_CAST("time" AS TIMESTAMPTZ), make_timestamptz(TRY_CAST("time" AS BIGINT))) AS "time")
     FROM read_parquet('PARTITION/**/*.parquet', union_by_name = true, hive_partitioning = false, filename = 'arc_file');
   SELECT (SELECT count(*) FROM a WHERE arc_file = 'OUTPUT') AS in_output,
          (SELECT count(*) FROM (SELECT * EXCLUDE (arc_file) FROM a WHERE arc_file = 'OUTPUT'
             EXCEPT ALL SELECT * EXCLUDE (arc_file) FROM a WHERE arc_file <> 'OUTPUT')) AS only_there;
   ```
   - `in_output` is more than 0 and `only_there` is 0: move the output away. Every row stays. Only of rows that were sent twice, and are also in a later file, one copy can go.
   - Both are the same and more than 0: no row is there twice, so all files stay.
   - Anything else, or an error: stop.
4. Move the manifest out of `_compaction_state/` and start Arc.

- Query: a "compaction finished" callback to clear caches.
- Iceberg: "measurement compacted" callback. Edge sync: eligibility check, consumed-inputs and output callbacks, namespace expander.

## 12. Blood 0.0.28 checks [O, macOS arm64 only]

| Need | Result |
|---|---|
| Start own binary, 3 MB on stdin, separate stdout/stderr | works: `Process.self_path`, `spawn_io` |
| Exit code; kill on budget | works: `Exit.Code`, `wait_within`, `abort`. Children killed by signals 9, 11 and 6 report `Exit.Signal { number }`; `exit 137` reports a code. Go's text (`signal: killed`) must be built by hand |
| Two children at once, cancelled together | works: `fork` + `CancelSource`; both gone after 407 ms |
| Temp tables, exact-dedup COPY, `KV_METADATA`, NULLs, error text through the C shim | works on DuckDB 1.5.6; OOM and binder messages arrive unmodified |
| Cron next run in local time | works, in `pkg/cron` |
| Durable write, rename | works: `Fs.write_durable`, `Fs.rename`. The new file came out 0644, Go's are 0600, so set the mode (`std.os.fchmod`, not run) |
| fsync of a DuckDB-written file, directory sync, SIGTERM watcher | present in `std` (`std.os.sync`, `DirFd.sync`, `Signals`), not run |
| JSON | `std.json` works, with two differences from Go: whole floats print `1.0` and `0.0`, and `<`, `>`, `&` are not escaped. `null` lists, 0.933891714029315, 2-space pretty output and RFC 3339 fractions match. `omit_empty` works |

**No blocker found.** Decided since:

- **JSON:** the shared encoder is `pkg/gocompat`.
- **Cron:** `schedule` differs from robfig (`?`, `@daily`, Sunday as 7, day matching, `TZ=`), so the port has its own `pkg/cron`, with time zones read from the system. See `cron.md`.
- **DuckDB:** each job opens its own database through `pkg/duckdb`, outside the query sandbox.
- **OpenJobs**, agreed with the query unit: section 11.

## 13. Slices

Each lands with tests; the Go tests to mirror are in `C/`.

1. **Candidates**: path and name parsing, both tiers, settled days, batching. Pure code. (`tier_test`, `daily_test`, `file_time_test`, `settled_days_1774_test`, `straggler_fold_1775_test`)
2. **One local job, in process**: validation, sort, plain COPY, publish, delete inputs. (`job_test`, `sort_keys_integration_test`, `job_notimecolumn_test`, `glob_fail_test`)
3. **Dedup.** (`dedup_*_test`)
4. **Manifest and recovery**: every row of §7. (`manifest_*_test`, `issue1155_*_test`)
5. **Child process, classification, splitter.** (`subprocess_*_test`, `cycle_subprocess_recovery_test`)
6. **Manager and routes**: claim, history, stats, trigger and wait. (`cycle_*_test`, `A/compaction_*_test`) Done, with 8 and 9.
7. **OpenJobs** and startup seeding, with the query unit. (`open_jobs_*_test`)
8. **Scheduler and shutdown.** (`scheduler_test`, `scheduled_tick_deferred_220_test`, `compaction_shutdown_1887_test`)
9. **Memos**: too-wide, misfiled. (`too_wide_test`, `misfiled_1825_test`)
10. **Object storage** in the child. (`subprocess_credentials_1104_test`, `subprocess_gcs_1105_test`)
11. Edge-sync hooks.

Slices 1–4 give a usable `arc compact` on local files. Slice 4 must land before anything deletes inputs in a running server.
