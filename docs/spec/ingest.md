# Ingest: line protocol, buffer, flush, Parquet

Reference: Go Arc `047188b2`. Marks: **[run]** seen by running Go Arc (server, parser or buffer); **[diff]** compared against the Blood code; unmarked was read only.
Paths: H `internal/api/lineprotocol.go`, L `internal/ingest/lineprotocol.go`, T `internal/ingest/lp_typed.go`, W `internal/ingest/arrow_writer.go`, C `internal/config/config.go`, P `internal/api/partial_write.go`, D `internal/api/tle.go`, V `internal/api/wait_visible.go`, R `internal/api/routing.go`.

Route ids 300-399. This unit also owns the typed batch, buffer and Parquet writer that MessagePack and later formats use.

## 1. Endpoints (H:116-136)

| Method, path | Permission | Database |
|---|---|---|
| POST `/write` | write on anything | `x-arc-database`, else `?db`, else `default` |
| POST `/api/v2/write` | write on anything | `x-arc-database`, else `?bucket`, else `default` |
| POST `/api/v1/write/line-protocol` | write on anything | `x-arc-database`, else `default`; query ignored |
| POST `/api/v1/write/line-protocol/flush` | admin | - |
| GET `/api/v1/write/line-protocol/stats`, `/health` | any token | - |

- An empty `db`, `bucket` or `precision` counts as absent. `rp` and `org` are ignored. Paths ignore case and a trailing slash. **[run]**
- `precision` is `ns` (default), `us`, `ms` or `s`.
- Success is `204` with an empty body. It means buffered, not yet in Parquet. **[run]**
- `flush`: `200 {"message":"All buffers flushed","status":"success"}`; failure `500 {"error":"Flush failed: ..."}`. It also waits for flushes that were already running. **[diff]** When the client goes away or the server stops, it gives up and the flushes go on.
- `health`: `200 {"service":"line_protocol_writer","status":"healthy"}`.
- `stats`: `200 {"stats":{"total_bytes":0,"total_bytes_gzipped":0,"total_errors":0,"total_records":0,"total_requests":0},"status":"success"}`. `total_bytes` counts raw bodies; `total_bytes_gzipped` the raw size of gzip and zstd bodies. A partial write counts as an error. **[run]**
- JSON objects have keys in alphabetical order, and `<`, `>`, `&`, U+2028 and U+2029 escaped (`\u003c`), as Go's `encoding/json` does. **[run]**

### Order of checks and error bodies

All bodies are `{"error": "<text>"}` unless noted. The first failing check answers. All marked **[run]** except where "read".

| # | Check | Answer |
|---|---|---|
| 1 | no token / bad token | 401 `{"error":"Authentication required","success":false}` / `{"error":"Invalid or expired token","success":false}` |
| 2 | permission (auth unit; read) | 403 `{"error":"Permission denied: write required","success":false}` |
| 3 | `x-arc-wait` on `/write` or `/api/v2/write` | 400 `x-arc-wait is supported only on /api/v1/write/msgpack and /api/v1/write/line-protocol; nothing was written` |
| 3 | native route, value is not `visible` | 400 `invalid x-arc-wait value: the only value is "visible"; nothing was written` |
| 3 | native route, feature off (default) | 403 `x-arc-wait is disabled. Set ingest.wait_visible_enabled=true in arc.toml to enable it; nothing was written` |
| 3 | native route, `visible`, feature on | goes on; section 4b |
| 4 | database name | 400 `invalid database name: must start with a letter and contain only alphanumeric characters, underscores, or hyphens (max 64 characters)` |
| 4 | Iceberg warehouse directory (read) | 400 `database name "x" is reserved for the Iceberg warehouse` |
| 5 | precision | 400 `invalid precision "m": must be ns, us, ms, or s` |
| 6 | cluster forwarding (cluster only; read) | R:590-766 |
| 7 | body admission (section 7; read) | 503 |
| 8 | body decoding | 413 or 400, below |
| 9 | empty body | 400 `Empty request body` |
| 10 | too many empty cells | 413 `write refused: its points carry so many different tag and field keys that the batch would hold too many empty cells; send points with different keys in separate writes, or as separate measurements` |
| 11 | no point left, none dropped | 400 `No valid records in request` |
| 12 | no point left, some dropped | 400 partial write, without the last clause |
| 13 | RBAC per measurement, in name order (read) | 403 `access denied: no write permission for db.m` |
| 14 | measurement name, max 128; refuses the whole request | 400 `invalid measurement name "cpu load": must start with a letter and contain only alphanumeric characters, underscores, or hyphens` |
| 15 | string column stored as binary, or the reverse (read) | 400, `internal/ingest/column_kinds.go:40-49` |
| 16 | gate, WAL disk, buffer full (read) | 503 |
| 17 | a buffer write failed (read) | below |
| 18 | some points dropped, rest written | 400 partial write |

Text in quotes is Go's `%q`: `\a\b\f\n\r\t\v`, `\x01`, `\xff` for a bad byte, `\u200b` for an unprintable character.

**Partial write** (P:56-83) **[run]**, drops in byte order of measurement, column, reason text:

    partial write: 2 points dropped: 1 in "p" column "v": <reason>; 1 in "q": <reason>; the other points were written

At most 5 reasons, then ` (and N more)`. The column part is missing when the key is exactly `time`. A column name is cut to 256 bytes, on a character boundary, and `…` added. One `error` log line per reason, 10 at most, then one that counts the rest (P:24-52).

**Body decoding** (D:343-400, 510-578): gzip by `1f 8b`, zstd by `28 b5 2f fd`; `Content-Encoding` is not used. Cap = min(`server.max_payload_size`, 100 MiB), on the decoded size.
- 413 `Failed to decompress gzip data: decompressed payload exceeds 1MB limit (server.max_payload_size). Consider batching into smaller requests.` **[run]**; `zstd` likewise.
- 413 zstd window over the cap but at most 32 MiB: `...: the zstd frame's 2MB window exceeds the 1MB limit (server...`. Over 32 MiB: 400 `Failed to decompress zstd data: failed to decompress zstd: the frame's window is larger than 32 MB; compress with level 20 or lower, without --long`.
- 413 plain body over the cap: `Failed to read request body: payload exceeds 1MB limit (server...`. A body over `server.max_payload_size` is refused earlier by the HTTP server: when a client is still sending, it can see a connection reset instead of the 413. **[run]**
- 400 corrupt: `Failed to decompress gzip data: unexpected EOF`, `...: gzip: invalid header`, `...: gzip: invalid checksum`, `...: flate: corrupt input`. Zstd: `Failed to decompress zstd data: failed to decompress zstd: ` and the fault.
- Sizes print as `1GB`, `1.5MB`, `10KB`, `12B`.

**Failed buffer writes** (H:700-814; W:2761-2839 for MessagePack). `write_entries` does this for every format. Batches keep the order given, which for line protocol is name order. All of them go to the buffer in one call, `write_group`.
- A request is stored whole, or not at all: when one of its measurements cannot be written now, nothing of the request is. **[diff]** Go writes one measurement after another and can stop between them; then it answers 500 `write stopped part-way ...` with `rows_written`, `stopped_at_measurement` and `written_measurements`. The port never gives this answer to a write; imports still have one of their own.
- Refusals: 503, for the content 400; `Write rejected (server shutting down): arrow buffer is closing: write refused` 503; `Write rejected (schema churn): ...` 503, with `Retry-After: 5` **[diff]**.
- A content refusal of one measurement drops it and the rest are written: a partial write. Drops of the parser come first; those of the write follow, sorted by measurement and reason.
- When every batch was refused for its content and nothing is written, the answer is the first refusal alone.

## 2. Line protocol (L:136-447) **[run][diff]**

- Split at `\n` before quotes are looked at: a newline in a quoted string ends the point. Trim Unicode white space. Skip blank lines and `#`.
- Split a line at unescaped spaces outside quotes into measurement+tags, fields, timestamp. Repeated separators collapse. Later parts are ignored. `"` toggles quoting anywhere, so an unbalanced quote in a tag loses the line.
- `\` escapes `,` space `=` `"` `\`; before anything else it stays.
- Key and value split at the first `=`, escaped or not. A tag without `=` is ignored; an empty tag value is kept. The last value of a repeated key wins.
- A line with no valid field is skipped, without an error or count.

Values, in this order: `t T f F true false` (any case) boolean; `"..."` string; ends in `i` int64; ends in `u` uint64; a Go float; else the text as a string.
- A word ending in `i` or `u` that is not a number drops that field: `hi`, `menu`.
- Go floats include `inf`, `+infinity`, `nan` (no sign), `1_000`, `0x1p4`, `0x_1p1`. Not `0x1`, `1__0`, `1_`. Out of range (`1e400`) becomes a string; underflow becomes 0.
- `+5i` is valid, `+5u` is not.

Timestamps become int64 microseconds. `ns` divides by 1000 toward zero. A missing, unparsable or overflowing one is the server's time, read per point.

## 3. Typed columns (T) **[run][diff]**

- One batch per measurement. A column's type is that of its first value: integer (int64; also for `u`), float, string, boolean. Tags are strings. Missing cells are NULL.
- Later values: float into integer truncates; integer into float widens; anything else drops the point, as does an integer or float outside int64 for an integer column.
- A field with the name of a tag on the same line is stored as `<name>_value`.
- A column is a tag if any line had it as a tag.

A dropped point adds no cells. Checks per point, in this order; the first that fails is the reason:
1. two keys write one column: ``two keys of one point write one column (a field named like a tag is stored as "<name>_value")``
2. each tag, then each field. For a new column: not UTF-8 `a tag or field name that is not valid UTF-8`; `time` in any case `a tag or field named "time" in any letter case (time is the timestamp)`; NUL `a tag or field name containing a NUL byte (query results cut a name at it)`. Then the type: `a value that does not fit its column's type (the column's first value decides it)`
3. each new column against this write, stored columns and this point, ignoring ASCII case: `a tag or field name that differs only in letter case from another of the measurement`. Stored columns are only consulted for measurements the token may write.

**Empty cells** (T:413-422, 566-600): refuse the body when `padding > max(4194304, 8 * filled)`. Padding counts cells made NULL, plus capacity reserved for the first measurement's first-row columns (hint `min(newlines + 1, 65536)` rows each) and not yet used. Checked after each new column and row.

**Other formats** use the same builder through `Points` (`new`, `add`, `finish`), as Go's MessagePack rows do (`internal/ingest/msgpack_rows.go`). They can send two things that line protocol cannot: **[diff]**
- `Value.Null`. It fits every column and sets no type. A column that only had NULLs is a text column of NULLs. It counts as a cell in every row for the empty-cell limit, and takes part in the letter-case check.
- A field renamed to `<name>_value` for a tag of another point of the measurement in the request, also of one that is dropped. Two fields of one point can then meet in one column without any tag of its own.

## 4. Buffer (W)

- Key `db/measurement`. A name that is not one component of a path is refused with 400. A buffer holds batches with one signature: the sorted list of stored columns with their types, and whether a merge may only drop equal rows (`Batch.dedup_exact`; the file gets the footer entry `arc:dedup_exact`). Go spreads the keys over `ingest.shard_count` locks (W:1679); the port has one lock and accepts the key without effect. No storage call runs under it, and neither a write nor a deadline looks at the buffers of other measurements.
- **Tasks**: rows leave a buffer as a task with an id, which is pending from that moment until its rows are stored or lost. Everything that waits for a flush waits for ids.
- **Workers**: `flush_workers`, at least 2 and at most a sixth of the task pool (42 on up to 16 CPUs), because each takes a task for good and a second one for the timeout of a file. A quarter of them, at least one, is kept for aged rows while the queue is long, so a backfill does not delay other measurements, and as many for the queue while aged rows are slow.
- **Size**: when rows >= `max_buffer_size` after an append, the whole buffer goes to the flush queue, so files can hold more. When the queue is full the rows stay buffered, and full buffers take its free places in the order they were made; nothing is dropped (W:3095). **[diff]** Full buffers stay where they are as soon as a quarter as many as there are workers, at least one, are in the queue. They take more rows meanwhile, so the files get fewer and larger, and a store that cannot take more files in a second keeps up with more rows. With 8 times `max_buffer_size`, or 32 MB, such a buffer goes to the queue as well, as long as that has room, so that no file becomes too large for `flush_timeout_seconds`. `arc_ingest_flush_deferred_total` counts the buffers that became full while more waited than `flush_queue_size`, or so much that writes are slowed down (next point); a database whose writes are slowed down has no early flushes either.
- **Slowing writes down** **[diff]**: when what storage still has to take (full buffers, the queue, and what is being stored) is more than a limit, and at least half of an equal share of that is of the write's database, the server takes the rows of a line protocol or MessagePack write as always and sends the answer later: when less waits, and at the latest after `write_admission_wait_ms`, but not more than a second. So clients that wait for their answers do not send quicker than files are stored. Only databases with something to store count for the share. So a store that hangs for one database does not slow down writes to the others; a busy one beside it can reach its own half share, and then it is slowed down too. All that are not slowed down have less than half of the limit together. Those that are can go above it, because their clients only send less: what ends that is `max_buffered_bytes` with its 503. No write is refused for it, and `write_admission_wait_ms = 0` turns it off. The limit is a 16th of the memory of the process, at least 16 MB, and at most 512 MB. With local storage it is also at most 18 MB for each processor that the process may use (a CPU quota counts). It is never more than a quarter of `max_buffered_bytes`, so that setting is the way to less memory; there is none for the limit alone, as Go Arc has no such thing. With local storage this was measured on two machines: on 4 processors 60 MB were as quick as 250, on 14 it took 250 MB to stay quicker than Go Arc with both formats. What is between and above these is an assumption. An object store takes long for each file but many at once, so there the speed follows from how much may be on its way. Rows in a buffer that is not full do not count. A late answer holds no worker, no body and no room under `max_write_bytes_in_flight`; a stop sends all at once. The log has a warning then, at most every 30 s, and a line at the start with the limit and its reason. `arc_ingest_late_answers_total` in `/metrics` counts the late answers; Go Arc has no such metric, so it is absent while there are none. The time is not in the latency metrics. Imports, TLE and MQTT are not slowed down, but their rows count: while an import is quicker than the store, other clients' answers are late too. The rows are taken, and with the log in `durable` mode on its disk, before the client starts to wait: nothing that happens then takes them back. A client whose own time limit is below a second can take the wait for a failure and send the rows again, and then they are there twice: give it a longer limit, or set `write_admission_wait_ms = 0`. A write with `x-arc-wait: visible` is never slowed down besides: after the log it waits for its visibility only, at most 20 s. Checked with a store that takes no files of that database (`scripts/slow_store.py`): other requests and deletes meanwhile, a stop, and a kill.
- **Age**: `max_buffer_age_ms` after the buffer's first row (W:5415), at most a day. One measurement has at most one aged flush at a time.
- **Schema change**: a batch with other columns sends the old buffer to the queue, once per measurement beyond its limit. Only when that one still waits does the next change wait for it. Writes with alternating columns make many small files.
- **Admin flush**: all buffers, or those of one database or measurement, and every flush of them that already runs or waits. It answers when all have ended, and fails when one of them failed or was given up at shutdown.
- **Waiting for rows**: `expect(tables, interval)` notes the buffers and the running flushes of these tables, in one step; `await_stored` waits until each of those rows is in a file, and has the buffers stored before their time; `forget` ends it on every path. `store_tables` is all of it in one call. For fresh queries (query.md, section 9), and for whoever has to read what was just written.
  - A measurement is flushed early at most once per interval, which is at most an hour, counted from when its rows last left a buffer, for whatever reason; when that is too short ago, it happens as soon as the interval is over. It is not done at all, and not tried again, while half as many full buffers as `flush_queue_size` wait, while a quarter of the workers do such flushes, for `max_buffer_age_ms` (at least 1 s) after a full buffer found no room in the queue, or while half of `max_buffered_bytes` is held. The rows are then stored when their buffer is full or old enough, so a caller with less time than `max_buffer_age_ms` can have to give up. With a long `max_buffer_age_ms` one burst switches early flushes off for that long.
  - It fails at once when the answer would not be true: a flush that it waits for failed; rows wait for their replay, or files of an earlier process for their recovery (`Wal.owed`, wal.md section 8); the server is stopping. The question to the log is about all measurements: one failed flush anywhere stops every wait until the next replay (`wal.recovery_interval_seconds`).
  - Rows that are gone for good are not reported: a flush of them failed earlier, and the log does not have them, because it is off or did not take them. The flush counted and logged them.
  - Names count in every spelling; the interval is for each spelling by itself.
  - `BufferOptions.early_flushes` switches it on. Off, `expect` fails and nothing is kept.
- **Shutdown**, `close(budget)`: refuses writes, queues everything, the tasks with the fewest rows first (all of it can take a little longer that way, but a small write does not wait behind a large load), waits for the workers, and stores the rows itself when none runs or the last one is cancelled. The budget is half of `server.shutdown_timeout` (`cmd/arc/main.go`, `SetCloseBudget`). When it ends, a running flush stops after its current file, and what has not started is lost. It says whether everything since the start was stored: only then may the WAL be purged. When the server ends without calling it, because a handler ignored its cancel for the whole shutdown time, buffered rows are lost unless the WAL has them.
- **Checks between writes**: a field name that differs from a stored one only in letter case, and a column that changes between text and binary, are refused as in Go. So far that is for line protocol; other formats have to ask `Schemas.spelling` and `kind_change` before their first batch. The stored columns are read at the first write to a measurement.
- **Failure**: each file has `flush_timeout_seconds`. An hour that fails does not stop the later ones; three failures in a row do. A failed flush is reported and counted, and its rows leave memory: only the WAL still has them. Do not describe this as a retry.

## 4a. Write-ahead log

With `BufferOptions.log` (`wal.enabled`), a batch is appended after every check of its content and before it is buffered.

- **Payload**, the same for every write format: `{"m", "_arc_time_unit": "us", "tag_keys", "columns": {"time": [...], ...}}` in MessagePack, with exactly the rows of the batch in their order. Go Arc can read it. The replay of this port reads `_arc_time_unit`. Go logs the client's own bytes, or rows. **[diff]** A batch over about 32 MiB is cut between rows into several entries.
- **Rows keep their place**: a buffer knows for each row which entry it came from. A flush names the rows of each hour file as ranges of their entries.
- **Order for one file**: `record_intent(path, size, rows)`, store the file, `mark_flushed(rows)`; or `flush_failed(rows)` when the store call failed or did not answer, and for rows of files that were not tried. The marks of a flush are written together at its end, because each call waits for a sync; until then the intents protect its files. Every row is settled once.
- **Refused after the append** (server stopping, database being deleted, changing columns): the entries are retracted.
- **A closed database** takes no rows, in any spelling (`Buffer.seal`). Each case answers 503 before anything is kept:

  | Why | Text | `Retry-After` |
  |---|---|---|
  | being deleted | `Write rejected (database is being deleted): nothing was written; send it again in a moment` | 1 |
  | being restored | `Write rejected (database is being restored): nothing was written; send it again in a moment` | 5 |
  | a restore was begun and could not be finished (`Buffer.keep_sealed`) | `Write rejected (a restore of the database is not finished; restart the server): nothing was written; send it again after that` | 60 |

  The last one stays until the server is started again. Its schema files stay held too, so no rebuild writes one. The log has an error with the name of the database, and `/health` has `closed_databases` with the number of such databases and the reason. It has no names, because it needs no login. The field is absent while there are none.
- **One wait for all tables**: with `wal.ack_mode` `durable` the entries of all measurements of a request go to the log together, in groups of at most 32 MiB and 10,000 entries, and the request waits for the disk once for each group **[diff]**. Go waits once for each measurement. Only when all groups are on the disk the rows go into the buffers, in one step, so no query and no file has a row whose entry could be lost. `wal.ack_timeout_seconds` is for each group. All rows of the request are in memory until then. With `queued` nobody waits, and each entry is taken or dropped by itself.
- **The log does not take a batch**: with `wal.ack_mode` `durable` the whole request is refused, 503 with `Retry-After: 5`, and its entries are retracted. No row of it is in a buffer then, whichever measurement it was **[diff]**. When the disk is full, nothing of the request's last group of entries is in the log. The answer says `nothing was written` only when the entries before it are taken back on the disk too; otherwise it says that they may be replayed. After a failed sync, a wait that took too long, or a failure in a later group, entries can be: if the server then ends without order before the retraction is on the disk, the next start replays them, and sending the request again has stored them twice. A measurement with a row that is too large for an entry, about 100 MiB, is refused with 400. With `queued` it is accepted and only in memory until its flush; counted and logged. Low disk space refuses in both modes.
- An intent that cannot be written does not stop the flush: the file is then marked at once, and a crash in between stores its rows twice.
- **A store on S3**: a file goes up as an upload with several requests, also a small one, because only that can be ended. An upload whose answer was lost could still appear after recovery has looked for the file and stored its rows again. So recovery looks for the file, and when it is not there it ends all uploads to the name (`settle`) and looks again. The same happens before a schema anchor is read and written, so that an older one cannot take the place of a newer one. A local store is written as before.
- When such an upload fails and no intent has all its rows, the flush itself ends it and looks, for at most 5 s. A file that is there with its whole size counts as stored. The same goes for a file with rows that are not in the log at all, because its writer would send them again. It does so all the same when another file of the flush failed. **No answer to that either**: the log keeps in memory which rows the file has (`flush_unclear`), and asks the store before it replays them, like after an intent. Until the store answers, the rows wait in the log: queries do not see them, and deletes and the closing of the database are refused. The maintenance of the log tries every second to write the intent, and so does an orderly end, so that the next process knows the file too. `scripts/late_upload.py` delivers the last request of an upload late, without an intent, also with a kill **[run]**. What can still double: rows that are not in the log, when their writer sends them again; WAL entries that are replayed under the token of the whole entry (see "Entries replayed as a whole" below); and a kill before the intent is there. A local store is not asked: what is there after an error need not survive a power loss. After three files in a row without a clear answer the flush gives up, as after three failures.
- The keys need the rights to list and end uploads (`s3:ListBucketMultipartUploads`, `s3:AbortMultipartUpload`). Without them recovery waits and no anchor is written. The server checks at its start that it can list them, and a database that is deleted has its open uploads ended.
- A flush waits at most 5 s for the log. After any call without an answer, marks and retractions are handed over without waiting for the disk for 30 s. Only an intent without an answer stops the intents, for 30 s too: marks wait in the queue of the log and intents go ahead of it, so a long queue holds up marks for seconds while intents work. So a log that is stuck costs protection, not flushes. A log that is slow but answers costs each file of a flush the wait for its intent, one after another, because without it a crash stores the rows of the file twice.
- Columns without any value in an entry are missing after a replay, except text.
- **Entries replayed as a whole** can be stored more than once, on every kind of store. They have no intent and count as stored only when all their files are. So when one file fails, or the server is killed between two files or before the checkpoint, the files that are stored already are stored again. With a fault that lasts, that happens in every pass of the maintenance (`wal.recovery_interval_seconds`) **[run]**. Which entries these are:
  - those without a number, as in logs of Go Arc up to 26.09.2;
  - row entries that make more than 1,000 parts, which needs a small `wal.recovery_batch_size`;
  - columnar entries without times.
- **A file without an intent** is the exception to the order above. When the log does not answer within 5 s, or did not in the last 30 s, a flush stores its files all the same, because the rows would fill the memory otherwise. Rows are then there twice when the server is killed before their checkpoint is on the disk. This needs a log disk that is full or stuck, and a kill. With `wal.ack_mode` `durable` new writes are refused while the log's disk takes nothing, so it is about the rows that were in memory then; on a disk that is only slow it can be more.
- `write_replayed` with a range settles like a write. The token of a whole entry is settled once, at the end of the flush and without intents, because the batch can be a part of the entry.

What a client can rely on after the process is killed, when the store and the log answered. A file whose intent failed can double its rows, see above; that is logged.

| `wal.ack_mode` | Acknowledged rows |
|---|---|
| `durable` | each exactly once |
| `queued` | none twice. Missing can be what still waited in the queue of the log, at most `wal.buffer_size` entries, and entries that a full queue or a failing disk did not take, which are logged |

With `queued`, a request can be there in part after a kill, in whole files: a flush writes one file for each measurement and hour, and it does not wait until the log has written the entry, only for the note of the file, which goes ahead of the queue. So a kill between two files can leave the rows of one hour stored while those of another were only in memory. Nothing in the server's log tells of it. It can only be a request that was answered in the last moments before the kill; `scripts/kill_server.py` refuses one older than 250 ms and prints the age of the oldest. Within a measurement and hour the rows of a request are there together. Flushes run side by side, so in those moments a later request of a connection can also be there while an earlier one is not.

`scripts/kill_server.py` checks this table with line protocol, MessagePack and CSV imports, with kills under load, during the recovery and during an end in order. **[run]** With `COMPACT=1` compaction runs all the time meanwhile and is killed with the server; every query during the run has to succeed, and none may see a row twice, nor fewer rows than before. **[run]**

After a power loss `durable` is meant to hold too, because the answer waits for the disk. **That is not tested.**

While the disk is full, `durable` refuses writes and keeps every acknowledged row; when there is space again it takes writes, and the maintenance or the next start replays what could not be stored. The script checks that as well, with `FULL=1`. **[run]** With the WAL off, writes are accepted while the disk is full, and their rows are lost when the flush fails: an error in the log for each flush, and `arc_buffer_records_dropped_total` and `arc_buffer_flush_failures_total` count them. **[run]** The gate in `wal.md`, section 6, refuses writes before that point. What it cannot do is written there.

A store call that was given up and still puts its file in place after the replay began can double rows; on S3 only in the cases above.

## 4b. Writes that wait until their rows are visible (`waiting.blood`) **[run]**

`x-arc-wait: visible` on `/api/v1/write/line-protocol` and `/api/v1/write/msgpack`, with `ingest.wait_visible_enabled = true`. Without the header nothing changes.

| What came of it | Answer |
|---|---|
| every row is in a stored file that the next query lists; or there were no rows | 204, `X-Arc-Visible: true` |
| 20 s are over; the server stops | 202, `timeout`; `shutdown`, at once |
| a flush failed, and the log has its rows | 202, `flush_failed_wal_replay` |
| a flush failed, and the log does not have `rows_at_risk` of them | 500, `flush_failed_rows_at_risk` |
| the data is on S3 | 202, `storage_not_confirmable`, after the wait |
| the buffer took another number of rows than the request counted, which must not happen | 202, `not_confirmed` |
| only some rows were taken | the usual 400 with `partial_write`; nobody waits. Go's `write_stopped` does not occur **[diff]** |
| 1,024 wait already | 503, `wait_visible_busy`, `Retry-After: 5`; nothing was written, and other writes go on |

- All but the first and the last have `X-Arc-Visible: false` and the reason in `X-Arc-Visible-Reason`; 202 and 500 say it in the body too. Any other refusal of the write has neither header.
- **Order**: the header's value and the setting come first. The place among the 1,024 comes after all faults of the body, the names and the permissions, and before the first row is taken.
- **Counting**: a request has a `Watch`. Each batch is counted for it under the lock that puts it into its buffer, and again when the flush with it has ended. The answer comes when none of its rows is open any more, and then the worst decides: a later flush can be worse than the first that failed. When the time is over or the server stops before that, a failure that is known by then comes before `timeout` and `shutdown`. A failed flush does not say which rows it did store, so all its rows without a copy in the log are at risk.
- **Early flush**: on a local disk each measurement of the write is stored at once, but at most once in `ingest.wait_visible_min_interval_ms`, and within the same limit for early flushes as for fresh queries. Else the write waits for the interval, or for the age or size of the buffer. Many writes share one file. A write that finds no room for one more early flush asks again when a flush with its rows has ended, or when the interval of another of its measurements is over. So one to a single measurement then waits for the age or size of the buffer, as in Go Arc.
- **Threads**: a waiting write holds no worker, see "Answering later" in [server.md](server.md). One task answers all of them. Its body, its room under `ingest.max_write_bytes_in_flight` and its decoder's memory are free meanwhile.
- **Not here**: the reason `future_stamped`. This port leaves out files by the times of their rows and not by their names, so a query finds rows with a time ahead of the clock.
- A write that waits does not hold up the deletion of its database. Its rows can be stored and deleted before it is answered, and then it still gets 204, as in Go Arc.
- The time of the wait is in `arc_ingest_wait_visible_seconds` and not in the HTTP latency.

## 5. Flush and Parquet

1. Merge batches in arrival order: union of columns, NULL where a batch lacks one, tags joined. Leave out names that are empty or start with `_`: accepted, never stored, no error. **[run][diff]**
2. Split by UTC hour of `time`, floor division, so -1 us is in 23:00 of 1969-12-31. One file per hour. **[run][diff]**
3. Sort by the configured keys, then `time` (W:2200). A key is matched exactly, then ignoring case; one without a column is ignored; NULL sorts as the zero value. **[diff]** Equal rows keep arrival order; in Go that does not hold for a time-only sort of fewer than 4096 rows (W:7155-7174).
4. Write the object, then tell in this order: query cache, field schema (new columns of a complete one before the object, see section 5c), tiering or manifest (W:6180-6450). Several hours: each file is registered as it is stored, both without a WAL (the default) and with one. Only a WAL flush without row maps, or a file whose rows the checkpoint cannot name, waits for the last hour.

**Path** (W:7779) **[run][diff]**: `{db}/{measurement}/{YYYY}/{MM}/{DD}/{HH}/{measurement}_{YYYYMMDD}_{HHMMSS}_{nanoseconds, 9 digits}.parquet`. Directory from the data's hour, file name from the flush time in UTC. A repeated or earlier time becomes the last one + 1 ns.

**File** (W:227-283, 602-662) **[run][diff]**: snappy; no dictionary; min, max and null count for every column in every row group; row groups of 524288 rows. `time` INT64 TIMESTAMP(us, UTC); INT64; DOUBLE; UTF8; BOOLEAN; BYTE_ARRAY for binary. Every column is nullable, `time` too. Footer key `arc:tags`: tag names in byte order, comma-joined, absent without tags; it leaves out names with a comma, not stored, or equal to `time`.

**Field schema** (`internal/fieldschema`) **[run]**: `_schema/{db}/{measurement}.parquet` has no rows and every column ever written, each with the narrowest type seen, and footer key `arc:schema_complete`, `true` only when it is known to hold every column (on creation: the new data file is the measurement's only one). Order: `time`, tags, other columns, each group in byte order; later columns go at the end. Types that DuckDB cannot order become BOOLEAN, which it widens to any other. When several flushes make a measurement's first files at once, which columns come first is chance, as in Go. Queries list it first. Failure to write it never fails a flush. Go Arc reads `arc:schema_complete` from the metadata inside `ARROW:schema`, not from the footer, so it is in both. **[run]** Go and this port took turns on one directory: each kept the other's columns, order and completeness, and refused another spelling of them. It is also the source of step 3's stored column names. Differences:
- A new file gets the mark once the columns of every file written meanwhile are recorded, so for a moment it may have none. A file whose store call failed counts too, because it may be there. Go leaves the mark out for good when several first files are written at once. **[diff]**
- A file that this port cannot decode (a list, struct, map, half float or 256-bit decimal column, a name that Arrow readers refuse, or damage) is never replaced: an error is logged, and the measurement works without it. An administrator can have it replaced, see section 5c. **[diff]**
- A stored column without a name is left out, and the mark with it. **[diff]**
- A data file has no `ARROW:schema` when its footer would pass the Parquet reader's 128 MB with it; only tens of thousands of columns with long names come near. **[diff]**

## 5a. Columns stored as DATE, TIMESTAMP or DECIMAL

Go makes such columns with `types=native` imports and with `ingest.decimal_columns`. A write has no such types of its own, and one file with another type beside them changes the column for every row, or makes every query of it fail. **[run]** with a directory that Go wrote.

| Stored type | A write gives | Answer |
|---|---|---|
| TIMESTAMP, with or without a zone | an integer: microseconds since 1970 | stored with the column's type |
| DATE | an integer that is midnight UTC in microseconds | stored as DATE |
| DATE | another integer | 400 `column type change refused: ...` |
| either | a value of another kind | 400, the same start |
| DECIMAL | a number, or a text with one | stored as a decimal, see section 5b |
| any | no value | NULL. A column without any value in a flush is left out of the file when it is DECIMAL |

- A request with such a value is refused as a whole, and nothing of it is written or logged, as in Go. It holds for every way in, because the buffer checks each batch.
- **The type** comes from the `_schema/` file, also with `query.stable_schema` off. When there is none, when it is damaged, not marked complete or without a column that gets a value, or when it says BOOLEAN for a column that gets another kind of value, which is also its mark for files that disagree, up to 10 of the newest data files are asked, newest hour first; the first that has the column with one of these types decides. **[diff]**
- **When that cannot be read**, writes to the measurement get 503 with `Retry-After: 5`, and it is read again after 5 s. Other measurements are not affected, but a request that has both is refused as a whole. **[diff]**
- A data file whose footer is damaged is passed over with a warning.
- **Files in the cold store** count as the hot ones do, all of them and outside of the 10. A write never asks that store: whoever moves a file reads its types before (`file_types`) and keeps them with its own entry of the file, so none is left behind. `ColdTypes` gives them from memory, with a number that tells every write whether there is something new, and `FlushStore.AndCold` puts both in one order. A move costs the writes no look at the hot files. Which files are cold makes no difference to the answer, as long as there are at most 10 files. As for hot files, a type that no file has any more counts until a restart. **[diff]**
- **When nobody knows the types of a cold file yet**, for example of one that Go Arc moved, a write goes on when `query.stable_schema` is on and the `_schema/` file is complete and does not have the column; the log says so once. Otherwise it gets the 503 above, until the types are read. When only the list of the cold files cannot be read for a while, a measurement whose types were known before goes on with them. **[diff]**
- **A type that becomes known after rows were accepted** counts for their flush: numbers and texts with one become decimals, and only a value that the type cannot take becomes NULL, with an error in the log as for a replay. **[diff]**
- **A replay** cannot ask anyone to send the row again. A value that a DATE or TIMESTAMP column cannot take becomes NULL, and an integer that is no midnight loses its time of day; an error in the log names the column and the number of values. NaN and infinity become NULL in a DECIMAL column. An entry with another value that does not fit there, which takes a changed setting, is not stored: its log file is set aside after three attempts, and an error says so. The other entries of the file are stored. **[diff]**
- **Not covered**: a DECIMAL column that already has files of another type where only older files, behind the 10, have the DECIMAL; a complete `_schema/` file that lacks a column whose files are all behind those 10, or are cold with types that nobody has read: a write that comes first decides the type in the `_schema/` file; and a `_schema/` file that is made while nobody can tell the cold files never gets the mark by itself.

### New columns with these types

`types=native` on a Parquet import stores the DATE and TIMESTAMP columns of the file with their types; all other imports store them as whole microseconds. `Buffer.declare` puts the types into the `_schema/` file before the first row is written, so every later flush uses them, also after a restart and for a replay. The columns stay there when the import fails afterwards. The answers were compared with Go's. **[run]**

| Case | Answer |
|---|---|
| `query.stable_schema` is off | 409, before the file is looked at |
| The column is stored as DATE or TIMESTAMP | Its type stays. A timestamp for a DATE column must be midnight UTC, else 400 |
| It is stored with another type | 409 |
| Data files are there, and the `_schema/` file is missing, damaged or not marked complete | 409, when the file brings a new column |
| Rows cannot be stored first, the write-ahead log still has older rows of the database, a store call for the database ended without an answer in the last 30 s (`flush_timeout_seconds`), the `_schema/` file cannot be read or written, another import declares columns of the measurement, the database is being deleted, or the server stops | 503 |

- The type of a new column is DATE, or TIMESTAMP in microseconds: in UTC when Arrow's type has a zone, which is so for INT96 and for files without a logical type, else without a zone.
- Rows that were taken before are stored first, with their own types, and can so lead to the 409. With the log on, that is the whole database, because the log counts its rows by database.
- A column that only a failed file would have had does not count: its rows are either lost, or in the log and lead to the 503. **[diff]**
- While columns are declared, a write with one of them waits up to 5 s, then gets 503 with `Retry-After: 5`; a replay keeps its rows in the log. Afterwards the new types hold for it. So no accepted value meets a type that came later, and no file with the old type appears beside the new one. Writes of other columns go on. A request waits for all its measurements at once and holds none meanwhile, so it keeps no other declaration from being made. **[diff]** A declaration waits up to 10 s for rows that are on their way from the log into a buffer, which a large request can have for some seconds.
- A store that answers neither a write nor the question whether the file is there: after `flush_timeout_seconds` the write counts as ended, as for the delete of a database.
- When the `_schema/` file is complete and lacks the column, up to 10 of the newest data files are asked too: a column that they have keeps its type, or leads to the 409. **[diff]**

## 5b. Decimal columns

`ingest.decimal_columns` (`measurement:column=precision,scale;...`) and `ingest.default_decimal_columns` name the columns. Their values become DECIMAL in line protocol and MessagePack writes and in MQTT messages. The answers and the files were compared with Go's, for MQTT the stored values and the counts of failed messages, in JSON and MessagePack. **[run]** TLE writes follow the settings too, so that a column has one type whichever way its values come. **[diff]** MQTT messages use the same code; that was not compared with Go.

- Numbers and texts can be mixed in one column. A boolean is refused. A tag with a configured name becomes a decimal and stays a tag. Rounding and the texts of errors are Go's (`pkg/gocompat`).
- **A value that does not fit** (NaN, infinity, no number, too many digits) refuses all rows of its measurement: 400 `partial write: ...` when others were written, else 400 `column value cannot be stored: ...`.
- **With any decimal column configured**, a value that does not fit an ordinary column refuses the whole measurement too, in every measurement, as in Go.
- The file has `FIXED_LEN_BYTE_ARRAY` of the shortest length, with statistics, and `arc:decimals` in its footer.
- **The log** has the digits as text, and `_arc_decimals` with precision and scale of each decimal column. A replay takes these and not the setting of today. An entry without it follows the setting. With the setting, Go reads such an entry as decimals. **[run]**

| Setting | The column is stored as | A write |
|---|---|---|
| none | DECIMAL | gets the stored type, by the same rules. The log says it once for each column **[diff]** |
| yes | another DECIMAL | gets the type of the setting. When both together need more than 38 digits, it is refused, because queries would cut decimals **[diff]** |
| yes | an integer type | the same; BIGINT counts as 19 digits before the point, INTEGER as 10, UBIGINT as 20 **[diff]** |
| yes | DATE, TIMESTAMP or binary | 400 `column type change refused: ...` **[diff]** |
| yes | DOUBLE | is stored as a decimal; a query over both gives DOUBLE, as in Go |
| yes | text | is stored as a decimal; a query over both gives text, as in Go |

- A column whose name differs from a decimal column only in letter case is refused, unless it is stored already. For MessagePack and MQTT this is **[diff]**.
- **Not covered:** rows that wait in the buffer. When a replay brings back decimals of an earlier setting, and a write with the new setting comes before they are stored, nothing compares the two types.
- Imports: see `arc_import.md`, section 5.

## 5c. Making a `_schema/` file from the data files

`Rebuilds` does it: for `POST .../schema/rebuild` (the route is `query`'s), and when a query finds no `_schema/` file, unless `query.stable_schema_bootstrap` is false. That query runs without one. Compared with Go in about 40 cases. **[run]**

- One measurement at a time, up to 256 wait. An order for one that waits or runs is refused as such.
- **Files**: all, when there are at most `query.stable_schema_bootstrap_max_files` (500; 0 or less means 500). Else the newest days first; in a day the `_daily` files, else the `_compacted` ones, and the newest other file of each hour. Names that begin with `.` do not count. Files in cold storage are not asked.
- **Columns**: `time`, then the others by name; tags are not told apart. A `_schema/` file that is there keeps its columns and their order, and new ones go to its end. Unsigned integers, times, nanoseconds without a zone, UUIDs, JSON and nested types are left out with a warning.
- **The mark** `arc:schema_complete` is set when every file was read and no column was left out. When this server is writing files at that moment, the last of them sets it. With tiered storage it is never set here, because a file in cold storage can have more columns. **[diff]**
- **It only reads**, so writes go on. Files are listed again until no new one is there, because a compaction can move rows between two looks. When a database is deleted meanwhile, the result is dropped and the job begins once more.
- **No `_schema/` file** is made for a measurement whose name has more than 242 bytes, because its file name would be too long for storage, or for a "database" whose name begins with `_` or `.`: there are files of Arc's own. The job fails at once. **[diff]**
- **After a failure** queries start it again after 1, 2, 4... minutes, at most 60; after "no files" 10 minutes. An order does not wait.

| Case | Go | Here |
|---|---|---|
| Files disagree about a type | the type DuckDB gives both: BIGINT and DOUBLE give DOUBLE | the narrower one, and BOOLEAN when neither is, as when a flush makes the file. A query over both files gives the same either way; one over the DECIMAL files alone stays exact, and later writes still see a DECIMAL column **[diff]** |
| A data file is damaged | no `_schema/` file | it is left out with a warning, and there is no mark. An error of the store, or a read that ends early, is a failure **[diff]** |
| The `_schema/` file cannot be decoded | replaced, by a query too | a query leaves it. An order copies it to `{measurement}.parquet.damaged-{microseconds}` beside it, then puts the new one in its place, and logs both names **[diff]** |

New columns go into a `_schema/` file with the mark before the data file is stored, so the mark stays true when the server is killed between the two. Such a write waits at most 5 s (`flush_timeout_seconds` when that is less). **[run][diff]**

- **When the `_schema/` file cannot be written**, the data file is stored all the same, and queries of it work. The server remembers the columns, does not count the file as complete, and writes them with the measurement's next file. Only when it is killed before that does the file in storage keep a mark without them, until the next write with the column or the next rebuild. **[run]**
- **When the data file is not stored**, the column stays without values, with its type; a query gives NULL. A replay or a retry of the rows fills it. When the rows are given up, a later write with another type is treated as if a file had the column: a number, text or boolean is stored, and queries give the type of the files that they read; a value that a DATE, TIMESTAMP or DECIMAL column cannot take gets 400, see section 5a. A rebuild keeps the column, because it never takes one away. **[run]**

## 6. Configuration (C:2937-2984)

| Key `ingest.` | Default | Slice |
|---|---|---|
| `max_buffer_size` | 50000 rows | 2 |
| `max_buffer_age_ms` | 5000 | 2 |
| `shard_count` | 32; no effect in the port, and the start says so when it is set | 2 |
| `flush_workers` | 2 x CPUs, 8 to 64; see section 4 | 2 |
| `flush_queue_size` | 4 x workers, at least 100 | 2 |
| `flush_timeout_seconds` | 30 per file; <= 0 is 30 | 2 |
| `compression` | `snappy` (`gzip`, `zstd`) | 4 |
| `use_dictionary`, `numeric_dictionary` | false, false | 4 |
| `write_statistics` | true; `time` keeps its min/max when false | 4, gap 3 |
| `data_page_version` | `2.0` | gap 1 |
| `max_row_group_rows` | 524288; 0 = one group; 1-1023 and negatives refused at start | 4 |
| `write_page_index` | false | gap 2 |
| `sort_keys`, `default_sort_keys` | `[]` of `measurement:col1,col2,time`; `time` | 4 |
| `max_buffered_bytes` | `0` = off, `auto` | 6 |
| `max_write_bytes_in_flight` | `0` = off, `auto` | 6 |
| `write_admission_wait_ms` | 1000 | 6 |
| `wait_visible_enabled` | false | 8 |
| `wait_visible_min_interval_ms` | 5000 (1000 to 3600000) | 8 |
| `decimal_columns`, `default_decimal_columns` | none; in the environment variable, spaces separate the entries of the first | 5b |
| `import_write_concurrency`, `import_queue_timeout_ms`, `max_import_size` | 0, 30000, 500MB | import unit |

`buffer_options` reads them. `write_page_index` only logs a warning when it is on, and `write_statistics` when it is off. A wrong `decimal_columns` or `default_decimal_columns` logs `Invalid decimal columns config, decimal support disabled: ...`, and the server starts without decimal columns, as Go does. **[run]**

`max_buffered_bytes = auto` is half of the memory that the process may use, or off when the system does not say how much that is. The start logs the limit with Go's lines. That memory, and not the limit, is `arc_buffer_memory_limit_bytes`. `arc_buffer_memory_pressure` is 1 while the rows that wait take at least half of it, also without a limit. The first time the log has a warning, and again after they took less than 40 %. A second warning comes at 80 % of the limit, and again after they took less than 64 % of it. (`internal/ingest/arrow_writer.go:1925-1985`, `buffer_full.go`; read)

**[diff]** The memory is the lowest of the machine's and the limits of the process's control groups, up to the top one. Go reads only the top one and the process's own, and lowers it to `memory.high`, which the port does not read.

`max_write_bytes_in_flight` limits how many bytes of write bodies are decompressed and read at once (`internal/api/write_admission.go`; read). It holds for line protocol, MessagePack and TLE, not for imports, MQTT, continuous queries or the replay of the log.

- A write takes room before its body is decompressed: what the body says it becomes (the last four bytes of gzip, at most 1032 times the body; the first frame's header of zstd), at least its own size. Once it is decompressed the room is set to the real size. It gives the room back at its end.
- Without enough room it waits for `write_admission_wait_ms` (0 to 10000), in the order of arrival: a small write does not pass a large one. Then it gets 503 (section 7). A body larger than all the room gets in when nobody else has any.
- **[diff]** At most 8 writes wait; more are refused at once. Each keeps a worker of the HTTP server, of which queries leave 16 to all other requests. Go has a goroutine for each connection and no such limit. A wait also ends when the client leaves.
- A write that needs more than it said gets it at once if it fits or if it is alone. Otherwise it gives its room back and waits again for all of it.
- With the limit on, a license that has ended and a full buffer are the answer before the body is looked at, so before `Empty request body` and other faults of the body. So it is in Go.
- `auto` is a 32nd of the memory, at least 1 MiB, or off when the memory is not known. The start logs the limit with Go's lines.

## 7. Refusals (R:690-745, `internal/ingest/refusal.go`; read)

503 with `Retry-After: 5` and `X-Arc-Ingest-Refused: <reason>`, body `Write rejected (retry): <why>`. Reasons include `wal_disk`, `wal_not_durable`, `buffer_full`, and in the port `storage_disk` ([wal.md](wal.md#6-disk-space-r)). A write that the log did not take has `wal_not_durable`; a batch of an import has no reason then. `Retry-After` is 1 for bytes in flight, and 300 for an ended license grace period (`Write rejected: ...`). A fenced node adds `X-Arc-Ingest-Fenced: 1` instead: `Write rejected (not the available primary writer, retry): ...`. All refusals are decided before anything is buffered.

## 8. Deliberate differences

| Difference | Reason and check |
|---|---|
| Column order is `time`, then byte order of names | Go's order comes from map iteration and varies between runs **[run]**. Readers match by name. |
| Data page v1, not v2 | The Blood writer has only v1. DuckDB 1.5.6, arrow-go and a running Go Arc read the files; `union_by_name` with Go files works. **[run]** Go Arc's hourly and daily compaction of 12 writes, 9 stored by Blood and 3 by Go, gave the same rows as when Go stored all 12, repeated rows removed. **[run]** |
| `created_by` differs | Same types are read. **[run]** |
| A schema change does not wait for the store: the old buffer is queued, and a write waits only while the rows of the change before it are still in a full queue, 503 after `flush_timeout_seconds` | Go flushes inside the request and answers 503 after 8 tries. |
| The admin flush also waits for flushes that were queued or running | So the answer means that everything written before the call is stored. |
| A flush goes on after an hour that failed, up to three in a row | One bad hour must not cost the others. |
| `flush_workers` has an upper limit, and queued and aged flushes share it (section 4) | Go has as many for each and no limit. Here a waiting worker takes a thread that the HTTP server could use. |
| `max_buffer_age_ms` and `flush_timeout_seconds` are at most a day | Go has no limit. |
| Writes are refused from the start of the shutdown step | Go takes them until its buffer closes. |
| Equal rows keep arrival order | Go does the same except in a time-only sort of fewer than 4096 rows, whose order is unspecified. |
| A point is dropped when it has a value over 32 MiB, or would give its measurement more than 65,534 columns or 16 MiB of column names in one write | One Parquet page holds 64 MiB and one footer 128 MiB. Go writes these. Here one such value would fail the flush of the whole buffer, with other clients' rows. The partial-write answer names the reason. Every format that builds a `Batch` must apply `MAX_VALUE_BYTES`, `MAX_COLUMNS` and `MAX_NAME_BYTES`. |
| Row groups are larger than configured, and text statistics shorter than 4096 bytes, when a wide file's footer would pass its limit | Same limit. |
| A sort key that starts with `_` is ignored | Go uses it when a flush holds a single batch. |
| Bytes that are not UTF-8 become U+FFFD in every value | Blood text is always UTF-8. |
| Damaged gzip and zstd bodies: the text after `Failed to decompress ... data: ` can differ, and a body both damaged and over the cap can rarely get 400 where Go gives 413, or the reverse | Decompression is `gocompat`'s; its spec has the cases. |

## 9. Results so far

- Parser and typed columns: identical to Go on 200,000 random bodies in all four precisions, plus 42 at the edge of the empty-cell limit.
- Quoted names: identical to Go's `%q` on 269,691 inputs.
- A 600,000-row flush gave two row groups (524288 at most), sorted, with the right row count and sums.
- Flush: 40 random sets of 1-4 writes, six sort-key settings, times before and after 1970: 304 files at the same paths, with the same rows in the same order, types and tags as Go's.
- The empty-cell limit is at the same row as Go's in three bodies: the fixed allowance, with reserved rows, and at 8 cells for each filled one.
- A 20 MB body of 200,000 lines parses as fast after a line with 1,000,000 tags as without it. A flush over 4,000 hours with a 200 KB column name writes 1.6 GB in 4,000 files and holds one of them in memory.
- Points with NULLs and renamed fields: 100,000 random sets of 1-6 points give the same batches and drops as Go's builder, and 1-column points of NULLs are refused at the same point, the 2049th.
- 61 requests recorded from a running Go Arc, with authentication off and on, get the same status, headers and body from the Blood server, except one: a body over the limit gets 413 where Go resets the connection.

## 10. Blood gaps

1. `parquet` writes page v1 only: `ingest.data_page_version` cannot be honoured. Both values are accepted and v1 is written. When it is set to `2.0`, the start says so.
2. `parquet` has no page index: refuse or log `ingest.write_page_index=true`. Go leaves it off by default.
3. `parquet` turns statistics on or off for the whole file, not per column: `write_statistics=false` cannot keep `time`'s min/max. Keep all statistics and log it, since they only help readers.
4. The writer takes owned column vectors, so a flush of more than one row group moves its values into new vectors. No blocker.

## 11. Between units

Exports: `Batch { time, columns }` and `Column { name, tag, values, valid }` (section 3; `values` is `parquet.Column.Values`, so a format that fills one depends on `parquet`); `Points`, for formats that make points (section 3), and `Drop.other`, for a reason in their own words; the service `Buffer` (its calls for memory and imports are below): `write_group(watch, db, parts)` for the parts of one request, which gives `Parts` with the refused ones or `Nothing` with the reason; `write(db, measurement, batch)` for one part, failing with `Closing`, `Churn`, `Sealed`, `TypesUnknown` (all 503) or `Content` (400), `enter` and `leave` around each request that writes, `seal` and `unseal`, `flush_all(scope, budget)`, `close(budget)`, `stats()`; `run_background()`, which runs its workers; the answer texts, the measurement check and the body decoding of section 1.

Needs:
- storage: `write(.Hot, key, bytes)`, visible when it returns, never half written, and `admit_names`; both through the service `FlushStore`.
- auth: write on anything, admin and any-token checks; `may_write(db, measurement)`, also used to hide stored column names.
- core: the `ingest.*`, `server.max_payload_size` and `wal.*` keys.
- `pkg/gocompat` (MessagePack unit): JSON with Go's escapes and key order, quoting, name checks, decompression.
- query: `file_published(db, measurement, hour)`, called when a file is stored, or may have been, and before `_schema/` changes, and `schema_changed(db, measurement)` after it did. In return query gets `resolve`, `is_complete` and `fields` for the `_schema/` file.
- WAL: see section 4a. `Buffer.Live` needs a `wal.Wal`; whoever provides a real one also sets `BufferOptions.log`, which is false otherwise. `write_replayed(db, measurement, batch, token)` takes rows back, and `batch_fault(db, measurement, batch, replay)` says what a write or a replay would refuse. `wal.Flusher.ToStorage` is what recovery needs: flush everything, and whether a file is there with its whole size. The file is also made durable first, because the crash can have come before its name was: otherwise a power loss could take the file after the log has dropped the rows. When storage does not answer three times, or cannot make the file durable, its rows are replayed and may be there twice. Not here yet: a column that only such a file has is missing from the field schema until the next flush with that column.
- Rebuilds of `_schema/` files: `Rebuilds.order(db, measurement)` for the route, `wanted(db, measurement)` for a query without a `_schema/` file, and `run()`, which the app forks. See section 5c.
- metrics: `count_write(format, written, bytes)` after `write_entries`, with `LINE_PROTOCOL_METRICS` or `MESSAGE_PACK_METRICS`. A request with its bytes counts when the answer is 204 or a row of it was buffered and the others were refused for good; of a refused one nothing. A refusal that the client can act on is no error. `publish_metrics()` copies the state of the buffer into the `arc_buffer_*` metrics, `arc_ingest_flush_deferred_total` and `arc_ingest_buffer_full_rejections_total`; the app calls it every 250 ms. `arc_buffer_records_dropped_total` counts rows of failed flushes that the WAL does not have, without those that the flush did store, unlike what its help text says. `buffer_errors_total` in the JSON form is the number of failed flushes. `arc_buffer_memory_limit_bytes` and `arc_buffer_memory_pressure` stay 0: the port does not ask for the memory limit of the process yet. **[diff]**
  - `arc_ingest_flush_failure_latch_age_seconds`: how long rows have waited for a replay (`wal.behind_for`, asked once per second): a flush failed, a file of an earlier process is not read to its end, or the recovery left work. A replay ends it only when its pass is over, because the flush of the replayed rows can fail again. 0 without a log, as in Go.
  - `arc_ingest_publish_delay_seconds`: for each file that a flush stored, the time since the first row of its buffer came. A file whose store call failed but that is there counts here; Go leaves it out. Go counts a file of a flush over several hours at the end of the flush when the log cannot name its rows one by one; here each file counts when it is stored, because a later failure does not take it away. Files of an import count, because its rows go through the buffer; those of continuous queries and of compaction do not.
- memory: a request is refused with `Full`, before anything of it is kept, while the rows that wait to be stored reach `max_buffered_bytes`. They count 8 bytes for each time and number, 1 for a boolean, 24 for a string or binary value, and its length plus 32 for each string of more than 16 bytes and each binary value that is not empty, and 1 for each entry of a NULL mask, from the write until their flush has ended. The answer is 503 with `Retry-After: 5`; `X-Arc-Ingest-Refused: buffer_full`. That is about what they take in memory. Go counts 16 plus the length for a string, 24 plus the length for a binary value, and the body of some MessagePack writes, so the same setting takes effect at another level: earlier here with many short strings. **[diff]** A request that was let in is never refused for this part-way, so the limit can be exceeded by what runs at that moment. Rows from the WAL are always taken.
- database delete: `Buffer.seal(database, budget) -> Seal` stops new rows for a database and stores those already taken; `Buffer.unseal(seal, gone)` ends that.
  - A write request registers once for its database, before `Wal.append`: `write_entries` does it with `Buffer.enter` and `leave`, and any other way into the buffer has to. While the database is sealed it gets 503 with `Retry-After: 1`, and nothing of it reaches the WAL. `seal` waits for the requests that registered before it. Names are compared without ASCII case, which is enough because a write accepts only ASCII names.
  - `seal` fails, and opens the database again, when rows were not stored, when a store call for it ended unclear less than `flush_timeout_seconds` before, when the budget is over, or at shutdown. The same holds for a write of its `_schema/` files. With the WAL it also fails when `Wal.pending(database)`, read once after the rows are stored and marked, is not 0.
  - The delete holds `FileLocks` for the database first, so no flush worker may take such a hold. It removes `_schema/{database}/` itself, once every data file is gone, and then calls `unseal` with `gone`: the buffer forgets the column types it knows.
- imports: `open_import(database, allowance)`, then `write_import` for each batch with `pace` between them, and `finish_import` on every path.
  - It counts as one write request for the database. It is refused from 90 % of `max_buffered_bytes`.
  - `pace` waits while more is held than all open imports together may: the lowest level at the start of one of them plus the allowance of each, but at most those 90 %. At the start of the wait it flushes the database, and then the measurements of the import once a second, because others write to them too.
  - `finish_import` gives up the allowance, flushes what the import wrote and waits until all of it is in files, with a WAL too, so a query after the answer finds the rows. It fails when a flush with rows of the import failed, also an earlier one, also when that flush stored a part; the text says whether the WAL accepted the rows. That does not promise that they are stored later: with `queued` the WAL can still fail to write them. `pace` fails early only for rows that the WAL does not have. Flushes without rows of the import do not count. Go waits for flushes that were queued before only when the import wrote rows without a WAL copy. **[diff]**
  - `prepare` checks a batch as `write_import` does and gives the files that would store it, one at a time, instead of storing them: neither the buffer nor the WAL has these rows. It is for the output of continuous queries (lifecycle 6.1), which must count exactly once. Import and buffer share the code that lays out the files. It saves the column types first, so that a later declaration of `types=native` finds them.
  - A buffer and a file can hold rows with and without a log entry.
  - An import belongs to one task. The write slots (`import_write_concurrency`) are the import unit's.
- fresh reads: `Buffer.expect`, `await_stored`, `forget`, or `store_tables`, see section 4. Used by `x-arc-freshness: flush` (query.md, section 9).
- lifecycle: the app calls `Buffer.close` when no request runs any more, before the WAL's stop and before it cancels any task. A store on the network fails in a cancelled scope.

`POST /api/v1/write/prometheus`, which Go registers with these routes (H:127), belongs to this unit and gets its own spec section with its slice. Imports, TLE included, belong to the MessagePack unit and use this unit's decoding.

## 12. Slices

1. **Pure package**: parser, columns, answers, body decoding, merge, sort, Parquet, paths, with tests. Written in scratch; needs nothing.
2. **Buffer and flush**: shards, size, age and schema-change flushes, workers, `flush_all`, shutdown. Needs storage `put`.
3. **Routes**: the three write routes, flush, stats, health; golden answers from section 1 replayed over HTTP. Needs auth and config.
4. **Writer settings**: sort keys, compression, dictionary, statistics, row groups.
5. **Field schema**: write `_schema/`, stored-name check, string/binary refusal.
6. **Limits**: buffered bytes, bytes in flight, refusal headers.
7. **WAL**: append before buffering, release after a flush, replay through the buffer.
8. `x-arc-wait: visible`.
9. Decimal columns.
10. Prometheus remote write.
