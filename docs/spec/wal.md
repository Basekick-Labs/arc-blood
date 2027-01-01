# Write-ahead log

Reference: Go Arc `047188b2`, `internal/wal`, and `cmd/arc/main.go:1275-1870`. **[O]** = observed on macOS arm64; **[R]** = read only. Off by default (`wal.enabled`).

## 1. Files

- `<wal.directory>/arc-YYYYMMDD_HHMMSS.nnnnnnnnn.wal`, UTC. Directory 0700, file 0600 [O]. Created exclusively, append mode; on a clash the time moves by 1 µs.
- Header, 7 bytes: `ARCW`, version `00 01`, checksum type `01` [O].
- Entry header, 16 bytes, big-endian: payload length u32, timestamp in µs u64, CRC32 (IEEE) of the payload u32 [O]. Payload at most 100 MiB; batches are split at about 32 MiB.
- First payload byte [R; 0x03 seen in a file O]:

| Byte | Meaning |
|---|---|
| 0x01 | envelope: database name length u16, name, MessagePack rows |
| 0x02 | checkpoint: MessagePack array of identity strings, up to 100,000 per entry |
| 0x03 | tracked: instance u64, sequence u64, then one of the other payloads |
| 0x04 | covered: 0x03 plus a trailer, cluster only |
| other | bare MessagePack |

- Identity: 32 hex digits (instance, sequence). A partly stored entry is `arc:rows:v1:<identity>:<start>:<end>` (half-open). A flush about to write a file records `arc:intent:v1:<MessagePack {p,s,i}>`.
- An entry without a number (first byte 0x01 or bare MessagePack; Go Arc up to 26.09.2) gets one when it is read: the first 16 bytes of the SHA-256 of `arc:wal:unnumbered:v1/<SHA-256 of its payload in hex>/<where it begins in the file>/<name of the file>`, with the highest bit of the sequence set. Writers count from 1, so none of them gets there. **[diff]** From then on it is an entry like any other, with ranges and intents.
- 64 hex digits in a checkpoint are the SHA-256 of a payload. Go reads it too. It frees every entry without a number that has this payload. Earlier versions of this port wrote it, now nothing does.

The checksum covers only the payload, so a damaged time goes unnoticed [C]. The intent is a MessagePack string whose bytes are not UTF-8 [O], so identities are compared as bytes.

Go and the port must read each other's files. `pkg/wal` has a test with a file written by Go: it reads what Go's reader reads, and writes the same bytes.

What to do before another server uses this directory is in [storage.md](storage.md#before-another-server-uses-this-directory).

## 2. Writing [R]

- A queue of `wal.buffer_size` entries, one writer, a separate syncer. Sync every 100 ms or after `sync_bytes`.
- `wal.sync_mode`: `fsync`, `fdatasync`, `async`. Off Linux both sync modes are a full fsync; on macOS that is `F_FULLFSYNC`, because a plain fsync leaves the data in the cache of the drive.
- Ack `queued`: a full queue drops the entry and reports it. Ack `durable`: wait for the covering sync, at most `ack_timeout`; on timeout the caller gets an error and the entry is retracted with a checkpoint. An entry that never reached a file needs no retraction.
- The checkpoint of stored rows waits for its sync in every mode, `async` too. The one of a refused write does not.
- 0 stands for the default in every size and time, as in Go. `wal.ack_timeout_seconds = 0` means no limit.
- A failed sync counts for the whole file: nobody who waits for this file is answered with success any more, and the writer starts a new one. A later sync can succeed although data was lost.
- Rotate on size, age, failed sync, or request. After a failed sync the next entry already goes into the new file, so that its retraction can be trusted. A failed write cuts the torn tail; no space loses the entry; any other error rotates and retries once. A failed rotation is tried again after a second.
- `PurgeFlushed` deletes files whose entries are all stored, in rotation order. `PurgeAll` runs only after a clean shutdown; otherwise files stay.

What an accepted write survives:

| Ack | Sync mode | The process is killed | Power loss |
|---|---|---|---|
| `durable` | any | yes | yes |
| `queued` | `fsync`, `fdatasync` | unless it was still in the queue | unless it was in the queue or not synced yet: about the last 100 ms, more when a sync takes longer |
| `queued` | `async` | unless it was still in the queue | whatever the system had written by itself |

A `queued` write is also lost, after it was accepted, when the disk refuses it later: a failed write or sync is logged and counted, but nobody waits for it.

The directory is synced before a new file is used, and so is each directory above it at the start.

Differences from Go:

| Case | Go | Here |
|---|---|---|
| Entry refused because its sync or write failed | the retraction is waited for | the retraction waits up to 5 s for a place in the queue, not for its sync. One that finds no place is counted and logged: the entry can come back after a restart |
| The task of the writer is cancelled | not possible | the log closes, and what was accepted is still written |
| State "acknowledgements are failing", with a probe sync each second | tells MQTT to wait | there is no such state: MQTT tries again after each refused write, at growing distances (docs/spec/mqtt.md) |

## 3. Reading [R]

A torn tail ends the file. A bad checksum skips the entry. An impossible length gets one repair attempt per file. An unknown version warns. Bad magic is an error. A read error ends the reading of that file.

## 4. Recovery (`recovery.go`)

1. Remove stale temporary files. List `*.wal` by name.
2. Scan every file, including `*.wal*.failed`, for checkpoints. Skip the active file.
3. Replay each file, leaving out stored entries and stored row ranges.
4. Barrier after 16 files or `ingest.max_buffer_size` rows: flush, checkpoint, then delete the files.

- Columnar entry fails: go on. Row entry fails: stop that file. A file that is kept stops the pass, so later files wait.
- Only checksum damage: store the good entries and quarantine at once. Other failures: quarantine after 3 attempts, counted in `<file>.recovery` (JSON: `version`, `attempts`, `size`, `modified_unix_nano`, tail CRC). The count restarts when size, time or tail change.
- Quarantine name: `<file>.failed`, or `<file>.<unix nanoseconds>.failed` when that exists.

**Here**: `recover_at_start(log, max_rows)` before requests are served, while the tasks of the log and the workers of the buffer run; `recover_again(log, max_rows)` in the maintenance, which first closes the active file, if that holds failed rows, and flushes. `max_rows` is `ingest.max_buffer_size`. Both need `Replay` and `Flusher`.

- A file is deleted only when each of its entries is stored and has a checkpoint on the disk. What `flush_all` answers does not decide it. The files go oldest first, and the name of each one is gone for good before the next one goes, because later files hold the checkpoints of earlier ones.
- Before a file is set aside, its intact entries are stored in the same way. If their flush fails, the pass does not count as an attempt. Only entries that `Replay` refused, and those behind a `StopFile`, go with the file.
- A file that the system cannot read now (no file descriptors, a bad block) keeps the others waiting, because it can hold their checkpoints. An attempt counts at most once a minute, and only while the active file can be read. The last attempt stores what can be read.
- A file that is gone does not count any more, with an error in the log. If it comes back, its rows are replayed.
- A pass that keeps a file is repeated by the next `recover_again`, also without a new failure.
- Entries are read one at a time. The checkpoints of all files are in memory during a pass.
- The order of the files is that of their names. A new file gets a later name than every `arc-*` file in the directory, also when the clock went back. Names with a time after 2200 do not count.
- `wal.recovery_batch_size` belongs to the implementation of `Replay`, which gets whole entries.
- When storage does not say whether the file of an intent is there, `adopt_intent` fails, and the entry waits, as with `Later`. A replay could store its rows twice. Later files and the purge wait with it, without a limit, and each pass logs an error.
- The files of earlier processes are finished before those of this one, whatever their names are, because their checkpoints are in the files of this one.
- When the buffer cannot take rows for now, `Replay` answers `Later`: the file is kept, and that is no attempt. `SkipEntry` goes on with the next entry, `StopFile` does not.
- When the count of attempts cannot be read, it starts again, with a warning.
- An intent is asked also when one of its entries has a checkpoint: if the file is there, all its rows are.
- No age limit for the files of a pass: the list is made under the lock of the active file.

Compared with Go in both directions: Go recovers directories that this port left when it was killed, and this port recovers one that Go wrote, with checkpoints, row ranges, and equal entries without a number.

Observed: after `kill -9`, a restart replayed the one entry that was not yet stored and deleted the file; after SIGTERM the WAL was purged.

## 5. Maintenance and the end (`main.go:1662-1870`) [R]

Every `recovery_interval_seconds`. After a flush failure the order is fixed: read the failure generation, rotate, flush all and wait, read active checkpoints, purge, recover (files at least 5 s old, except the one just rotated), adopt kept files, and clear the failure only for the generation read and only when nothing was kept.

**Here**: `run_maintenance(log, upkeep)` is a task.

- Every `recovery_interval_seconds`: `recover_again`, then the purge. An interval below one second counts as one second; the server refuses 0 or less, as Go does.
- Every second: writes checkpoints again that did not get to the disk (when a pass had ended only because of one, the next pass follows at the next look), and purges when the oldest file can go.
- The purge deletes the closed files whose entries are all finished, oldest first, and stops at the first one that is still needed: later files can hold its checkpoints.
- While a file of an earlier process is there, the purge deletes nothing. The checkpoints for that file are in new files, and its name can sort anywhere. Recovery deletes such files or sets them aside. One that somebody moved away does not count. One that somebody puts there while the server runs is read by the next pass. If it is a file of this process that was set aside, nobody knows any more which of its entries are stored: it is kept with an error in the log, nothing is deleted, and the next start replays it.

A clean end is a sequence, and the order matters:

1. Cancel the maintenance and wait for it.
2. Close the buffer, which flushes, and wait for its workers.
3. `stop_cleanly(log, settled)`: replayed rows that did not fail count as stored, if `settled` says that nothing is in the buffer or in a flush any more. Then one last attempt for missing checkpoints, and no new entries.
4. Wait for the writer and the syncer.
5. `purge_at_end`: the same rules, for the last file too. It keeps that file if the writer has not ended.

A directory is empty after a clean end only when all rows are stored. It is not always empty then: an old file that no pass has finished stays, and the next start deletes it. The flush does not decide it, the ledger does. Files that are left are replayed at the next start.

**In the server** (`app/log.blood`, `app/units.blood`):

- The log is opened after the port was tried and before the first token is shown. The recovery runs when the port is open and before a request is answered; clients that connect wait. The first look of compaction comes next, see `run_background` in `compaction.md`. A second server with the same settings fails at the port, before it touches the log. With another port it waits for the end of the first one: see [One server for each directory](storage.md#one-server-for-each-directory). A signal to stop ends the recovery after the entry or the flush it is at; the next start goes on with the rest.
- A recovery that fails does not stop the start: the maintenance goes on with it.
- `wal.sync_mode` with another value than its three stops the start. Go starts, and then never syncs.
- `wal.ack_mode` `auto` is `durable`.
- Files that a recovery makes from line protocol name the tag columns in `arc:tags`, as all files do. Those of Go do not, because its log does not say which columns are tags. The conformance cases `wal/recover`, `wal/flushed` and `swap/killed` allow this entry. So do `wal/hand-over` and `swap/killed+live` where Go Arc recovers a log of the port: it finds the tags there and writes the entry too.

## 6. Disk space [R]

Writes are refused while a volume that they need is nearly full, so that rows with a 204 can still be stored. `pkg/space` looks at the volumes 20 times a second, and `Buffer.Gated` asks it once for each request and import, before anything of it is taken. A request that has begun is never stopped by it. The replay of the log, queries, deletes and retention go on: they are what makes room.

| | Volume of the log | Volume of a local storage |
|---|---|---|
| Watched | `wal.enabled` | always, also when the log is off **[diff]** |
| Writes stop below | `wal.disk_min_free_mb`, or if it is 0 `max(512 MiB, 2 x max_size)`; at most a fifth of the volume | 64 MiB; at most a fifth of the volume |
| Writes go on at | that plus `2 x max_size`, at most a fifth of the volume more | twice that |
| Also stop when | the files of the log reach `wal.max_directory_mb`; on again at `2 x max_size` less, at most a fifth less. `*.failed` files and the reserve file do not count | |
| `X-Arc-Ingest-Refused` | `wal_disk` | `storage_disk` |

- What the write buffer holds counts as written: it has been accepted **[diff]**. Between two looks, each accepted byte is taken off the space that the last look found, once for each watched volume. The rows of a request need room before it begins, and so do those of all requests that write at that moment.
- An import needs no room for its own size, because nobody knows that yet. It is answered when its rows are stored, so a disk that gets full on the way loses nothing that was accepted.
- What waits in the queue of the log does not count for `wal.max_directory_mb`, so with `queued` and a slow disk the directory can get larger by that.
- A write to the log or to the storage that found the disk full, or the quota of its user used up, stops writes at once, whatever the free space is.
- Once stopped, writes stay stopped for at least 5 s. They go on by themselves when there is room. Checkpoints need room too: when something else has filled the volume of the log to the last byte, the files of the log can only go once somebody makes room, or after a restart, which gives up the reserve file.
- The free space of a volume that cannot be read stops nothing. That is logged once, until it has worked again.
- `wal.disk_pressure_enabled = false` turns all of this off, for the storage too.
- The answer is 503 with `Retry-After: 5`. `/ready/write` stays 200. The log has one line when writes stop and one when they go on, none for each request. `arc_wal_disk_pressure` is 1 while writes are refused for either volume, and `arc_wal_disk_pressure_rejections_total` counts the refusals for both.
- **What works on a full disk** (`scripts/full_disk.py`, with data, log, `arc.db` and `database.temp_directory` on one volume): queries, and a retention policy run by hand and the delete of a database, which free space. A delete of rows removes the files whose rows all match. A file that keeps some of its rows has to be written again: it stays as it is, and the answer is a 207 that names it. A new policy is a 500, because `arc.db` cannot grow. A query that has to write temporary files is a 503 with DuckDB's text, `No space left on device`, and the server goes on. DuckDB 1.5.6 does not give back the part of its temporary files that such a query could not write: they grow with each failure and stay until the server ends. After a kill the next server removes these files of queries a minute after its start, see `query.md`.
- While writes are refused for the log, its active file is ended every 10 s, so that it can be deleted once its rows are stored.

**Reserve file** `.arc-wal-reserve`, 64 MiB [O], in the directory of the log. A task of its own writes it when the free space is that much above the level where writes go on, so a slow disk does not hold up the gate, and the start for 2 s at most. A start that finds less than 32 MiB free deletes it before anything else is written, and logs an error. When the log or the gate is off, the start deletes it.

What the gate cannot do: when something else fills the disk faster than the buffer is flushed, the rows in the buffer cannot be stored. With the log off they are lost, and with the log on they are replayed later, if the log has them. With `queued`, entries that still wait in the queue at that moment are lost too when a kill follows. `scripts/kill_server.py` with `FULL=1` does that on purpose.

## 7. Blood findings [O unless marked]

- `std.hash.crc32` matches Go's checksums on a file written by Go.
- A file opened with `CreateNew` has no append mode: after cutting a torn tail, the next write leaves a gap of zero bytes. Reopen with `Append`, or write at a tracked offset.
- On macOS `SyncMode.Ordered` is weaker than Go's fsync (about 0.8 ms against 4.9 ms for `Stable`). Use `Stable` for parity.
- The MessagePack decoder's default limits (64 MiB, 1,048,576 elements) are below the 100 MiB entry size, so set them [R].
- `std` has no free-space call; a small C shim around `statvfs` worked.

## 8. Interface

Declared in `pkg/wal/wal.blood`. The WAL stores payloads as bytes and depends on no other unit.

- **`Wal`**, called by ingest: `append`, `append_all`, `mark_flushed`, `flush_failed`, `flush_unclear`, `retract`, `record_intent`, `pending`, `position`, `pending_before`, `replay_soon`, `owed`.
- **`Replay`**, implemented by `arc_msgpack`: decodes an entry and puts its rows back into the buffer.
- **`Flusher`**, implemented by ingest: `flush_all` and `adopt_intent`.

**Rows are live until their token is settled** with `mark_flushed`, `flush_failed` or `retract`; the exact rules are on the `Wal` service. They replace Go's failure generation:

- An entry is replayed only when it has failed rows and no live ones. So rows that are appended but not yet buffered are never replayed.
- A file is deleted only when all rows of all its entries are stored or retracted, whatever `flush_all` says. This also holds for entries of earlier processes, which are live once they are handed to `Replay`.
- An intent does not wait in the queue: the writer takes it before everything else, so it waits for what the disk is doing at that moment and then for one write and one sync, however far the log is behind. So a full queue does not hold up intents, neither with `queued`, where new entries are dropped meanwhile, nor with `durable`, where new entries wait for a place until `ack_timeout`. It does hold up marks: with `queued` one that finds no place fails at once, with `durable` after 5 s, and one that has a place still waits for everything before it, 5 s at most. The maintenance writes it later, and the intent protects its file until then.
- `flush_unclear` is `flush_failed` for a file without an intent about which storage gave no answer. The log remembers the file in memory, in the same step in which the rows become failed, and a replay asks storage for it as for an intent. The maintenance tries in each tick to write these intents, for 2 s at most and until one fails, and `stop_cleanly` does it once more. At most 10,000 files and 200,000 parts of entries are remembered. A file above that is logged, and its rows are replayed at once.
- A flush can also fail while a pass is running, and the pass has read the intents before that. So it leaves out every entry of which a flush has failed since it began; the next pass knows the file.
- `adopt_intent` looks for the file before it ends the uploads to its name: when it is there, nothing else matters, and a store can refuse for good to end uploads. Only a look after that can say that it is not there. Once an object store has shown the file, a later request that fails means "no answer", and not "not there".
- So an intent can stand before the entries that it names, even in an older file. Its file is kept until they are finished. And recovery asks storage about the open intents of a file, and writes their checkpoints, before it deletes that file.
- What storage has confirmed for an intent stays known until its checkpoint is on the disk, also when somebody deletes or rewrites the stored file in the meantime. Recovery does not ask again, `pending` counts these rows, and the maintenance writes the checkpoint again.
- An entry whose rows were all stored or retracted while it waited in the queue is not written at all.
- `append_all` writes several entries in one piece and waits once for them, all or none. When that write fails and the file cannot be cut back either, whole entries of the group stay in it. With a second try in a new file they are there twice; a replay takes an entry with a number once, and a checkpoint counts for both. Without one they are retracted like after a failed sync.
- Stored rows count as open until their checkpoint is on the disk. A checkpoint that fails is kept in the ledger, and the maintenance writes it again; the rows are not replayed in the meantime.
- `Replay` can buffer an entry in several parts under the token of the whole entry. So during a replay that token proves nothing when it is reported as stored; the entry is stored when a complete flush has ended and no part has failed. A `row_token` counts at once.
- The number of rows of an entry from an earlier process is known after its first replay. Until then no checkpoint names the whole entry. A number that does not fit the entry keeps the file.
- Entries without a number: two equal ones stand in different places, so they have different numbers, and each is stored once. The number depends on the name of the file and not on its directory. It stays the same after a restart, when the directory is copied or moved, and when a file that was set aside (`.failed`) gets its old name back. Nothing here renames a file in another way. A file that was gone and is put back under its old name, while a checkpoint for it is still there, counts as stored as far as that says. Under another name the entry counts as a new one: rows of it that were stored already, or are in the buffer of a running server, are stored again, and none is lost.
- Another server that takes over the directory in the middle of a recovery: versions that do not derive these numbers, Go Arc among them, read the checkpoints, ranges and intents as names of entries that they do not have. They replay each entry without a number whose file is still there, also one that is stored completely. So its stored rows are there twice, and none is lost **[run]**. A file goes as soon as all its entries are stored, so let the recovery end first.
- A replay that cannot work now, for example because the database is being deleted, answers `Later`. That is no failed attempt; three of those set the file aside.

**`pending(database)`** is what a crash at this moment could replay: entries that are not finished, checkpoints that are not on the disk, and each file of an earlier process that nobody has read to its end, or that was away and is there again, which counts for every database. A delete of a database stores what is buffered, checks once for 0, and gives up otherwise. It must not wait while it refuses rows, because failed rows are replayed into the database. Files that were set aside (`*.failed`) do not count.

**`pending_before(database, position)`** is the same without what this process appended after `position()` was called. A delete of rows needs it: on a busy database `pending` is never 0. It holds the file locks, takes the position, flushes the whole database, and changes files only when the answer is 0. A write can be in the log and not in the buffer at that moment; then the caller flushes and asks again, with the same position. The log knows the database of an entry, not its measurement. The name `""` stands for all databases, for a backup.

**`replay_soon()`** makes the maintenance replay failed rows within about a second, instead of after `wal.recovery_interval_seconds`. It is for a caller that waits for one of the two counts above. A replay can fail for the same reason as the flush did, so the caller needs a time limit. It is called after the flush has ended. Such an early pass does not count as one of the attempts after which a file is set aside.

**`owed()`** says whether accepted rows are in no buffer and not in storage: rows of a flush that failed, until their replay has handed them over, and files of an earlier process that are not read to their end. `failures` counts how often that began. Who wants to know that all rows accepted so far are in the buffer, in a flush or in storage asks before and after the look at the buffer; nothing may be owed either time, and `failures` has to be the same. Rows in files that were set aside, or are not in the directory any more, are not owed, like in `pending`; when such a file is back, they are. Under another name it is a file that nobody has seen before, so that begins with the next look at the directory. While nothing has failed the question costs nothing; otherwise it looks at each open entry.

**Rows can be stored twice** in these cases:

- An intent was not on the disk within 5 s, because the disk is that slow, and a crash came after the file and before its checkpoint. The rows are stored all the same, because they would fill the memory otherwise. It can happen at any time, not only at the end of the server. The log says so ("has no note of a file"), `log_unnoted` in the statistics of the buffer counts it, and for the next 30 s no intent is tried. 
- A columnar entry without times is replayed, and one of its files is not stored, or a crash comes before its checkpoint. See "Columnar entries without times" in [ingest.md](ingest.md#4a-write-ahead-log).
- The file of an intent is there, but storage cannot sync it: a power loss could take it, so its rows are replayed.
- A storage write that was given up as failed arrives after all, after the replay has started.
- A durable append times out, the client sends the write again, and a crash comes before the retraction is on the disk.

Differences from Go:

| Case | Go | Here |
|---|---|---|
| Payload that is too large | split by the WAL | refused; the caller splits it at `max_payload(database)` |
| Database name in an entry that is not UTF-8 | kept as bytes | contains U+FFFD, so `Replay` has to refuse it |
| Entries with coverage (0x04) | written by clusters | read, never written |

### Metrics

Names and types are Go's, and `/metrics` is at most 250 ms behind, `dir_bytes` without `wal.max_directory_mb` about a second. The service `Wal` has no call for them: the server reads `counts(log)`, and `ingest.publish_log_metrics` puts it into the metrics.

| `arc_wal_…` | Counts |
|---|---|
| `dropped_entries_total` | entries that the full queue did not take (`queued` only) |
| `failed_writes_total`, `disk_full_writes_total`, `recovered_writes_total` | writes to the file that failed; those of them because of a full disk or quota; those that went to a new file instead. A group of `append_all` is one write |
| `failed_syncs_total`, `durable_ack_timeouts_total` | failed syncs; durable writes that waited longer than `wal.ack_timeout_seconds` |
| `durable_ack_failing` | 1 from a durable write refused because of the disk until the next sync that works. Without writes the log tries one each second. A sync can work while the disk is still full, so then it is 1 for at most about a second after each refused write |
| `not_durable_rejections_total` | writes answered 503 `wal_not_durable`, each request once |
| `oversized_payloads_total` | payloads refused for their size |
| `retractions_failed_total` | retractions of refused writes that did not get to the disk, or not in time. The maintenance writes them later |
| `flush_intents_written_total`, `flush_intents_dropped_total` | files of a flush with an intent and without one, also when the store does not take the file afterwards. The replay stores entries as a whole without an intent, and does not count here |
| `row_checkpoints_written_total`, `row_checkpoints_dropped_total` | checkpoints that name parts of entries. The files of one flush share a checkpoint **[diff]**, so there are fewer than files |
| `recovery_total` | passes that ended without an error and replayed an entry or deleted a file. Go counts its pass at the start also with an error **[diff]** |
| `recovery_records_total` | rows that were put back into the buffer. Those of a flush that fails count again when they are replayed again **[diff]** |
| `flush_intents_adopted_total` | files found by their intent, so that their rows were not replayed, each once |
| `quarantined_files_total`, `damaged_entries_total` | files set aside; damaged entries in those that were set aside for nothing else |
| `quarantine_released_entries_total` | open entries of this process in files that were set aside |
| `repaired_length_entries_total` | entries read in spite of a damaged length, each time their file is read |
| `partial_row_recovery_pending` | 1 when the last pass left a file with an entry of which it replayed only some rows, because the others were stored |
| `records_preserved_total` | rows of flushes that a stopping server gave up and that the log has. It stops after the last answer to `/metrics`, so there it is always 0, and the last line of the server's log has the number. Rows of a flush that failed for another reason do not count |
| `dir_bytes`, `disk_free_bytes`, `disk_pressure`, `disk_pressure_rejections_total`, `disk_stat_errors_total` | see the disk gate. When `wal.disk_pressure_enabled` is false, only `dir_bytes` is kept |

`registered_floor_lag`, `held_files`, `parked_files`, `parked_bytes`, `coverage_lost_total` and `coverage_refused_total` belong to clusters and stay 0.

## 9. Slices

1. Format: write, read, checksums, torn tails, fixtures from Go. **Done.**
2. Writer with queue, sync modes, durable ack, rotation. **Done.**
3. Recovery with checkpoints, barriers and quarantine. **Done.**
4. Purge, maintenance and clean end; the server uses the log. **Done.**
5. Disk gate and reserve file. **Done.**
6. Metrics of the log. **Done.**
