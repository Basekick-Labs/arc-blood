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

- Identity: 32 hex digits (instance, sequence); an untracked entry uses the SHA-256 of its payload in hex. A partly stored entry is `arc:rows:v1:<identity>:<start>:<end>` (half-open). A flush about to write a file records `arc:intent:v1:<MessagePack {p,s,i}>`.

The checksum covers only the payload, so a damaged time goes unnoticed [C]. The intent is a MessagePack string whose bytes are not UTF-8 [O], so identities are compared as bytes.

Go and the port must read each other's files. `pkg/wal` has a test with a file written by Go: it reads what Go's reader reads, and writes the same bytes.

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

Differences from Go:

| Case | Go | Here |
|---|---|---|
| Name of a new file | not synced: after a power loss the file can be gone, with acknowledged entries | the directory is synced before the file is used, and so is each directory above it at the start |
| Entry refused because its sync or write failed | the retraction is waited for | the retraction waits up to 5 s for a place in the queue, not for its sync. One that finds no place is counted and logged: the entry can come back after a restart |
| The task of the writer is cancelled | not possible | the log closes, and what was accepted is still written |
| State "acknowledgements are failing", with a probe sync each second | tells MQTT to wait | comes with MQTT |

## 3. Reading [R]

A torn tail ends the file. A bad checksum skips the entry. An impossible length gets one repair attempt per file. An unknown version warns. Bad magic is an error.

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
- A pass waits up to 5 s for the intents in the queue. Otherwise it would store the rows of a flush again that failed after its file had arrived.
- A file that somebody removed is forgotten, with an error in the log: nothing can replay its rows.
- A pass that keeps a file is repeated by the next `recover_again`, also without a new failure.
- Entries are read one at a time. The checkpoints of all files are in memory during a pass, and so are the entries without a number.
- The order of the files is that of their names. A new file gets a later name than every `arc-*` file in the directory, also when the clock went back. Names with a time after 2200 do not count.

Differences from Go:

| Case | Go | Here |
|---|---|---|
| `wal.recovery_batch_size` | recovery splits a row entry into calls of so many rows | `Replay` gets the whole entry and splits it; the key belongs to its implementation |
| The buffer cannot take rows for now | a failed attempt; three of those set the file aside | the file is kept, and that is no attempt |
| Files younger than 5 s | left out by the maintenance | not needed: the list is made under the lock of the active file |
| The count of attempts cannot be read | the pass ends, and later files wait | the count starts again, with a warning |
| An intent of which one entry has a checkpoint | not asked | asked: if the file is there, all its rows are |
| A file cannot be read | an attempt in each pass | an attempt at most once a minute |
| Count of attempts after a replay without a fault | removed | the same |
| An intent for equal entries without a number | the file counts for all of them | not adopted when there are two or more, because the file can hold only one; they can be stored twice |
| A directory or a pipe named `*.wal` | read like a file | skipped |
| Payload of a columnar or a row entry fails | go on, or stop the file | `Replay` decides with `SkipEntry` or `StopFile` |

Compared with Go in both directions: Go recovers directories that this port left when it was killed, and this port recovers one that Go wrote, with checkpoints, row ranges, and equal entries without a number.

Observed: after `kill -9`, a restart replayed the one entry that was not yet stored and deleted the file; after SIGTERM the WAL was purged.

## 5. Maintenance (`main.go:1662-1870`) [R]

Every `recovery_interval_seconds`. After a flush failure the order is fixed: read the failure generation, rotate, flush all and wait, read active checkpoints, purge, recover (files at least 5 s old, except the one just rotated), adopt kept files, and clear the failure only for the generation read and only when nothing was kept.

## 6. Disk space [R]

- Reserve file `.arc-wal-reserve`, 64 MiB [O], given up at startup when less than 32 MiB is free.
- Gate, sampled every second: on below `max(512 MiB, 2 x max_size)`, at most 1/5 of the volume; off again at that plus `min(2 x max_size, 1/5)`; on for at least 5 s. While on, writes are refused with a retryable 503. Also on when `max_directory_mb` is exceeded. An error reading free space leaves the gate off.

## 7. Blood findings [O unless marked]

- `std.hash.crc32` matches Go's checksums on a file written by Go.
- A file opened with `CreateNew` has no append mode: after cutting a torn tail, the next write leaves a gap of zero bytes. Reopen with `Append`, or write at a tracked offset.
- On macOS `SyncMode.Ordered` is weaker than Go's fsync (about 0.8 ms against 4.9 ms for `Stable`). Use `Stable` for parity.
- The MessagePack decoder's default limits (64 MiB, 1,048,576 elements) are below the 100 MiB entry size, so set them [R].
- `std` has no free-space call; a small C shim around `statvfs` worked.

## 8. Interface

Declared in `pkg/wal/wal.blood`. The WAL stores payloads as bytes and depends on no other unit.

- **`Wal`**, called by ingest: `append`, `mark_flushed`, `flush_failed`, `retract`, `record_intent`, `pending`.
- **`Replay`**, implemented by `arc_msgpack`: decodes an entry and puts its rows back into the buffer.
- **`Flusher`**, implemented by ingest: `flush_all` and `adopt_intent`.

**Rows are live until their token is settled** with `mark_flushed`, `flush_failed` or `retract`; the exact rules are on the `Wal` service. They replace Go's failure generation:

- An entry is replayed only when it has failed rows and no live ones. So rows that are appended but not yet buffered are never replayed.
- A file is deleted only when all rows of all its entries are stored or retracted, whatever `flush_all` says. This also holds for entries of earlier processes, which are live once they are handed to `Replay`.
- Stored rows count as open until their checkpoint is on the disk. A checkpoint that fails is kept in the ledger, and `recover_again` writes it again; the rows are not replayed in the meantime.
- `Replay` can buffer an entry in several parts under the token of the whole entry. So during a replay that token proves nothing when it is reported as stored; the entry is stored when a complete flush has ended and no part has failed. A `row_token` counts at once.
- The number of rows of an entry from an earlier process is known after its first replay. Until then no checkpoint names the whole entry. A number that does not fit the entry keeps the file.
- Entries without a number can have equal content and so equal tokens, and one checkpoint frees all of them. So none is written before each of them was replayed and flushed: they fail together and are stored together, and recovery has to find all of them, in all files, before the first replay. After a crash they are all replayed again. Only versions before tracked entries wrote these.
- A replay that cannot work now, for example because the database is being deleted, answers `Later`. That is no failed attempt; three of those set the file aside.

**`pending(database)`** is what a crash at this moment could replay: entries that are not finished, checkpoints that are not on the disk, and each file of an earlier process that nobody has read, which counts for every database. A delete of a database stores what is buffered, checks once for 0, and gives up otherwise. It must not wait while it refuses rows, because failed rows are replayed into the database. Files that were set aside (`*.failed`) do not count.

**Rows can be stored twice** in these cases:

- Ingest settles whole entries at first. If one file of a flush is stored and another fails, or a crash comes before the checkpoint, the replay writes every stored file again. `row_token` is there to avoid that later. Until then a flush of several files records no intent, because an intent for one file would drop the rows of the others.
- A crash after a flush of one file and before its checkpoint, when its intent was not written.
- A storage write that was given up as failed arrives after all, after the replay has started.
- A durable append times out, the client sends the write again, and a crash comes before the retraction is on the disk.

Differences from Go:

| Case | Go | Here |
|---|---|---|
| Payload that is too large | split by the WAL | refused; the caller splits it at `max_payload(database)` |
| Read error in the middle of a file | logged, then tried again without end | ends the reading of that file |
| Database name in an entry that is not UTF-8 | kept as bytes | contains U+FFFD, so `Replay` has to refuse it |
| Entries with coverage (0x04) | written by clusters | read, never written |

## 9. Slices

1. Format: write, read, checksums, torn tails, fixtures from Go. **Done.**
2. Writer with queue, sync modes, durable ack, rotation. **Done.** Still missing: metrics, rotation on request (with recovery).
3. Recovery with checkpoints, barriers and quarantine.
4. Purge and maintenance, then disk gate and reserve.
