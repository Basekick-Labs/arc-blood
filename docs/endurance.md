# Runs of hours

`scripts/endurance.py` runs one server with everything on and checks every row at the end. Its head says what it does and when it fails. CI runs it for a minute, with data on disk and on S3. With `--cold` finished days also move to cold storage meanwhile; CI does that for two minutes, with the server that `scripts/build_moves_test.py` builds. No run of hours has done it yet. This page has the results of long runs. They show one machine and one load, and are no benchmark.

## 1 January 2027: 3 hours, data on S3

**Result: every row is right, and memory is not level yet, so the run failed.**

| | |
|---|---|
| Server | main at `665ce64d`, changed only so that queries may read `duckdb_memory()` |
| Store | SeaweedFS on the same machine |
| Machine | Apple M3 Max with 36 GiB, macOS, busy with other work |
| Settings | 4 DuckDB threads, `database.memory_limit` 300 MB, 1 GB for compaction, a license for the schedules |
| Load | about 2,200 rows/s in many small requests for 3 hours, then 3 minutes as fast as the clients could |

```
python3 scripts/endurance.py target/arc --s3 --minutes 180 --flood 3 --memory 300MB --compaction-memory 1GB --license FILE
```

**Rows.** 129.2 million were acknowledged, 104.9 million of them in the last 3 minutes. None was missing, there twice, or changed, in the store and for queries, also after a restart. The last of 12 backups has every row that was acknowledged before it began. Meanwhile there were 2,598 compactions, 267 deletes of rows and 180 databases that were made and dropped.

**Memory of the server process** before full speed, by half hour from the end of the first hour:

| Minutes | Median | Highest |
|---|---|---|
| 60 to 90 | 651 MB | 740 MB |
| 90 to 120 | 750 MB | 863 MB |
| 120 to 150 | 804 MB | 932 MB |
| 150 to 180 | 826 MB | 954 MB |

The growth slows down, but a run of 3 hours does not show that it ends. The highest value of the whole run was 1,042 MB.

- **DuckDB keeps its limit.** From minute 90 on, its two caches have about 220 MB together. In them the Parquet footers grow (70 MB at minute 90, 125 MB at minute 165), and the data of files makes room for them (150 MB, then 95 MB).
- Thread stacks, open files and threads did not grow.

**Connections.** At full speed the machine ran out of local ports: 16,261 connections were waiting to be forgotten (`TIME_WAIT`), because the server opens a new one for most requests to the store. In the minutes after it, 27 queries got a 503, probably for that reason, and two compaction cycles failed when they listed the files. They had not begun a job. The next cycles completed, after the restart that belongs to the run.

**Deletes that had to wait.** 20 requests to delete rows got a 503 with `Retry-After: 30`, for two deletes, and both worked later. Compaction keeps the files of an hour to itself until all its batches are done. That took about 55 and 80 seconds, for 11 and 16 batches of 30 small files. Each batch took 5 s, most likely because it waits until the write-ahead log is done with all rows accepted so far, which takes up to `ingest.max_buffer_age_ms`.

## 1 January 2027: 4 hours, data on a local disk

**Result: every row is right, but memory still grows, so the run failed.**

| | |
|---|---|
| Server | main at `6970c292`, changed only so that queries may read `duckdb_memory()` |
| Machine | Apple M3 Max with 36 GiB, macOS, busy with other work all the time (load average 21, at most 116) |
| Settings | 4 DuckDB threads, `database.memory_limit` and the one for compaction 1 GB, a license for the schedules |
| Load | about 2,200 rows/s in many small requests for 4 hours, then 3 minutes as fast as the clients could |

```
python3 scripts/endurance.py target/arc --minutes 240 --flood 3 --memory 1GB --compaction-memory 1GB --license FILE
```

**Rows.** 131.5 million were acknowledged, 99.2 million of them in the last 3 minutes. None was missing, there twice, or changed, in the files and for queries, also after a restart. The last backup has every row that was acknowledged before it began. A continuous query that copies 1.1 million rows lacks 20 of them: they were acknowledged after its run for their minute, and it does not look at a minute twice. Meanwhile there were 3,749 compactions, 354 deletes of rows, 240 databases that were made and dropped, 16 backups and about 28,000 queries without a limit on their number. The log had no warning or error that the script does not expect.

**What did not grow.** Open files (138 at most), threads (303 at most), the write-ahead log, spill files, and the directories of compaction jobs.

**Memory of the server process**, in the 4 hours before full speed:

| Hour | Median | Highest |
|---|---|---|
| 1 | 305 MB | 431 MB |
| 2 | 499 MB | 596 MB |
| 3 | 587 MB | 725 MB |
| 4 | 688 MB | 864 MB |

The 3 minutes at full speed took it to 1,354 MB, and a minute later it was at 688 MB again. A backup takes some 50 MB, and gives it back within 10 minutes.

What is known about the growth:

- **About half of it is DuckDB's cache of Parquet footers** (`parquet_metadata_cache`): 6.9 KB for each file that was read, and 29,000 of them near the end. The entries of files that are deleted stay. The cache counts against `database.memory_limit`, and gives up its oldest entries when that is reached, which a small program with DuckDB alone confirmed. This run did not get there.
- **The other half, 40 to 50 MB an hour, is not explained yet.** malloc holds this memory, but it is not in what malloc counts as allocated.
- Small objects that DuckDB keeps for buffers that are gone stopped growing at 29 MB.

So this run does not show that memory levels off.
