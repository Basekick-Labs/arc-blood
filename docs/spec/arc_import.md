# Bulk imports

Reference: Go Arc at 047188b2. Paths are relative to that tree. The port has all four formats and the
statistics.
**[O]** observed against a binary built from that commit; **[R]** read in the source only.
`pkg/arc_import/golden_tests.blood` has recorded results of Go Arc's parsers; `golden/cases.py` and
`golden/golden_test.go` make that file.

## 1. Routes (internal/api/import.go)

| Route | Auth when enabled | Answer |
|---|---|---|
| `POST /api/v1/import/csv` | admin | section 2 |
| `POST /api/v1/import/lp` | admin | section 2a |
| `POST /api/v1/import/tle` | admin | section 2b |
| `POST /api/v1/import/parquet` | admin | section 2c |
| `GET /api/v1/import/stats` | any valid token | 200 `{"stats":{"total_errors":n,"total_records":n,"total_requests":n},"status":"success"}` |

`total_requests` counts what reaches the handler, `total_errors` its refusals except the one for `x-arc-wait`,
and `total_records` the rows of imports that succeeded. Requests refused by authentication or for a
`Content-Encoding` are not counted. **[O]**

## 2. CSV: checks in order

The first match answers, as `{"error": ...}`. Nothing is written unless the row says so. **[O]** unless marked.

| # | Condition | Answer |
|---|---|---|
| 1 | (the server, before the token is checked) a `Content-Encoding` line other than `identity` | 415 `Content-Encoding is only accepted on write endpoints; send this request uncompressed` |
| 2 | `x-arc-wait` present | 400 `x-arc-wait is supported only on /api/v1/write/msgpack and /api/v1/write/line-protocol; nothing was written` |
| 3 | no `x-arc-database` and no `db` | 400 `database is required (set x-arc-database header or db query param)` |
| 4 | bad database name | 400, the text of the write endpoints |
| 5 | no `measurement` | 400 `measurement query parameter is required` |
| 6 | bad measurement name | 400, the text of the write endpoints |
| 7 | no write permission for it | 403 `access denied: no write permission for <db>.<m>` **[R]** |
| 8 | no form, no part `file` with a file name, or a broken form before it | 400 `no file uploaded: use multipart/form-data with field name 'file'` |
| 9 | the body is over `ingest.max_import_size` + 1 MiB | 413 `file exceeds maximum import size of <n> bytes (<size>)` |
| 9b | the license stops writes ([license.md](license.md)) | 503 `Write rejected: <why>`, `X-Arc-Ingest-Refused: license_grace`, `Retry-After: 300` |
| 10 | `delimiter` is not one character | 400 `delimiter must be a single character, got %q` |
| 11 | it is `"`, CR, LF, NUL or U+FFFD | 400 `failed to read CSV header: csv: invalid field or comment delimiter`; with `skip_rows`, `failed to skip rows: ...` |
| 12 | the file ends before or in the skipped rows, or has no header | 400 `file is empty` |
| 13 | it breaks off or is too large there | 400 `failed to skip rows: unexpected EOF` or `...: file exceeds maximum import size`; in the header 400 `failed to read CSV header: unexpected EOF` or 413 |
| 14 | header: no time column, a name twice, names that differ in case, a bad name | 400, import.go `validateImportHeader` |
| 15 | a time that is empty or can't be read | 400 `failed to parse time column %q: ...` with the row, counted from 1 after the header |
| 16 | the file is too large, or breaks off | 413 as 9, or 400 `failed to read uploaded file: unexpected EOF` |
| 17 | no rows | 400 `file contains no rows` |
| 18 | no write slot within `ingest.import_queue_timeout_ms` | 503 `import rejected (retry): import refused: every import write slot on this node stayed busy for ingest.import_queue_timeout_ms; nothing was written, retry`, `X-Arc-Ingest-Refused: import_queue`, `Retry-After: 5` **[R]** |
| 18b | the database is being deleted | 503 `import rejected (database is being deleted): nothing was written; send it again in a moment`, `Retry-After: 1`. While it is restored, or a restore is not finished: the reasons, texts and times of [ingest.md](ingest.md), "A closed database" |
| 18c | the buffer is full (`ingest.max_buffered_bytes`) | 503 `Write rejected (retry): <why>`, `X-Arc-Ingest-Refused: buffer_full`, `Retry-After: 5` **[R]** |
| 18d | the buffer is closing | 503 `import rejected (retry): <why>` |
| 19 | a write fails before any row is written | 400 for the content, else 503: `failed to ingest CSV data: <why>`; with `Retry-After: 5` when the log refuses it **[R]** |
| 20 | a write fails after that | 500 `import stopped after writing <n> rows; running the whole file again writes them again: <why>` with `rows_written`, `stopped_at_measurement` and `written_measurements`. The rows stay **[R]** |
| 21 | a flush with rows of this import failed, or the server stops while the import waits for the last one | 500 `failed to flush imported data; the rows were accepted and may still be stored, check before running the file again: <why>` **[R]** |
| 22 | success | 200 `{"result":{"columns","database","duration_ms","measurement","partitions_created","rows_imported","time_range_max","time_range_min"},"status":"ok"}`, keys in Go's struct order |

Rows are checked in chunks of 100,000, fewer for wide files (1,000,000 cells): 15 in an earlier chunk wins over 16.

## 2a. Line protocol

1 to 4 and 8 of section 2 are the same. Then, all with 400 unless marked **[O]**:

| # | Condition | Answer |
|---|---|---|
| 5 | bad `measurement`, which is optional: only its lines are taken | the text of the write endpoints |
| 6 | `precision` is not `ns` (default), `us`, `ms` or `s`; before 8 | the text of the write endpoints |
| 9 | the file starts like gzip and its header is bad | `failed to decompress gzip file: <why>` |
| 10 | a line that is a point: a tag or field named `time`; `_measurement` or `_database`; two keys for one column; a bad measurement name; a name that can't be stored; names that differ in case, also from a stored column; a value that does not fit the type | import_lp_chunked.go `scanLPImport` |
| 11 | a line of 64 MiB or more | `a line is longer than 67108864 bytes` |
| 12 | the file, or what it unpacks to, is over `ingest.max_import_size` | 413 as in section 2 |
| 13 | it breaks off, or its gzip data is damaged | `failed to read the uploaded file: <why>` |
| 14 | no bytes; no point; no point of `measurement` | `file is empty`; `no valid line protocol records found in file`; `no records found for measurement %q` |
| 15 | no write permission for a measurement of the file, the first one | 403 as in section 2 |
| 15b | text for a column that is stored as binary, or a measurement that is stored in another spelling | the text of the write endpoints |
| 16 | 9b, then 18 to 18d of section 2 | the same |
| 17 | the columns of a piece differ so much that it would be mostly empty | 413, the text of the write endpoints |
| 18 | a write fails before any row is written | 400 `<why>` for the content; 503 `Write rejected (retry): <why>` when the log refuses it; else 503 `import rejected (retry): <why>` **[R]** |
| 19 | 20 and 21 of section 2, also for 17 once rows are written | the same |
| 20 | success | 200 `{"result":{"database","measurements","rows_imported","precision","duration_ms"},"status":"ok"}`, the measurements in the order of their first write |

The file is checked in pieces of about 4 MiB that end with a line: 10 in an earlier piece wins over 11 to 13.
A line that is no point is skipped, as in a write. The first value of a column in the file decides its type;
integers fit into a float column, and floats lose their fraction in an integer column.

## 2b. TLE

The format and its warnings are in arc_tle.md. 1 to 4 and 8 of section 2 are the same. Then **[O]**:

| # | Condition | Answer |
|---|---|---|
| 5 | the file is over `ingest.max_import_size`, or breaks off | 413 as in section 2; 400 `failed to read uploaded file: unexpected EOF` |
| 6 | a gzip file unpacks to more than the smaller of `ingest.max_import_size` and `server.max_payload_size` | 413 `the TLE file decompresses past <n> bytes (<size>), the smaller of ingest.max_import_size and server.max_payload_size` |
| 7 | its gzip data is damaged | 400 `failed to decompress gzip file: <why>` |
| 8 | no bytes | 400 `file is empty` |
| 9 | bad `x-arc-measurement` (`satellite_tle` without the header) | 400, the text of the write endpoints |
| 10 | no satellite | 400 `no valid TLE records found in file`, with ` (warnings: [<w1> <w2> ...])` if there are any |
| 11 | no write permission | 403 as in section 2 |
| 12 | 9b, then 18b to 18d of section 2; a TLE import does not wait for a write slot | the same |
| 13 | a write fails before any row is written | 400 `<why>` for the content; 503 as 18 of section 2a when the database is being deleted or the log refuses it; else 500 `failed to ingest measurement "<m>": <why>` **[R]** |
| 14 | 21 of section 2 | the same |
| 15 | success | 200 `{"result":{"database","measurement","satellite_count","rows_imported","parse_warnings","duration_ms"},"status":"ok"}`; `parse_warnings` only if there are any |

The file is parsed as a whole before anything is written, and all its rows are one write: it is accepted or refused as a whole.

## 2c. Parquet

1 to 9b of section 2 are the same, with row 2b between 2 and 3. Then **[O]**:

| # | Condition | Answer |
|---|---|---|
| 2b | `types` is not empty, `legacy` or `native` | 400 `invalid types %q (want native or legacy)` |
| 2c | `types=native` with `query.stable_schema` off | 409 `native column types are unavailable: types=native needs the field schema registry (query.stable_schema)` |
| 2d | `types=native` with tiered storage | 409 `native column types are unavailable: types=native is not available with tiered storage in this release` |
| 5 | the file is over `ingest.max_import_size`, or breaks off | 413 as in section 2; 400 `failed to read uploaded file: unexpected EOF` |
| 6 | no bytes | 400 `file is empty` |
| 7 | the database is being deleted, or the buffer takes no imports now: 18b to 18d of section 2, before the work of reading | the same |
| 7b | as many Parquet files are read as may be at once, or an import before this one waits to read alone, for longer than `ingest.import_queue_timeout_ms` | 503 `import rejected (retry): other Parquet imports kept the reader busy for ingest.import_queue_timeout_ms; nothing was written, retry`, `X-Arc-Ingest-Refused: import_queue`, `Retry-After: 5` |
| 7c | the upload can't be written to the disk, or DuckDB does not start | 503 `import rejected (retry): cannot write the temporary file: <why>; nothing was imported`, or `...: the reader of Parquet files cannot be started; nothing was written` |
| 8 | it does not end with a Parquet footer that can be read | 422 `failed to read parquet file: <why>` |
| 9 | the names of its columns | 14 of section 2 |
| 10 | a column that is stored as DATE or as a timestamp, and has another type in the file | 400 `column %q is stored as <type> in measurement %q; the file holds it as <type>, which the column cannot take` |
| 11 | its `geo` metadata names a column of bytes with another encoding than WKB, in any letter case | 422 `parquet column %q is a GeoParquet geometry with encoding %q; only WKB is supported` |
| 12 | a time that is NULL, not finite, not in a readable form or out of range; a DATE that is out of range | 400 `failed to parse time column %q: in the <n> rows from row <k> (row numbers below count from there): <why>`; for a DATE `column %q cannot be imported: ...` |
| 13 | no rows | 400 `file contains no rows` |
| 14 | a column of a type that is not stored | 422 `unsupported parquet column %q: unsupported arrow type <type>` |
| 14b | `types=native`: new DATE and TIMESTAMP columns cannot be declared | 409 or 503, see `ingest.md`, section 5a |
| 15 | the data can't be read | 422 `failed to read parquet table: <why>` |
| 16 | 18 to 18d of section 2 | the same |
| 17 | a write fails, or a flush | 19 to 21 of section 2, with `failed to ingest parquet data: <why>` |
| 18 | success | 22 of section 2 |

A row is named by its batch and its place in that batch. A batch has 100,000 rows, or fewer in a wide file: 2,000,000 cells.

What a column is stored as. The type comes from the schema of the file; of the Arrow schema that some writers add only its presence counts.

| In the file | Stored as | Value |
|---|---|---|
| signed and unsigned integers of 8 to 64 bits | BIGINT | the number; an unsigned one above 2^63-1 is refused, 400 |
| FLOAT, DOUBLE | DOUBLE | the number, also NaN and the infinities |
| DECIMAL with up to 38 digits | DOUBLE | the nearest double |
| BOOLEAN | BOOLEAN | |
| text, ENUM | VARCHAR | the text; it must be valid UTF-8, else 422 |
| UUID | VARCHAR | `01234567-89ab-cdef-fedc-ba9876543210` |
| DATE | BIGINT; DATE with `types=native` | microseconds since 1970 at midnight UTC; the date |
| timestamps in ms, us or ns, and INT96, with or without a zone | BIGINT; TIMESTAMP with `types=native` | microseconds since 1970; nanoseconds are cut toward 1970 |
| bytes of fixed or any length, JSON, BSON, INTERVAL | BLOB or VARCHAR | see below |
| GEOMETRY, GEOGRAPHY | BLOB | little-endian WKB |
| lists, maps, structs, repeated columns, TIME, half floats, DECIMAL with more digits, the NULL type | | refused, 14 |

- A DATE or timestamp goes into a column that is stored as DATE or as a timestamp with the type of that column, also without `types=native`. A timestamp for a DATE column must be midnight UTC, else 400 as in row 12.
- Large text, text with a dictionary, and durations are stored like the plain types that the file holds them as: VARCHAR, and the whole number.
- Bytes are stored as BLOB if a writer that marks its text wrote the file (by `created_by`: `parquet-cpp-arrow`, `parquet-go` or DuckDB; or the file has an Arrow schema), if the column is already stored as BLOB, if `geo` names it, or if one value of the file is not valid UTF-8. Otherwise they are text.
- `geo` metadata that is no JSON, or has a value of the wrong type for a column, counts as none.
- The time column can be any integer but INT8, UINT8 and UINT16, a float, text, bytes, a DATE or a timestamp. `time_format` is for numbers and text, as with CSV. An unknown one counts as none for integers, and as `epoch_us` for floats.

## 3. A CSV file

- The parameters are `time_column` (`time`), `time_format`, `delimiter` (`,`) and `skip_rows` (0, also for anything but a
  whole number). An empty value is the default.
- Quotes are read leniently (`LazyQuotes`), empty lines are skipped, missing cells are empty and further ones are ignored.
  A byte order mark before the first name is dropped.
- A column is Int64, Double, Boolean or text, whichever fits every value of the file; an empty cell is NULL, but `""` in a
  text column. A column without values is text.
- `time_format`: `epoch_s`, `epoch_ms`, `epoch_us`, `epoch_ns`; empty means to tell from each value. The time column is
  stored as `time`, and `columns` in the answer names it so.
- `partitions_created` is the number of hours that have rows.

## 4. How the port does it

The file is read twice, so a refused file has written nothing. A pass holds a chunk of rows at a time: up to 1,000,000
cells or about 32 MB of text. The second pass collects them until they take about 128 MB, sorts them into hours and writes
each hour in batches of at most 1,000,000 cells, with the columns in the order of their names. A write refused by schema
churn is tried again five times.

So an import holds the uploaded body, the rows of a window and one batch made from them. What it wrote waits in the
buffer of `ingest`, where all imports together may add 256 MB each: above that an import waits up to two minutes for the
store. A flush that loses rows of this import ends it with row 20 or 21, whenever it happens; one of other writers does not.

A delete of the database waits until the import has ended, and an import that comes later is refused.
When the server stops, an import ends at its next step, also while it waits for the store: 503 before a row is written,
the answer of row 20 after, and that of row 21 once all rows are written and it waits for their files.

A TLE import holds the upload, what it unpacks to, the satellites and the batch made from them.

A Parquet file is read by DuckDB, in a process of its own for each import: `arc read-parquet`, the server's own program, which the server starts and ends. A damaged file can
end that process, and not the server. This keeps a crash apart. It is no wall against a program that someone else controls: the process has the user and the rights of the server. Where the system ends all processes of a container
when one of them runs out of memory, as Kubernetes does with cgroup v2, a reader that takes too much still ends the server. **[diff]** CSV, line protocol and TLE don't go through DuckDB and are read in the server.

- DuckDB has one thread there, no network, no extensions, no access to files but those of this import, and a locked configuration. One thread also when `database.thread_count`
  or the license allows only one for queries.
- Its memory comes out of `database.memory_limit`: a quarter of it, at most 512 MB, and queries get the rest from the start. Without that setting it is a tenth of
  the memory of the machine or container, at most 512 MB, also where queries get less than DuckDB's default (query.md). The log names both values at the start, how many readers there may be, and what each may use.
- As many files are read at once as imports may write at once (`ingest.import_write_concurrency`), but no more than there are 128 MB for each, and at least one. Each gets an
  equal part of the memory, whether the others run or not, so all of them together never get more than it. With the default of one import at a time it has all of it.
- A file that needs more than its part is read again alone, with all of the memory, as long as none of its rows is written. So it is refused for its size (413) only when it would
  be refused as the only one. That is so when DuckDB says that its memory is used up, or when 45 MB, 0.12 MB for each column and 4.5 times the largest text of 2,048 rows are more
  than its part: the process holds that beside what DuckDB counts.
- Who comes first is served first, for a reader and then for the turn to write. An import that waits to read alone lets the readers before it end, and nobody behind it starts. Each wait ends
  after `ingest.import_queue_timeout_ms` with the 503 of row 7b or 18 and nothing written, also for a large file whose predecessors take longer. Until then the client sees an open request.
  A wait also ends when the client closes the connection, or only its sending side, with a 503 and `Retry-After: 1`: who sends the file again would have its rows twice. **[diff]**
- What the import has read and not written yet is outside of this memory, as with CSV.
- **Uploads that wait outside. [diff]** All large uploads together may take an eighth of the memory of the machine or container, 64 MB at least and 1 GB at most; the log names it at the start as `large_uploads_at_once_bytes`. An upload above 1 MB that has
  no room beside the others is not read until it has (server.md, section 6a). It waits for at most `ingest.import_queue_timeout_ms` plus `server.read_timeout`, 60 s by default, because the upload before it has to arrive first; twice the former when the latter is 0. Then
  it gets a 503 with `X-Arc-Ingest-Refused: import_queue` and `Retry-After: 5`, and nothing is written. The wait for the turn to import comes after that, with its own limit, so the two together are longer than the 30 s of Go Arc: up to 60 s until the upload is read, and 30 s for each wait after it. Clients and proxies with a limit
  of 60 s may give up first. Send a `Content-Length`: without one, as with `curl -T -` or behind a proxy that drops it, an upload takes the room of the largest allowed, and may hold up all others for as long as it takes.
- A Parquet upload gives its room back once the file is on the disk for its reader, when it is read alone. CSV, line protocol and TLE hold it until the import ends.
- Where `server.read_timeout` was raised for slow lines, large uploads that came in side by side may come one after the other now, and some get the 503.
- Each import has a directory `<database.temp_directory>/import/<random>`, mode 0700, with the upload, mode 0600, and what DuckDB puts on the disk. It is removed when the import
  ends. What a killed server left there is removed at the next start, once it is a minute old. A server holds a lock on `.reader.lock` in each directory that it uses, so another one with the same temporary directory leaves it alone.
- The process inherits standard input, output and error, and nothing else of the server: no socket, no database, no log, no file of the storage. Of the environment it gets only
  `LD_LIBRARY_PATH`, `MALLOC_ARENA_MAX` and `GLIBC_TUNABLES`.
- On Linux it sets its `oom_score_adj` to 1000, so that the system ends it before the server when memory runs out. The import gets 503 and can be sent again.
- It leaves no core file when it crashes, which would hold what the client sent.
- When the server ends in any way, the process ends too: it sees the end of its standard input. SIGTERM, SIGINT, SIGHUP and SIGQUIT do nothing to it, because a service manager may send them to all processes, and an import that is under way still comes to its end. A server that stops, or an import that is broken off, kills it.
- How it ends decides the answer. `<what>` is `failed to read parquet file` or `failed to read parquet table`:

  | The process | Answer |
  |---|---|
  | ends by SIGSEGV, SIGBUS, SIGABRT, SIGILL, SIGFPE or SIGTRAP, also when it aborts itself for want of memory or threads | 422 `<what>: the reader crashed while it read the file, which may be damaged` |
  | DuckDB says it had an internal error | 422 `<what>: the file is damaged` |
  | gives nothing, or takes no request, for five minutes while the import waits for it, and one second more for each megabyte of the upload | 422 `<what>: reading it does not get on for <n> seconds`; it is killed |
  | ends by another signal: from outside, or for want of memory | 503 `import rejected (retry): <what>: the reader of Parquet files was ended from outside, or for want of memory`, `Retry-After: 1` |
  | ends before DuckDB is open there, in any way | 503 as in row 7c |
  | ends with an exit code and without a complete answer, or gives something that is no answer | 500 `<what>: the reader of Parquet files failed`, or `... gave no valid answer` |
  | DuckDB finds no room on the disk | 503 `import rejected (retry): <what>: no space left in database.temp_directory`, `Retry-After: 5` |

  The log names the signal or the exit code each time, with the last known lines of its standard error, without numbers and without what stands in quotes. An error of Blood's own code ends the
  process with exit code 101, so it is a 500. Only when that code uses up its stack it is a SIGSEGV, which nobody can tell from a damaged file.
- The time without an answer starts again with each piece that arrives, and the time that the import needs for its own work does not count. So the size of a file doesn't matter where rows arrive. Only
  the check of text values and the first answer of a statement come after work on the whole file or a row group. The first pass as a whole may take an hour.
- The first pass decodes every column, so that damage anywhere in the file is found before a row is written. It takes the values only of
  the columns that can hold something to refuse: the time, dates, large unsigned integers, nanoseconds with a zone, decimals, and bytes
  that are text or not. Of other text it takes the lengths, and no more than 2,048 rows of text can be read at once: the limits of
  section 5 are checked for each chunk. Before it, a query looks at the lengths of the texts whose values it takes, if there are any.
  Go Arc's first pass reads only the columns that it looks at, so a file with damage in another one is imported in part there. **[diff]**
- When a file has several faults, the one in the first chunk of rows is told, about: text that is too large comes before other faults of its chunk, and
  damage before the faults of up to two chunks in front of it. Large text among the texts whose values are taken comes before all.
- The answers come over the pipe as frames of bytes. The import checks every length and offset in them before it uses one. An answer is complete only with its last
  frame, which says how many chunks and rows there were. Without it, or with other numbers, the import fails.
- While a chunk is checked or written, DuckDB makes the next ones. So its thread and that of the import work at the same time. The rows stay in order, and
  DuckDB holds up to two chunks beside the one in work. A chunk has at most 2,048 rows, and ends with its row group.
- The number of rows in each pass must be the number in the footer.
- Statements have only the path that the port made and the positions of the columns, no name from the file.

**Known limit, memory of the process.** The rows that an import has read count against its window of 128 MB, and those that wait in the
buffer against 256 MB for each import, or `ingest.max_buffered_bytes`; both with about what they take in memory. Beside them there are the
upload, DuckDB's share in its own process, one batch, the files that are being written, and what the C library keeps, so there is no fixed limit for the
process. Measured on Linux with glibc and 6 processors, with a Parquet file of 45 MB, 300,000 rows and 300 text columns, the highest
resident size of the server in three runs each:

| Memory | glibc's default | As it is |
|---|---|---|
| 2 GB | the system ends the server | 1.1 to 1.3 GB |
| 4 GB | not measured | 1.5 to 2.0 GB |
| 10 GB | 3.2 GB | not measured with the rule below |

glibc keeps up to eight heaps for each processor, and memory that is free in one of them is of no use to a thread with another. The server
lets it keep four for each processor, with less than 8 GB of memory at most one for each GB, and at least two. A quota of the control group counts like fewer processors. The memory is that of the
machine, or the limit of the control group or of one above it when that is lower. `MALLOC_ARENA_MAX` or `GLIBC_TUNABLES` with a number goes
before that. The log says at the start what was chosen and why: `Heaps of the C library`, where `limit` 0 is none of ours.

Measured on 4 processors and 16 GB (a runner of GitHub's with nothing else to do). Small queries from 64 clients at once, the mean of four runs in changing order, and the peak of the memory
in MB while 8 connections write with the log off and at most 100 MB wait ([ingest.md](ingest.md)), two runs each:

| Heaps | Queries per second | MessagePack | Line protocol |
|---|---|---|---|
| 4 | 1020 | 309, 312 | 252, 251 |
| 8 | 1066 | 350, 338 | 291, 298 |
| 16 | 1091 | 377, 378 | 343, 344 |
| 32, glibc's default | 1101 | not measured | not measured |

The speed of the writes does not depend on it. Giving free memory back once a second instead (`malloc_trim`) stops the server for 15 to 50 ms each time, and helps less. That was during
writes, with glibc's own number of heaps.

**After large imports** it is different: nearly all that the server keeps then is free. After five imports of a Parquet file of 12 MB, 300,000 rows
and 300 text columns it had 2.5 GB, of which 0.2 GB were in use. So on Linux with glibc the server calls `malloc_trim` 2 seconds after
the last import of an upload of 1 MB or more, and every 10 seconds while such imports run. The log has a line of level debug for each call. A
call takes up to 235 ms and goes from heap to heap, so a write waits only for its own. Writes beside five imports of each of three files, on 4 processors, two runs:

| Writes | Around a call: 99 %, most | At other times: 99 %, most |
|---|---|---|
| 50 rows of line protocol | 3 to 6 ms, 95 ms | 3 to 5 ms, 287 ms |
| 5,000 rows of MessagePack | 10 to 62 ms, 92 ms | 7 to 20 ms, 267 ms |

Not in the table: in one of the runs, beside a Parquet file of 313 MB, some writes of both kinds took one second, around a call and at other times. The other run had
none. The cause is open.
On macOS nothing is given back, and the process stays at its highest size.

Three clients that upload 313 MB of Parquet, 275 MB of CSV and the 12 MB file in turn, one import at a time, 60 seconds in a container of 8 GB,
three runs each: the peak went from 4.7 to 5.4 GB before to 3.0 to 3.5 GB, with 18 or 19 imports in both. About half of that comes from two other things: the
buffer of an upload grows to its size in a few steps and leaves less behind, and the body of a Parquet upload is dropped when its reader has
the file. It stays while the reader shares the memory with others, since the file may have to be read again alone.

With 1 GB of memory imports get 102 MB for DuckDB; a file that needs more is answered with 413.

A line protocol file is read in the same two passes. A gzip file is unpacked piece by piece in both, so its content is never
in memory as a whole. The first pass keeps the measurements and columns of the file, not its rows, and refuses
more than 4,000,000 of them. It looks up what is stored for each measurement, so it also refuses text for a column that
holds binary values, and a spelling of a measurement that the storage cannot take.

## 5. Differences from Go Arc

- Line protocol: what a stored column or measurement cannot take is refused with 400 before anything is written, also when it is not the first measurement of the file.
- Line protocol: a file with more than 4,000,000 measurements and columns is refused with 400.
- Line protocol: a value larger than 32 MB, and a measurement with more than 65,534 columns or 16 MB of names, are refused with 400 before anything is written.
- Damaged gzip data is `flate: corrupt input`, without the offset. When fewer than ten bytes follow the last member, the text can be `gzip: invalid header`. Zeros between two members, and a later member whose header names a long file, are accepted; with many zeros behind the last member a file can be too large (413) before its data is found to be damaged.
- Every line must be shorter than 64 MiB, also the last one and one that ends with a newline.
- A cell that is not valid UTF-8 or larger than 32 MB is refused: 400 `failed to ingest CSV data: column %q has a value that is not valid UTF-8 at row <n>`, or `... a value larger than 32MB ...`.
- A file with more than 65,535 columns, or with more than 16 MB of names, is refused with 400 before anything is written.
- A form part with `Content-Transfer-Encoding: quoted-printable` counts as no file.
- `ingest.import_write_concurrency = 0` is one import at a time, which the start says in the line `Bulk import write slots configured`, and each may add 256 MB to the buffer. Go Arc derives both from the memory limit.
- A chunk also ends at 32 MB of text. With such large rows, a time that can't be read wins over a later fault of the file more often.
- The name of the Iceberg warehouse is not reserved yet. Requests are not forwarded in a cluster.
- A number with underscores that is also out of range, such as `0x_1p2000000`, is named `invalid syntax` with an `epoch_*` format.
- A fractional time beyond the range of 64-bit microseconds is stored as the nearest end of it.
- TLE: a measurement whose name the storage cannot take beside a stored one is refused with 400 and the reason alone.
- A batch that the log refuses gets no `X-Arc-Ingest-Refused`. An import that is refused at its start has it, for the same reasons as other writes: `buffer_full`, `wal_disk`, `storage_disk`.
- Parquet: these are refused before a row is written: a value larger than 32 MB (400); up to 2,048 rows in a row that hold more than 128 MB, or than an import may use if that is less, but at least 32 MB (413), where a number counts 8 bytes and a UUID 36; a footer over 32 MB, or more than 200,000 column chunks (413); a page, a dictionary or a number of columns that needs more memory than an import may use (413, only when it is so alone with all of the memory); more than an hour for one reading (413).
- Parquet: unsigned integers above 2^63-1 (400), and timestamps that microseconds can't hold (422, or 400 for nanoseconds with a zone), are refused, and so is text that is not valid UTF-8 (422).
- Parquet: large text, text with a dictionary and durations are accepted. Nested types are named without what they hold: `list`, `map`, `struct`.
- **Decimals**: `ingest.decimal_columns` counts for every format, and so does a column that is stored as DECIMAL without a setting. Every value is checked before the first row is written.

  | Format | With the setting | A value that does not fit |
  |---|---|---|
  | Parquet | as in Go **[O]**: a decimal of the file keeps every digit, other numbers and texts are rounded as in a write | 400, with Go's text |
  | line protocol | as in Go **[O]**; numbers and texts can be mixed | 500, with Go's text and the value; nothing is written, also when other measurements come first **[diff]** |
  | CSV | decimals, read from the text of the cell; an empty cell is NULL **[diff]** | 400 with the row **[diff]** |
  | TLE | decimals **[diff]** | 400 **[diff]** |

  The types are asked before the first row is written. When the stored type of a column changes after that, the import can stop part-way.

  Go applies the setting to Parquet and line protocol, and does not look at the stored type of a column without a setting. **[diff]** Parquet text with a dictionary and durations are taken here for a decimal column too. **[diff]**
- Integers of a CSV or line protocol file go to a DATE or TIMESTAMP column as in a write, see `ingest.md`, section 5a. What a stored column cannot take is found before the first row is written, also when a line protocol file has several measurements. **[diff]**
- Parquet: what a damaged file is told is DuckDB's text, or `the file is damaged`; status and the text before it are Go Arc's. If several columns have a wrong `geo` encoding, the first in the file is told.
