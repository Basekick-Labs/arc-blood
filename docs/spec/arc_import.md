# Bulk imports

Reference: Go Arc at 047188b2. Paths are relative to that tree. So far the port has CSV, line protocol,
TLE and the statistics; Parquet files follow.
**[O]** observed against a binary built from that commit; **[R]** read in the source only.
`pkg/arc_import/golden_tests.blood` has recorded results of Go Arc's parsers; `golden/cases.py` and
`golden/golden_test.go` make that file.

## 1. Routes (internal/api/import.go)

| Route | Auth when enabled | Answer |
|---|---|---|
| `POST /api/v1/import/csv` | admin | section 2 |
| `POST /api/v1/import/lp` | admin | section 2a |
| `POST /api/v1/import/tle` | admin | section 2b |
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
| 18b | the database is being deleted | 503 `import rejected (database is being deleted): nothing was written; send it again in a moment`, `Retry-After: 1` |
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
- `ingest.import_write_concurrency = 0` is one import at a time, and each may add 256 MB to the buffer. Go Arc derives both from the memory limit.
- A chunk also ends at 32 MB of text. With such large rows, a time that can't be read wins over a later fault of the file more often.
- The name of the Iceberg warehouse is not reserved yet. Requests are not forwarded in a cluster.
- A number with underscores that is also out of range, such as `0x_1p2000000`, is named `invalid syntax` with an `epoch_*` format.
- A fractional time beyond the range of 64-bit microseconds is stored as the nearest end of it.
- TLE: a measurement whose name the storage cannot take beside a stored one is refused with 400 and the reason alone.
- A batch that the log refuses gets no `X-Arc-Ingest-Refused`. An import that is refused at its start has it, for the same reasons as other writes: `buffer_full`, `wal_disk`, `storage_disk`.
