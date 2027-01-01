# MessagePack ingestion

Reference: Go Arc at 047188b2. Paths are relative to that tree.
**[O]** observed against a binary built from that commit; **[R]** read in the source only.
Recorded requests and answers are in `pkg/arc_msgpack/route_golden_tests.blood`, with `server.max_payload_size` at 1MB and 64MB;
`golden/route_probe.py` and `golden/route_golden.py` make that file. Bodies over 4 KB are not in it.

## 1. Routes (internal/api/msgpack.go:196)

| Route | Auth when enabled | Answer |
|---|---|---|
| `POST /api/v1/write/msgpack` | token with write on anything; RBAC then checks each measurement | section 2 |
| `GET /api/v1/write/msgpack/stats` | any valid token | 200 `{"buffer":{...},"decoder":{...}}` |
| `GET /api/v1/write/msgpack/spec` | any valid token | 200, static 4066-byte body: `spec_document.blood` holds it |

No token: 401 `{"error":"Authentication required","success":false}`. Bad token: 401
`{"error":"Invalid or expired token","success":false}` **[O]** (auth unit owns these).

Decoder stats: `error_rate` (errors/decoded, 0 when nothing decoded), `total_decoded`, `total_errors`,
`typed_decode_hits`, `typed_decode_misses`. Buffer stats come from the buffer's `GetStats` (arrow_writer.go:8628).

JSON rules for every body here **[O]**: keys sorted, `<` `>` `&` escaped as `\u003c` etc. (Go
`encoding/json`), whole floats without a fraction (`95`, not `95.0`), no trailing newline.

## 2. Write: checks in order (writeMsgPack, msgpack.go:203)

The first match answers. Nothing is written unless the row says so.

| # | Condition | Answer |
|---|---|---|
| 0 | body > `server.max_payload_size`, at the HTTP server | 413 `{"error":"Request Entity Too Large"}`, `Connection: close`, no security headers **[O]**. The handler's own check (:273) uses the same limit, so it is not reached |
| 1 | `x-arc-wait` present, not `visible` (any case, trimmed) | 400 `invalid x-arc-wait value: the only value is "visible"; nothing was written` **[O]** |
| 1b | `visible`, feature off / clustered | 403 / 400, text in wait_visible.go:134-141 (403 **[O]**) |
| 2 | cluster forwarding, standby forwarding | routing.go:581, 632, 673 **[R]** |
| 3 | empty body | 400 `Empty payload` **[O]** |
| 4 | write-bytes budget full (off by default; when it is on, an ended license and a full buffer answer here and not at 14) | 503, `X-Arc-Ingest-Refused: write_bytes_in_flight`, `Retry-After: 1` **[R]** |
| 5 | decompression fails | section 3 |
| 6 | decoded size does not fit the budget (compressed bodies only) | as 4 **[R]** |
| 7 | too many empty cells, typed rows (section 6) | 413, `ErrLPCellBudget` text **[O]** |
| 8 | decode error | 400 `Invalid MessagePack payload: <err>` **[O]** |
| 9 | bad `x-arc-database` | 400 `invalid database name: must start with a letter and contain only alphanumeric characters, underscores, or hyphens (max 64 characters)` **[O]** |
| 10 | database is the Iceberg warehouse directory | 400 `database name %q is reserved for the Iceberg warehouse` **[R]** |
| 11 | column-name filter and decoder drops leave no record | 400 partial write, without the "others were written" suffix **[O]** |
| 12 | bad measurement name: `^[a-zA-Z][a-zA-Z0-9_-]*$`, 1-128 bytes | 400 `invalid measurement name %q: must start with a letter and contain only alphanumeric characters, underscores, or hyphens` **[O]** |
| 13 | RBAC denies a measurement | 403 `access denied: no write permission for <db>.<m>` **[R]** |
| 14 | visible-wait slots full; fence; license; WAL disk; buffer full | 503, routing.go:700-745 **[R]** |
| 15 | write stopped after part was buffered | 500, partial_write.go:90 **[R]** |
| 16 | write refused for its content, nothing written | 400, the error text **[O]** |
| 17 | too many empty cells, generic rows | 413, same text as 7 **[O]** |
| 18 | buffer closing / schema churn | 503 `Write rejected (server shutting down): ` / `Write rejected (schema churn): ` + error **[R]** |
| 19 | any other write error | 500 `Failed to write records: ` + error **[R]** |
| 20 | some points dropped, the rest written | 400 partial write, suffix ` the other points were written` **[O]** |
| 21 | visible wait requested | 204 with `X-Arc-Visible: true`, 202 or 500 **[O]**, see [ingest.md](ingest.md), section 4b |
| 22 | success | 204, empty body **[O]** |

Every body is `{"error": ...}` except 15 and 21. Consequences worth a test:

- A malformed body with a bad database name gets the decode error (8 before 9); a bad database name wins over drops (9 before 11). **[O]**
- An empty array and `{"batch":[]}` are 204. **[O]**
- `Content-Type` and `Content-Encoding` are ignored. **[O]**
- Missing `x-arc-database` means `default`.

Metrics: on 20-22, requests +1, records + the written count, bytes + the decompressed size, plus the ingest
records/bytes/batches. On 15, records only, and ingest errors +1. On 17, 18 and 19: 18 and 19 count one ingest
error, 17 does not. Refusals and 400s before the write count nothing. "Records" is rows for typed or
generic rows, but **items** for columnar (one per columnar map, whatever its row count).

### Partial-write message (partial_write.go:56)

`partial write: N points dropped:` then up to 5 drops, each ` P in "m" column "c": reason;`, without the
column part if there is no column, and as ` P: reason;` if there is no measurement either. A sixth drop onward
becomes ` (and K more)` with no semicolon. `m` and `c` use Go `%q`; `c` is cut to 256 bytes at a rune boundary, with `…`.
Reasons: lp_typed.go:373, column_names.go (constants), `LPDropItem` (ingest/msgpack.go:120), or a content-refusal text.
Each request logs at most 10 drop lines at error level, then one summary line.

## 3. Compression (internal/api/tle.go:442, 510)

Chosen by magic bytes only: `1f 8b` (2 bytes) gzip, `28 b5 2f fd` (4 bytes) zstd, anything else raw.
The output cap is `server.max_payload_size`.

| Case | Answer **[O]** |
|---|---|
| gzip or zstd output over the cap | 413 `Payload too large: decompressed payload exceeds 1MB limit. Consider batching into smaller requests.` (zstd **[R]**) |
| zstd window over the cap, at most 32 MB, cap below 32 MB | 413 `Payload too large: the zstd frame's 2MB window exceeds the 1MB limit. Consider batching into smaller requests.` |
| zstd window over 32 MB | 400 `Invalid zstd compression: failed to decompress zstd: the frame's window is larger than 32 MB; compress with level 20 or lower, without --long` |
| other failures | 400 `Invalid gzip compression: <lib>` or `Invalid zstd compression: failed to decompress zstd: <lib>` |

Library texts seen: gzip `unexpected EOF`, `gzip: invalid header`, `gzip: invalid checksum`,
`flate: corrupt input before offset N`; zstd `unexpected EOF`, `CRC check failed`,
`invalid input: reserved block type encountered`, `reserved bit set on frame header`.

Several gzip members or zstd frames are concatenated. Trailing bytes are an error, zero padding after gzip
included. The window check comes first: with a 1MB cap, a tiny body that `zstd` compressed from a pipe
is a 413, because it declares a 2 MB window. An empty decompressed body is a decode error (8), not `Empty payload`.

`formatBytes` (msgpack.go:707): GB/MB/KB/B by powers of 1024, `%d` when exact, otherwise one decimal.

## 4. Choosing a decoder (ingest/msgpack.go:68)

1. **Typed columnar** (msgpack_typed.go:138): one columnar map, an array of them, or `{"batch":[...]}` of them.
2. **Typed rows** (msgpack_rows.go:36): the same three shapes with row maps.
3. **Generic** (ingest/msgpack.go:169): everything else. It alone produces decode errors.

All or nothing per payload: a columnar and a row item in one batch send the whole payload to generic **[O]**.
With any decimal column configured, 1 and 2 are off. The choice is visible in the stats and in the answers:

| Input | Typed rows | Generic rows |
|---|---|---|
| value that does not fit its column | that point is dropped, others written, 400 partial | the measurement's rows are all refused (400) **[O]** |
| field named `time` | dropped (partial) | dropped (partial); the message says others were written even if none were **[O]** |
| invalid UTF-8 in tag values or `h` | replaced | kept as sent **[R]**; the port replaces it here too |
| too many empty cells | refused at 7; neither hit nor miss counted | refused at 17 |

Generic is chosen when any of these appears. Typed columnar: missing, null or non-numeric `time`; a
bin, nested or ext value; mixed types; uint64 above MaxInt64 in an integer column; NaN, infinity or an
out-of-range float in an integer column; an empty column or one over 2^20 values; unequal lengths; a repeated
key; a key that is not a string; more than 256 `tag_keys`; an ignored key whose value holds an ext, a
non-string map key, or nesting over 32. Typed rows: float32; `f`; `t` that is not a positive integer; `h`
that is not a string, integer or nil; a tag that is not a string; a repeated key.

### Framing (msgpack_spans.go:48)

Before a generic decode, one walk over the first value refuses truncation, a declared length or count larger
than the bytes left, `0xc1`, and nesting over 64. All four give
`failed to unmarshal msgpack: truncated payload or a declared length past its end`. Limit **[O]**: 64 nested
one-element arrays around an integer pass, 65 do not. **Bytes after the first value are ignored**, for a
single map only: 204 for a valid map followed by garbage **[O]**. An array followed by more bytes goes to generic,
which also ignores them **[R]**.

### Generic value types

Go type names leak into messages, so the port must keep the wire width: fixint `int8`, `uint8..uint64`, `int8..int64`,
`float32`, `float64`, `string`, bin `[]uint8`, `bool`, nil `<nil>`, array `[]interface {}`, map
`map[string]interface {}`, ext -1 `time.Time`. A map is keyed by its first key's type: `{1:2}` is
`map[int8]interface {}` **[O]**. Later keys are converted to that type, and one that cannot be is refused by its
first byte (`msgpack: invalid code=c7 decoding int64`, `cannot decode fractional float 1.5 into int64`,
`float -1 overflows uint64`, `got ext type=5, wanted -1`). A first entry whose value is nil is left out.
Other ext ids: `msgpack: unknown ext id=N`, even under an ignored key **[O]**; id -128 gives
`interned string at index=N does not exist`, or `unsupported ext len=N decoding interned string`.
A nil key that Go cannot use gives `malformed payload: ` and a decoder text; the port's is `map key must not be nil`, so compare only the prefix.

## 5. Formats

**Dispatch** (ingest/msgpack.go:247): `batch` holding an array wins over everything; otherwise `columns`
holding a map means columnar; otherwise a row. A `batch` that is not an array is ignored **[O]**. Batches nest; nested
items are flattened. A repeated key keeps its last value **[O]**. In an array or batch, an item that fails to
decode is dropped as one point: `an item of the batch or array could not be decoded: <err>`, with `<err>` cut to 200
bytes, or `not a map (<type>)` **[O]**. At top level the same failure is a 400 for the request.

**Measurement** `m`: a string, or an integer n as `measurement_n`. Errors: `missing required field 'm'
(measurement)`, `invalid measurement type: float64`.

**Columnar** (:360)
- Column values that are not arrays are dropped silently. None left: `columnar format requires non-empty 'columns' dict`.
- Unequal lengths: `columnar format: array length mismatch (expected 1, got 2 for 'time')`. Which column is named depends on Go map order **[O]**: match the shape, not the values.
- No `time`, or an empty one: every row gets the same receive time.
- `time` unit comes from **element 0** and applies to every row: < 1e10 s, < 1e13 ms, < 1e16 us, else ns (divided by 1000). Mixed units give absurd times and a 204 **[O]**. Floats truncate. Out-of-range products wrap **[R]**.
- Time errors: `failed to normalize timestamps: invalid timestamp type in columnar format: <type>` (element 0) or `... invalid timestamp type at index N: <type>`.
- The port names the first column in byte order when several could be named.
- `tag_keys` marks tag columns for the file metadata only; strings in it are kept, others skipped.

**Row** (:439)
- `t`: the same units per row; absent or nil means receive time; negative and 0 are valid. Wrong type: `invalid timestamp type: string`.
- `fields` map required, or `f` array as `field_0`, `field_1`... Neither: `missing required field 'fields' or 'f'`. An `f` that is not an array gives a row with no fields, 204 **[O]**.
- Host tag: `h` string or integer (`host_5`); `h: ""` adds none; otherwise the row's own `host` tag; otherwise `unknown` **[O]**.
- Tags that are not strings are stored with Go `%v`: `5`, `1.5`, `true`, `<nil>`, `[1 b]`, `map[k:1]`, `1e+21` **[O]**. A timestamp prints in the server's time zone; the port prints UTC.
- A field named like a tag of **any** row of the measurement in the request is stored as `<name>_value`. Two keys of one row landing in one column drop the row.

**Column types**: the first non-null value decides.

| First value | Column | Later values |
|---|---|---|
| any integer | int64 | integers up to MaxInt64; finite in-range floats, truncated |
| float32/64 | float64 | any number |
| string | string | strings |
| bin | binary | bin |
| bool | bool | bools |
| all null | string, all null | |

A misfit is `column value cannot be stored: measurement "cpu": ` plus one of: `cannot convert T to int64 in
column 'c'`, `cannot convert T to float64 in column 'c'`, `unexpected type in string|bool|binary column 'c': T`,
`unsupported column type for 'c': T` (arrow_writer.go:4684) **[O]**.

**Strings**: invalid UTF-8 in values becomes U+FFFD, one per bad byte **[O]**.

**Names** (column_names_records.go:19): not UTF-8, containing NUL, `time` in another case, or differing
only in ASCII case from a column in the request or already stored. A columnar item is dropped whole, a row alone. An
empty name and names starting with `_` are accepted, and never stored **[O]**.

Names are checked before a field is renamed to `<name>_value`, so generic rows can still store two columns that differ only in
case (tag `A` with fields `A` and `a_value`). Go does the same **[O]**.

**Stored type conflicts** (column_kinds.go:117): string into a binary column or the reverse refuses the
**whole request** before anything is written, other measurements included **[O]**. A value misfit in one item only drops
that item. The check knows a column only once its first flush registered it, so it is best effort **[O]**.
Changing int to float or string is accepted **[O]**.

## 6. Limits and config

| Key | Default | Use |
|---|---|---|
| `server.max_payload_size` | `1GB` (0 or less: the default) | raw and decompressed cap |
| `ingest.max_write_bytes_in_flight` | `0` (off); `auto` = memory limit / 32, at least 1 MiB | shared admission budget |
| `ingest.write_admission_wait_ms` | 1000 | wait for that budget |
| `ingest.decimal_columns`, `ingest.default_decimal_columns` | empty | any value turns the typed decoders off, see `ingest.md`, section 5b |
| `ingest.wait_visible_enabled` | false | `x-arc-wait: visible` |

Empty cells: refuse when `cells - filled + unused reservation > max(4*2^20, 8*filled)` (lp_typed.go:413),
counted over all measurements. 2200 rows with one distinct key each are refused; columnar has no such check.

**What a file can hold** (the port only): more than 65,534 columns or 16 MiB of names in one batch, or a value over
32 MiB, is `column value cannot be stored: measurement "m": ` plus the text line protocol uses for the same limit,
and `in column 'c'` for a value. The write is refused and nothing of the item is stored. An item without rows is accepted.

**Floats in `time` and `t`** outside the int64 range become the nearest int64, NaN becomes 0. That is Go on arm64; on amd64 Go gives the lowest int64.

## 7. What the write hands to the WAL

- Columnar with a non-empty `time`: the client's own bytes, unmodified. For typed array and batch items, that item's bytes. For one map, the whole body, trailing bytes included **[R]**.
- Generated `time`, rows, and generic array or batch items: rows built from the decoded columns.
- So replay must redo time normalization and UTF-8 repair on raw entries (arrow_writer.go:2952). Both are idempotent for microseconds.
- Buffered size: `max(raw bytes, rows * columns * 8)` for typed columnar.

## 8. Sorted merge at flush (merge_sorted.go:19)

An optimization with the same result as merging the batches and then sorting. It applies with 2 or more
batches, `time` as the only sort key, equal column sets and types, and all rows in one hour. Order: nothing to do
if already sorted; under 4096 rows Go's unstable sort, so the order of equal times is unspecified; from 4096 a
stable radix sort. The port should use a stable sort throughout, and tests should not pin ties in Go.

## 9. Blood 0.0.28

Decompression, Go-style JSON and text come from `pkg/gocompat`. The wire decoder is this package's own instead of Blood's `msgpack`: messages name wire types (`int8`), and the framing limits must be Go Arc's. Names that clients send need `std.SecureMap`.

## 10. The port's reader (`pkg/arc_msgpack`)

A write is read in steps, and the handler asks for the memory of each step before it: `decode_body` (values), `Body.read` (items; a bad
body fails with `BadPayload`, 400), `Payload.check` (drops by name, plain rows as columns; `TooSparse`, 413). The handler then checks the
database, the name of every one of `Decoded.measurements` and then the permission for each, and calls `Decoded.parts`, which types the
columns. This keeps Go's order of answers: a bad name or a missing permission wins over a value that does not fit.

- `read_direct` goes first. It reads a body whose items are all columnar straight into typed columns, and leaves any other body, and every bad one, to the steps above. It has no answers of its own, so it can only be faster, not different.
- It takes what Go's typed columnar decoder takes, and also columns of over 1,048,576 values, binary columns and items without times. `Direct.typed` says which of the two it was, for `typed_decode_hits` and `typed_decode_misses`.
  One exception: a body with a value over 32 MiB (also after repair of its UTF-8), or with more than 256 `tag_keys`, goes to the steps above and counts as a miss, where Go may count a hit.
- Which of Go's two row readers takes a body is decided in `plain.blood`.
- `Parts.late` are rows left out while rows become columns. Go sorts them together with refused batches, after the drops of `Decoded`.
- Where Go's answer depends on map order, the port uses byte order: the column in a length or type error, the column of a clash, and the order in which measurements are written.

**Check against Go**: 666 requests in the tests, and 150,000 random requests in a separate run (rows, columnar items, nested batches, odd
types, timestamps over the whole range, damaged bytes). They match, apart from the differences listed in this document and requests whose answer in Go is random.
Of 451,400 bodies, half of them bodies for the typed columnar decoder with bytes changed, the port counts exactly those as typed that Go does, and
its two readers give the same for all 111,833 that `read_direct` takes.

**Memory limit.** A decoded value takes far more memory than its bytes in the body, so a write is refused when reading it
would take more than 512 MB (413), or when all writes being read would take more than 1 GB together (503 with `Retry-After: 1` and
`X-Arc-Ingest-Refused: write_bytes_in_flight`). Go has no such limit. `ingest.max_write_bytes_in_flight` ([ingest.md](ingest.md)) is a second one, which counts body bytes, waits, and is off
by default; the two have the same reason in the header and different texts. The estimates (`memory.blood`):

- `read_direct`: for each value 18, for a text or nil 36 more, for each byte of a text 2 (3 in texts of 1 KB and more), for each column 560. Then, for the checks of names, 8 for each byte of a name. A table of
  numbers takes about 16 bytes for each value, so its memory follows its size.
- Decoded values: for each byte of the body 2, for each value 72, for each map or array 512, for each nil 24 more, for a text 48 and 3 for each of its bytes more.
- Both: 12 more for each byte of a text that is not UTF-8, because repair makes it longer.
- Rows: 200 for each item, 400 for each value of `f`, 5 for each byte of the text that a tag value of another type becomes, 200 for each key of the widest row, and
  for the columns they make 25 for each cell (60 for text), 900 for each column and 1024 for each measurement.
- A compressed body is decompressed into rooms that grow up to an eighth of the limit (64 MB), each counted three times. A larger one gets the 413.

They were compared with the peak that the process really reached, less the body as received (which is not counted) and 3 MB for the process, for about 130
bodies, among them ones built to beat them: they were above that peak for each. A columnar body of 99 MB passes, with numbers or with short texts. The limit refuses, for
example, a columnar body with more than about 29 million numbers, about 200,000 rows in one request, one row with more than about 400,000 fields, or a compressed
body of more than 64 MB decompressed. One value of another type in a large columnar body sends all of it through decoded values, so with more than about
7 million values the answer is the 413 and not the 400 that names the column. Conformance cases stay far below it.

**Long names.** Answers quote at most the first 1,024 bytes of a measurement name, followed by `...`. Go quotes all of it, so that its answer can be five times the request.

**`x-arc-wait`** is compared with `visible` in ASCII letters only: Go also takes `viſible`, and drops Unicode spaces around it.

Open: the admission budget.

## 11. Slices

1. Framing walker and value decoder. Done.
2. Columnar items, rows, arrays, batches, drops, name filter, both row readers. Done, without a route.
3. The write route, `/spec` and `/stats`, with gzip and zstd. Done. Until later slices:
   - No name is reserved for the Iceberg warehouse. Metrics are not counted.
4. A reader from columnar bodies straight into typed columns, which also decides hits and misses as Go does. Done.
5. Replaying entries of the WAL. Done: `ReplayBuffer.ToBuffer` puts them into the buffer that all writes share. `ingest` writes the entries of all formats. The server does not open a log yet.
6. Stored spellings, and columns stored as text or bytes. Done: spellings are looked up only for valid names and for measurements that the caller may write, and all batches are checked before the first is written.
   A column with values of several types is refused for that first, so the other batches of the request are written, where Go refuses all of it if the first value changes the stored column. Conflicts with stored date and time types are open.
7. Sorted merge.
8. Admission budget, visible wait, cluster forwarding.

## 12. WAL replay

**Reading an entry** (`replay.blood`; Go: `DecodeLogical`, `ValidateWALRows`, `columnarFlushBatches`). An entry is an array of rows that name
their target, or a columnar item. It has rules of its own, because its rows were accepted once:

- Rows must all name the same measurement and database (`_measurement`, `_database`; without the first also `measurement` or `m`, and `database`). Otherwise the entry is refused whole, as in Go.
- Columns that are no arrays and tag keys that are no texts are ignored. Of a repeated name the last value counts. Names that are not UTF-8, or like `time` in another case, are left out with their column, with an error in the log. `tag_keys` mark the tag columns again.
- With `_arc_time_unit: "us"` the times are microseconds. This port writes it, so that a time of January 1970 is not taken for seconds; an entry of Go Arc never has it. It is not `time_unit`, because Go logs what a client sent, unknown keys included.
- Without it, the first time of a columnar entry decides the unit for all of it. In an entry of rows the first time of each `wal.recovery_batch_size` rows does, counted from row 0. The type of a column comes from the first value in the same rows that is not nil. A column with only nils is never refused for its type: where text or bytes are stored already, it gets that type. A column that is a decimal by the entry or by `ingest.decimal_columns` keeps fractions and large whole numbers, whichever comes first.

**Parts.** An entry goes to the buffer in parts:

- Rows: `wal.recovery_batch_size` rows each, as in Go, more when that would make over 1,000 parts of one length, and fewer when a part would have more than 2,097,152 cells. **[diff]** Go has neither limit.
- Columnar: whole as in Go, but in several parts when reading it at once would take more than about 256 MB. **[diff]** An entry with values of several types can then give parts with different types, where Go refuses it or makes one type of them.
- **[diff]** An entry is cut, read and converted as if none of its rows were stored; then the stored row ranges are left out. So a row has the same time and types in every pass, and is refused in every pass or in none, but for the rest of a part, see below. Two things are not fixed: rows that came without a time get the time of each replay, and the setting `wal.recovery_batch_size` decides the batches, so do not change it while a recovery is unfinished. If a part cannot be read as a whole, the rows of it that are left are read alone: then, and only then, their types come from what is left, and a column with whole numbers and floats is one of floats, whichever comes first. Such rows can be refused in a later pass although an earlier one took others of them. A part of which all rows are stored is not read.
- A batch enlarged because of the limit of 1,000 parts has one type for each column, so a small setting can refuse rows that it would take in more parts.
- Each part has a `row_token`, also when it is the only one: with a range the buffer settles each file on its own, and a crash between two files does not store rows twice. `entry.token` is used for all parts of a columnar entry without times, because that one is refused once some of its rows are stored.

More than 65,550 names in a row or in a columnar entry are refused before anything is built from them; a file holds 65,534 columns.

Peak memory of the server on Linux during the replay of one entry of about 100 MB, where an idle one peaks at 100 MB **[run]**: 310 to 350 MB for 5,500,000 rows of two numbers in columns, and 400 to 465 MB when ten of its rows are stored already, because the part is then copied without them. 365 to 395 MB for 6,900 rows with 1,000 columns, with or without stored rows.

**Outcomes** (`recovery.blood`). An entry is checked whole, with every part converted, before any of it is buffered. So a large entry is read twice.

| Case | Rows | Columnar |
|---|---|---|
| In neither form, cut off, names no measurement | `SkipEntry`; `StopFile` without a measurement | `SkipEntry` |
| Values, names or types that cannot be stored | `StopFile` | `SkipEntry` |
| Columns of different lengths, or no times while some rows are stored | - | `SkipEntry` |
| A stored range beyond the last row | `StopFile` | `StopFile` |
| The buffer refuses for now, nothing buffered yet or one token for all | `Later` | `Later` |
| The same after another part, each with its `row_token` | that part and the rest go to `Wal.flush_failed`, `Applied` | the same |
| The buffer refuses the content, nothing buffered yet or one token for all | `StopFile` | `SkipEntry` |
| The same after another part, each with its `row_token` | that part goes to `Wal.flush_failed`, the others are written, `Applied` | the same |

- `Applied.rows` is the number of rows that were not in `stored`, also those given to `flush_failed`.
- Go splits a replay in the same way, but stops the file or skips the entry at the first refused batch, after it has buffered the ones before. **[diff]**
- With one token for several parts, a refusal of a later part, passing or not, means that the earlier parts are stored twice when the entry is replayed again.
- The database and measurement are checked like a client's before they are used. A database name with U+FFFD, which stands for bytes that were not UTF-8, is refused. An empty one is `default`; for rows the name in the rows counts.

**Check against Go**: about 200,000 entries in each of three runs, half of them damaged, each whole, in batches, or with stored ranges. The rows, their types and the refusals were the same. Entries whose
first key in a map is no text are refused. `replay_golden_tests.blood` holds a selection, made by `golden/replay_golden_test.go`.
