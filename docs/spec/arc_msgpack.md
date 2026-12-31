# MessagePack ingestion

Reference: Go Arc at 047188b2. Paths are relative to that tree.
**[O]** observed against a binary built from that commit; **[R]** read in the source only.
Fixtures (request bytes, status, headers, body) come with the write route, in `testdata/msgpack/`: `write_1mb.json` and
`write_64mb.json` (same requests, `server.max_payload_size` 1MB and 64MB), `write_state.json`
(requests that depend on columns already stored), `spec.json`. Bodies over 4 KB are not inlined; `probe.py` rebuilds them.

## 1. Routes (internal/api/msgpack.go:196)

| Route | Auth when enabled | Answer |
|---|---|---|
| `POST /api/v1/write/msgpack` | token with write on anything; RBAC then checks each measurement | section 2 |
| `GET /api/v1/write/msgpack/stats` | any valid token | 200 `{"buffer":{...},"decoder":{...}}` |
| `GET /api/v1/write/msgpack/spec` | any valid token | 200, static 4066-byte body: serve `spec.json` as is |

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
| 4 | write-bytes budget full (off by default) | 503, `X-Arc-Ingest-Refused: write_bytes_in_flight`, `Retry-After: 1` **[R]** |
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
| 21 | visible wait requested | 204 with `X-Arc-Visible: true` **[O]**; 202 or 500, wait_visible.go:243 **[R]** |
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
| invalid UTF-8 in tag values or `h` | replaced | kept as sent **[R]** |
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
`float -1 overflows uint64`, `got ext type=5, wanted -1`). If the first value of such a map is nil, its entry is lost **[O]**.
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
- `tag_keys` marks tag columns for the file metadata only; strings in it are kept, others skipped.

**Row** (:439)
- `t`: the same units per row; absent or nil means receive time; negative and 0 are valid. Wrong type: `invalid timestamp type: string`.
- `fields` map required, or `f` array as `field_0`, `field_1`... Neither: `missing required field 'fields' or 'f'`. An `f` that is not an array gives a row with no fields, 204 **[O]**.
- Host tag: `h` string or integer (`host_5`); `h: ""` adds none; otherwise the row's own `host` tag; otherwise `unknown` **[O]**.
- Tags that are not strings are stored with Go `%v`: `5`, `1.5`, `true`, `<nil>`, `[1 b]`, `map[k:1]`, `1e+21` **[O]**. A timestamp prints in the server's time zone; the port will print UTC (deliberate difference).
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
| `ingest.decimal_columns`, `ingest.default_decimal_columns` | empty | any value turns the typed decoders off |
| `ingest.wait_visible_enabled` | false | `x-arc-wait: visible` |

Empty cells: refuse when `cells - filled + unused reservation > max(4*2^20, 8*filled)` (lp_typed.go:413),
counted over all measurements. 2200 rows with one distinct key each are refused; columnar has no such check.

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

## 10. Needed from other units

- **Line protocol / buffer (ssw1)**: the row builder with drops, budget and known-column check (`lpBuilder`); drop type; typed batch (`data`, `validity`, `tag columns`, `signature`); `write(db, records)` returning ok, points dropped, stopped, content refusal, or refusal; `known_columns(db)`, `has_decimal_columns()`, `admit_request(bytes)`, `stats()`, flush outcome for visible waits.
- **Server / auth**: body limit answer, security headers, write-anywhere middleware, per-measurement permission check, metrics.
- **ingest**: partial-write and refusal answers. **gocompat**: decompression, name checks, Go-style JSON and formatting. Admission budget: open.
- **Offered by this unit**: `value_end`, `shape` (also used by MQTT), `normalize_times`, `repair_strings` and raw-payload decode for WAL replay, `merge_sorted`.

## 11. Slices

1. Framing walker and header reader, with the fixtures' framing cases.
2. `/spec` (static) and `/stats`.
3. One uncompressed columnar map, typed, to 204, with database and measurement checks.
4. Generic value decoder with Go type names; columnar errors; column typing.
5. Arrays, batches, item drops, partial-write message.
6. Typed rows on the shared builder, then generic rows.
7. gzip and zstd.
8. Name filter and stored-type conflicts.
9. Raw WAL payloads and the replay helpers.
10. Sorted merge.
11. Admission budget, visible wait, cluster forwarding.

## 12. WAL replay and splitting (agreed with the wal and ingest units)

- `arc_msgpack` implements `wal.Replay { replay(entry) -> outcome }`. The entry has the database, payload, token and the row ranges already stored.
- Outcomes, each failure with a text for the log:
  - `Applied { rows }`.
  - `SkipEntry { why }`: the WAL goes on with the next entry. For a payload in neither form, a columnar entry the write refuses, and columns of different lengths when stored ranges must be left out.
  - `StopFile { why }`: the WAL reads nothing more from the file. For a row entry that is invalid or refused, and a stored range beyond the entry's rows, in either form.
- A row entry is validated whole before any of it is written.
- Stored ranges are half-open, sorted, neither overlapping nor adjacent, and count rows in payload order. Without any, call `write_replayed(database, measurement, batch, entry.token)`. With some, call it once per missing range, with `row_token(entry.token, from, to)` from `pkg/wal`.
- `tag_keys` of a columnar entry mark its tag columns again.
- A columnar payload over 100 MiB is split by row range into chunks of about 32 MiB before `wal.append`, every other key unchanged (internal/wal/wal.go:97). One that cannot be split is passed on whole, and the WAL refuses it by size.
