# Two-line elements

Reference: Go Arc at 047188b2: internal/ingest/tle.go and internal/api/tle.go. The import of a file is in
arc_import.md, section 2b. **[O]** observed against a binary built from that commit; **[R]** read only.
`pkg/arc_tle/golden_tests.blood` has what Go Arc reads from 216 files; `golden/golden_test.go` makes it.

## 1. Routes

| Route | Auth when enabled | Answer |
|---|---|---|
| `POST /api/v1/write/tle` | write token, or a database or measurement permission | below |
| `GET /api/v1/write/tle/stats` | any valid token | 200 `{"stats":{"total_bytes":n,"total_errors":n,"total_records":n,"total_requests":n},"status":"success"}` |

Checks in order. The first match answers, as `{"error": ...}`. **[O]** unless marked.

| # | Condition | Answer |
|---|---|---|
| 1 | `x-arc-wait` present | 400, the text of the imports |
| 2 | bad `x-arc-database` (`default` without the header) | 400, the text of the write endpoints |
| 2b | only with `ingest.max_write_bytes_in_flight`: the license stops writes, the buffer is full, or there is no room for the body | 503, [ingest.md](ingest.md) section 6 |
| 3 | a gzip or zstd body that is damaged, or a body over `min(server.max_payload_size, 100 MiB)` | 400 or 413, ingest.md section 1 |
| 4 | empty, also after unpacking | 400 `Empty request body` |
| 5 | bad `x-arc-measurement` (`satellite_tle` without the header) | 400, the text of the write endpoints |
| 6 | no satellite | 400 `No valid TLE records in request`, with ` (warnings: [<w1> <w2> ...])` if there are any |
| 7 | no write permission | 403 `access denied: no write permission for <db>.<m>` |
| 7b | the license stops writes ([license.md](license.md)) | 503, `X-Arc-Ingest-Refused: license_grace`, `Retry-After: 300` |
| 8 | text for a column that is stored as binary | 400, the text of the write endpoints |
| 9 | the buffer refuses the write | ingest.md section 1 **[R]** |
| 10 | success | 204. Warnings are only logged |

`total_bytes` counts the bodies as they were sent, from 3 on. `total_records` counts satellites from 7 on, also of
writes that are refused then. `total_errors` counts every answer but 204.

## 2. The format

- Blank lines are skipped, and blanks, tabs and `\r` at the end of a line are dropped. An entry that starts with `1 ` has two lines and is
  named `NORAD <number>`; any other has three, the first being the name. An entry without its last line is left out without a warning.
- An entry that can't be read is left out with a warning `entry <n> (<name>): <why>`. There are at most 100 of them, and then
  `... and <n> more warnings suppressed`.
- Both lines need 69 characters. The checks are: length, the first character, the checksum, the numbers of line 1, the same satellite in both lines, the numbers of line 2.
- The classification is one byte, taken as the character with that number.
- Years 57 to 99 are 1957 to 1999. A revolution number that can't be read is 0.
- One row for each satellite: 14 columns of numbers and 5 of text. `semi_major_axis_km`, `period_min`, `apogee_km`, `perigee_km` and `orbit_type`
  are computed from the mean motion; without a positive one they are 0 and empty.

## 3. Differences from Go Arc

- `semi_major_axis_km`, `apogee_km` and `perigee_km` come from a cube root. The last digits of Go Arc's depend on the processor. The port has the same digits on all; they differ from Go Arc's by some units of the 15th digit.
- Text that is not valid UTF-8 is stored, and shown in warnings, with U+FFFD for each bad byte.
- A line that is shorter than its columns gets the warning about its length, wherever it ends.
- A day of the epoch that is more than 292 years away counts as the nearest end of that time, on every processor.
- A number with underscores that is also out of range is named `invalid syntax`.
- A measurement whose name the storage cannot take beside a stored one, and text for a column that is stored as binary, are refused with 400 before the buffer is asked, so also while it is full.
- The statistics count a request when it is answered.
- Requests are not forwarded in a cluster.
