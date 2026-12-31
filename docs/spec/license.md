# license: Enterprise feature gates

Reference: Go Arc `047188b2`, `internal/license`. Read in the source, except the phase calculation, which was compared with Go
(3,000 random and boundary cases, all equal; the comparison is not in the repository).

## Gates (`license.go:77-173`)

- The CQ, retention and edge sync schedulers need any valid license, whatever its feature list.
- Every other feature must be in the license's `features`, by these names: `clustering`, `rbac`, `tiering`, `audit_logging`,
  `writer_failover`, `query_governance`, `query_management`, `shared_storage_multi_writer`. `tiering` is not `tiered_storage`.
- A gate is asked twice: at startup, to decide whether the feature exists at all, and again on every request or tick, because a license can lapse
  while the server runs. An unlicensed server has no `/api/v1/queries` route, so it answers 404 with a valid token; the 403 needs a license that
  lapsed after startup (`cmd/arc/main.go:4700-4715`; governance 4600-4656). The CQ and retention schedulers are created only if licensed at
  startup (5606, 5643), and a later renewal does not start them. RBAC routes are always registered and only checked per request.
- `shared_storage_multi_writer` (`main.go:1250`) and writer failover are checked at startup only.
- RBAC enforcement never asks (see auth.md).
- Feature names that no unit of this port uses are not in the enum.

## Grace schedule (`grace.go`)

A trial (`customer_id` starting `trial-`) ends at its signed expiry. A paid license counts whole UTC days after the expiry date:

| Grace day | Phase | `/health` status | Effect |
|---|---|---|---|
| before expiry | Active | `active` | |
| 0 (expiry day) to 3 | Grace | `grace_period` | none |
| 4 to 6 | GraceWarn | `grace_period` | hourly warning |
| 7 to 14 | WritesStopped | `writes_stopped` | live ingestion refused, features stay on |
| 15 on | Expired | `expired` | gates closed, ingestion allowed again |

## Interface

`service license.Gate`: `allows(feature)`, `writes_stopped()`, `phase()`. The layer `Gate.Of(license)` takes the license
that the start found, or `.None`: then every gate is closed. Tests use it with `Time.Host` and `std.sys.Clock.Fixed` or `Test`.

A route behind a gate checks authentication first, then the license. The refusal text belongs to the route's unit.

## Signed licenses and the offline file (`verify.go`, `offline.go`)

`load_offline(path, now)` reads the file of `license.file_path`: `{"license_file":B,"license_signature":B}`, both base64; other fields are ignored.
The signature is RSA PKCS #1 v1.5 with SHA-256 over the decoded bytes of `license_file`, checked with the key of the license server that is
built in. Only then is the JSON read. Names may have any capitals, and the last of two equal ones counts.

- Any problem rejects the file, and Arc runs without a license. A file in its grace days loads.
- A missing expiry is the year 1, so the license is expired. Expiries after 2262-04-11 count as that day.
- The expiry is judged at the later of the license clock and the signed issue time.
- An unknown tier becomes `Starter`; Go keeps the text. Logs and `/health` show the tier, and in Go the cluster status does too.
- A file with a `machine_fingerprint` loads only on that machine; site licenses have none. The fingerprint (`pkg/machine`) is `sha256:` and the hex
  digest of `cpu:cores:N|hostname:H|macs:A,B|os:linux/amd64`: the hardware addresses are sorted, without the loopback, IP tunnels, addresses of
  zeros, and interfaces whose names begin like those of containers, bridges, VPNs and some of Apple's. A part that the system does not give is left
  out. A build for another processor has another fingerprint, as in Go.
- **Difference:** the reason names the field for a bad time (`expires_at is not a time`) and leaves out the byte at which base64 goes wrong. An expiry
  before 1677-09-21, or none, is printed as that day. A `license.file_path` that is a folder, and a field of the wrong type, give other words too.
- **Difference:** Go takes some odd times that the port refuses: hours of one digit, a comma before the fraction, offsets of 24 hours or 60 minutes. The
  port takes a time with JSON escapes in it, and a bad time that a second field of the same name replaces. A null in a second `features` list
  becomes an empty name. The license server writes none of these.

Compared with Go's loader: 182 files signed with a key made for the test, damaged ones included. The same ones of these load, with the same values and
the same phase on three days. The review compared 341 more.

## The license clock and the watcher (`clock.go`, `watcher.go`)

- The gates use the host's clock, but never a time before a mark in `license_clock.json`, beside the auth database: `{"high_water":"<UTC time>"}`.
  Setting the host's clock back gives an expired license no more time. Deleting the file resets the mark.
- Only times that the host did not make raise the mark: the signed issue time of a license, later the `Date` of the license server. It moves on by the
  time that passes while the server runs, and is saved when it moved by a minute. A file that is missing or cannot be read is no mark.
- The watcher looks every 30 s. It logs each new phase, repeats the warning every hour on grace days 4 to 6, and saves the mark. It says once that the
  mark cannot be saved. With a saved mark more than five minutes ahead of the host's clock, the start logs a warning (`main.go:338`).
- `license.Time` is the clock and `license.watch(license, component, stop)` the task. `Gate.Of` asks `Time`, which takes no lock; tests provide `Time.Host`.
- **Difference:** the file is also flushed to the disk before it replaces the old one, and keeps the permissions of the old one. A mark is read by the
  same rules for times as a license, above, so the same odd forms differ. `expires_at` in the log is in UTC; Go keeps the offset that was signed.

## The start of the server (`app/license.blood`, `main.go:333-440`)

- The license is looked for before DuckDB opens. No problem with it stops the start: Arc then runs without a license, and one warning ends with
  `enterprise features disabled`. `license.file_path` wins over `license.key`, also when the file is rejected.
- **Difference:** `license.file_path` and `license_clock.json` are read only when they are regular files, of at most 1 MiB and 4 KiB. A pipe would keep the start waiting,
  and a stop signal could not end it. A network file system that does not answer still can.
- `max_cores` lowers DuckDB's number of threads and never raises it: DuckDB is asked for its own choice, which follows the CPU limit of a container. A license that expires while the server runs keeps this limit until the restart, as in Go.
- **Difference:** `license.key` alone does not give a license yet; the log says so without showing the key. Go's line that invites to try Arc Enterprise is
  left out, and so is `offline license loaded and verified` (`site_license`). `features` is one text in the log instead of a list. The line about the thread
  limit has only `duckdb_threads`.

## The stop of writes (`ingest/refusal.go`, `routing.go:708-733`)

On grace days 7 to 14, writes and imports get 503 with `Retry-After: 300` and `X-Arc-Ingest-Refused: license_grace`, after the checks of the request itself
and before anything of it is kept. Each one counts in `arc_license_write_refusals_total`. The log has a line at most every 30 s. The replay of the write-ahead
log is not refused, and queries go on. After day 14 writes are taken again.

- `ingest.WriteStop` is the question; `write_entries` and the imports ask it. A new way in for rows from clients has to ask it too.
- **Difference:** `source` in the log names the kind of write (`Line protocol`, `MessagePack`, `import`); Go gives the path. An import while the buffer is
  full too gets this answer; Go names the full buffer. A MessagePack write whose rows would be mostly empty cells gets its 413 first.
  The log line has no `component`, and the stop begins and ends with the first request after its time, not up to 30 s later.

## `/health`

The field `license` is there when `license.file_path` or `license.key` is set, and is judged by the license clock at each request. It does not name the customer.

- A usable license: `tier`, `status` (the table above), `source` = `file`, `expires_at`; `days_remaining` when it is not 0; `site_license` = `true` for a license without a machine;
  on grace days 0 to 14 also `grace_day`, `writes_stop_at` and `cutoff`. The days count to the expiry, on grace days to the cutoff.
- One that was refused, and any `license.key` until activation is ported: `{"tier":"oss","status":"unlicensed","source":"none"}`.
- **Difference:** an expiry after April 2262 is shown as `2262-04-11T23:47:16.854775807Z`, with the days until then, and a tier that is not one of the four as `starter`; Go shows both as they were signed, and at most 106,751 days.

## Still to port

1. Activation, periodic validation and the cache. `watch` follows one license; with a renewed one, end the old task before the next one starts. Tests use a fake server and keys made for the test. No license, key or response is committed.
2. The callback of the watcher that pauses MQTT.
3. `max_cores` for the server's own threads, the flush workers and compaction (`main.go:146-240`), and the license fields of cluster status.
