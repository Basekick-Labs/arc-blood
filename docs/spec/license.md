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

`service license.Gate`: `allows(feature)`, `writes_stopped()`, `phase()`. Layers: `Unlicensed` (every gate closed) and
`Licensed(license)`, which tests use with `std.sys.Clock.Fixed` or `Test`. The app provides `Unlicensed` until verification lands.

A route behind a gate checks authentication first, then the license. The refusal text belongs to the route's unit.

## Signed licenses and the offline file (`verify.go`, `offline.go`)

`load_offline(path, now)` reads the file of `license.file_path`: `{"license_file":B,"license_signature":B}`, both base64; other fields are ignored.
The signature is RSA PKCS #1 v1.5 with SHA-256 over the decoded bytes of `license_file`, checked with the key of the license server that is
built in. Only then is the JSON read. Names may have any capitals, and the last of two equal ones counts.

- Any problem rejects the file, and Arc runs without a license. A file in its grace days loads.
- A missing expiry is the year 1, so the license is expired. Expiries after 2262-04-11 count as that day.
- The expiry is judged at the later of the license clock and the signed issue time.
- An unknown tier becomes `Starter`; Go keeps the text. Logs show the tier, and in Go the cluster status does too.
- **Difference:** a file with a `machine_fingerprint` is rejected, because the port does not compute a machine's fingerprint yet. Site licenses have none.
- **Difference:** the reason names the field for a bad time (`expires_at is not a time`) and leaves out the byte at which base64 goes wrong. An expiry
  before 1677-09-21, or none, is printed as that day. A `license.file_path` that is a folder, and a field of the wrong type, give other words too.
- **Difference:** Go takes some odd times that the port refuses: hours of one digit, a comma before the fraction, offsets of 24 hours or 60 minutes. The
  port takes a time with JSON escapes in it, and a bad time that a second field of the same name replaces. A null in a second `features` list
  becomes an empty name. The license server writes none of these.

Compared with Go's loader: 182 files signed with a key made for the test, damaged ones included. The same ones of these load, with the same values and
the same phase on three days. The review compared 341 more.

## Still to port

1. The fingerprint, and the start of the server with `license.file_path` (which wins over `license.key`). Nothing calls `load_offline` yet.
2. The license clock (`clock.go`): a high-water mark in `license_clock.json` beside the auth database, which catches a host clock set back
   (deleting the file resets it, as in Go). Until then `Licensed` trusts the host clock; nothing builds a `Licensed` layer in the server yet.
3. Activation, periodic validation and the cache. Tests use a fake server and keys made for the test. No license, key or response is committed.
4. The watcher (`watcher.go`): phase change logs, the hourly warning, and the callback that pauses MQTT.
5. `max_cores`, which limits CPU use, DuckDB and the workers (`main.go:146-240`), and the license fields of `/health` and cluster status.
