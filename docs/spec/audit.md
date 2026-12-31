# audit: who changed what over HTTP

Reference: Go Arc `047188b2`, `internal/audit`, `internal/api/audit_routes.go`, `cmd/arc/main.go:3047-3160`. Compared with Go Arc by running both with
the same 41 requests in six configurations: the entries, 19 queries of the log, 5 of the statistics, and the table are the same but for the differences below. The comparison is not in the repository.

An Enterprise feature: it needs `audit_log.enabled = true` and a license with `audit_logging`. Without the license the start logs
`Audit logging requires enterprise license - feature disabled`, or `License does not include audit_logging feature - feature disabled`, and goes on.
Then, and when the setting is off, nothing is recorded and the routes do not exist (404). A table that cannot be created is logged and turns the feature off too.

## 1. What is recorded

One entry for each request that the router or a handler answered, whatever the status. So 403, 404 and 405 leave one. These leave none:

- a request that was refused before that: 401 for a missing or wrong token, a bad head, a body that is too large, 415, 503 while the server stops or while too many tokens are being checked
- GET, HEAD and OPTIONS, unless `audit_log.include_reads` is on; those of `/api/v1/metrics` and below it never do
- any method on `/health`, `/healthz`, `/metrics`, `/api/v1/logs`, `/api/v1/ready`, `/api/v1/auth/verify`; the path is compared without `//`, `.`, `..` and a slash at its end
- **difference:** a request without a token, on a path that needs none, that gets 401, 404 or 405, such as `POST /ready` or `/x/../ready`. Go records it. Everybody can send these, and they would push the others out of the queue
- GET and HEAD on `/ready`, `/ready/write` and `/ready/read`

| Field | Value |
|---|---|
| `event_type` | `auth.failed` for 401 and 403, else by method and path, `middleware.go:141-270`; `api.<method>` when nothing fits. It is taken from the whole path. **Difference:** the case of its letters and slashes at its end do not count, as in the router: Go calls `POST /api/v1/auth/tokens//` `api.post`, here it is `token.created` |
| `actor` | the name of the token, or `anonymous` |
| `path` | as it was sent, without the query |
| `database` | the first that is not empty: a path parameter named `database`, `x-arc-database`, `db` in the query. **Difference:** in Go the header wins over the path. A route with `:name` has none, so the path tells which database was deleted |
| `measurement` | a path parameter named `measurement`, or `x-arc-measurement`; the same difference |
| `ip_address` | The address of the connection, without the port. A proxy in front of the server is seen as the client; `X-Forwarded-For` is not used |
| `duration_ms` | whole milliseconds from after the token check to the answer, or to the start of a stream |
| `detail` | a text that contains JSON. Only parts of Go Arc that are not ported set it; it is read back |

A path, database, measurement and user agent are cut to 256 bytes. No body and no query is kept.

**Difference:** `[redacted]` stands for each token of the request in these texts: that of `Authorization`, of `x-api-key` and of `?p=`, also without its `=`. Where it is written with `%`,
the whole part of the path goes. A text of less than 32 bytes is no token and stays. Not recognized: another secret that a client puts into a path or a name, and a token that was
encoded twice. While `auth.enabled` is off nobody checks tokens, so a client can still take a name of 30 bytes or more out of its own entry this way.

## 2. Storage

Table `audit_logs` in `arc.db`, the same as Go Arc's, also one that Go Arc has filled. Times are UTC in the form `2026-12-31 05:00:00.123456789+00:00`, without zeros at the end of
the fraction, so their order as text is their order in time.

- A request only puts its entry into a queue of 1,000 and never waits for the database. When the queue is full the entry is dropped: `arc_audit_events_dropped_total`, and a log line at most every 30 s with the number, and one at the stop.
- One background task writes up to 100 entries at once, at the latest after a second. A batch that fails is lost: `arc_audit_write_errors_total`, and a log line at most every 30 s. `arc_audit_events_total` counts what was written.
- When the server stops, the entries that wait are written after the last request, for at most 5 s and one more wait for the database; when that is busy the rest is given up. How many were lost is logged. A forced exit, after `server.shutdown_timeout`, loses all that wait.
- Entries older than `audit_log.retention_days` are deleted at the start and once a day, at most 1,000 in one transaction, the oldest first; 10 minutes after a cleanup that failed the next one starts. 0 or less keeps all. **Difference:** the space in the file is used again, but the file does not shrink.

## 3. Routes

Both need an admin token, and then the license: 403 `Audit logging requires an enterprise license with the 'audit_logging' feature enabled` when it has ended since the start.

`GET /api/v1/audit/logs`: `{"count":n,"data":[...],"success":true}`, newest first; `data` is `null` for none.

| Parameter | Meaning | 400 |
|---|---|---|
| `event_type`, `actor`, `database` | exactly this value | |
| `since`, `until` | RFC 3339, both ends included. `0001-01-01T00:00:00Z` filters nothing | `Invalid 'since' format, use RFC3339 (e.g., 2026-01-01T00:00:00Z)`, `Invalid 'until' format, use RFC3339 (e.g., 2026-01-02T00:00:00Z)` |
| `limit` | 1 or more, 100 without it; more than 10,000 counts as 10,000 | `Invalid 'limit' parameter` |
| `offset` | 0 or more | `Invalid 'offset' parameter` |

`GET /api/v1/audit/stats`: `{"data":{"<event_type>":n,...},"since":"...","success":true}`. `since` is a day ago without the parameter, and is given back without its fraction; 400 `Invalid 'since' format, use RFC3339`.

A failed query is 500 `Failed to query audit logs` or `Failed to get audit stats`.

**Differences:**

- One request reads the log at a time, because each can read all of it and token checks need the same connections. Two more wait up to 5 s, then they get 503 `Another request reads the audit log, try again`; others get it at once.
- SQLite as Blood has it sorts all rows that match before it takes the first ones. So the log is searched from its end in spans of time that grow, and the newest entries come at once from a log
  of any size. A large `offset`, or a filter that few entries of the last days match, still costs time with the number of rows. `until` is the better way to go back.
- An `offset` can fail with 500: the rows before it must fit into the memory that SQLite sorts in. With short entries that is between 200,000 and 300,000.
- A header that is not valid UTF-8 is stored with U+FFFD for each bad byte.
