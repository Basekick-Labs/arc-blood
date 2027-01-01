# Query governance (pkg/governance)

Reference: Go Arc `047188b2`, `internal/governance` and `internal/api/governance.go`. **[O]** = observed by running it. **[diff]** = differs on purpose. An Enterprise feature: limits for the queries of each token, for their rate, their number, their rows and their time.

## 1. Policies

One row per token in `governance_policies`, in the shared SQLite file. Table, index and statements are Go Arc's, so each of the two servers can use the other's policies.

| Field | Limits |
|---|---|
| `rate_limit_per_minute`, `rate_limit_per_hour` | queries in the last minute or hour |
| `max_queries_per_hour`, `max_queries_per_day` | queries since the hour or the day began, UTC |
| `max_rows_per_query` | rows of one answer |
| `max_scan_duration_sec` | the time of one query, instead of `query.timeout` |

- 0 is no limit. The routes refuse negative numbers. One that comes from the settings limits nothing.
- A token without a policy has the `governance.default_*` limits, administrators too. A policy replaces all of them, also one with only zeros.
- Ids are not used again, and a refused second policy for a token leaves a gap [O].
- `token_name` in a body comes back in every answer until the policy is changed or the server starts again; it is not stored [O].
- `created_at` and `updated_at` in a body count for nothing, but have to be times: 400 with Go's text otherwise [O]. In a form with several wrong fields the port names the first in the order of the fields, Go any of them.
- One row that cannot be read fails the load, and the server then starts without the feature.
- A change is in the database before it counts. Changes happen one at a time. Nobody waits for the database to have a query counted.

## 2. Counting

- **Rates** count in 60 slots, of a second or a minute each, aligned to the clock. A slot leaves the window as a whole.
- A query is counted by every limit or, when one refuses it, by none.
- The limit with the longest wait is named. With equal waits: per minute, per hour, then the quotas, the day before the hour.
- `Retry-After` is the time after which that limit lets a query in, in whole seconds, rounded up and at least 1.
- What was used stays when a limit changes. Deleting the policy forgets it, also when there was no policy.
- A limit counts only while it is set. Both quotas count when one of them is set.
- A clock that goes back frees nothing. After one that was far ahead for a while, a token can therefore be refused for as long, as in Go; deleting its policy ends that, also when it has none.
- The counts are in memory: a restart begins again.

## 3. Routes

All need an administrator, and each request asks the license: 403 without the feature. Without `governance.enabled`, or when the license lacks the feature at the start, they do not exist (404).

| Route | Answer |
|---|---|
| `POST /api/v1/governance/policies` | 201; 409 when the token has one |
| `GET /api/v1/governance/policies` | all, `"scope":"node"` |
| `GET`, `PUT`, `DELETE /api/v1/governance/policies/:token_id` | 200; 404 without one |
| `GET /api/v1/governance/usage/:token_id` | the policy that holds, `null` when there is none, and what is used |

- `PUT` replaces every limit: a missing one is 0. A token without a policy is a 404 before the body is read.
- The token of `auth.platform_token` gets no policy: 403 for `POST` and `PUT`. A stored one can be deleted.
- The policy in an answer about usage has id 0 and the times `0001-01-01T00:00:00Z` when it is made of the defaults.
- A form body takes the names of Go's fields (`TokenID`), not those of JSON [O].

## 4. Differences

- **[diff]** The list is sorted by token. Go's order changes from call to call.
- **[diff]** Times are in UTC. Go writes the zone of the server, for the times of a policy only until a restart.

## 5. The queries

`pkg/query` asks `Governance.admit` for each query, and `app/limits.blood` decides at the start whether there is anything to ask. All of this is as in Go [O], unless marked.

- A query is counted on `/api/v1/query` and `/api/v1/query/msgpack` before its body is parsed, so a bad body counts too, and on `/query/arrow` and `/query/estimate` after the checks of the statement and of the caller's rights. `/query/:measurement` counts after the checks of its parameters and of the right to that measurement, and before those of the whole statement. `SHOW` counts on the first two. `/api/v1/measurements` does not count.
- A refused one is a 429 with `Retry-After` in the error form of its route. It counts as a query error in the metrics and is not in the history.
- An answer stops at the row limit and says so: `rows_capped` and `row_cap` after `row_count`, `Arc-Rows-Capped` as a trailer for Arrow, `row_cap` in the history. An answer with exactly as many rows as the limit says so too. DuckDB completes the result first, so its own error in a later row still fails the query; what only Arc would refuse there, such as a number that does not fit its type, is never seen. No value of a later row is sent.
- Each such answer counts in `arc_governance_queries_capped_total`, and a warning in the log names the token and the statement.
- `max_scan_duration_sec` replaces `query.timeout` in both directions. More than 1,000,000,000 seconds count as that many **[diff]**: the time in nanoseconds must fit its type.
- `/query/estimate` has the time limit and no row limit.
- Without a token, or while the license lacks the feature, nothing is limited or counted. The license is asked for each query.
- The counters are in memory only. A restart begins them again; the policies stay.
- At the start a warning tells when a stored policy belongs to the token of `auth.platform_token`. When the table cannot be prepared or read, the server starts without the limits and says so as an error.

A time limit above `query.timeout` has a price **[diff]**. Compaction, retention and deletes keep replaced files for running queries until `query.timeout` and 5 seconds have passed, or 5 minutes without a `query.timeout` (compaction.md). A query that runs longer than that, and opens such a file only then, is refused or cut off like any other whose file has gone; it never leaves out rows silently.
