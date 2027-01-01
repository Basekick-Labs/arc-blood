# Working on Arc in Blood

The goal is parity with Go Arc at commit `047188b2`: same HTTP API, configuration, storage layout and Parquet files. Copy quirks, and pin each one with a test. Record a deliberate difference in the unit's spec, with the reason.

## Units

Each unit is one package in `pkg/<unit>` with one owner, a spec in `docs/spec/<unit>.md`, and its own tests. Work only in your unit's folder. The coordinator owns `workspace.blood`, `app/`, `.github/`, `README.md`, the first table of `docs/gaps.md` and this file; ask for changes there in your PR description (the status in `README.md` and the first table of `docs/gaps.md` change with nearly every PR, so leave them out and send the line), or make the smallest possible edit when a PR cannot work without it (a new dependency or grant, for example).

A package cannot have the name of a first-party Blood package (`blood pkg search` lists them), because the two would collide in `package.lock`. Prefix it with `arc_` then: `pkg/arc_msgpack`, `pkg/arc_config`.

A unit does not listen on sockets or read global state. It exports:

- its routes: `routes(mut b: server.Routes)`, which calls `b.add(method, pattern, id, access)?` for each one and `fails { server.RouteError }`, with ids from its own range. The access class is a required argument (`server.Access`: `Public`, `Authenticated`, `Read`, `ReadAnywhere`, `WriteAnywhere`, `Admin`, `CheckedInHandler`). With the last one and both `Anywhere` classes, the handler checks the databases and measurements it touches;
- a handler for those ids: `handle(mut req: server.Request) -> server.Response`. It runs on a worker, so it may block. Header values and path parameters are what the client sent, still encoded;
- the `service` interfaces that other units call, with a `layer` for real use and, where useful, one for tests;
- `run_background(stop: std.tasks.CancelToken)`, if it needs one: one task at most, which returns promptly when `stop` is cancelled.

`pkg/server` defines the exact handler interface; `server.call` runs a request through it in a test, without a socket. It also does, once for all units, what Go Arc's HTTP layer does: path matching (case, trailing slash, `%2F`), JSON bodies for 404 and 405, security headers, CORS, body limits, authentication hooks, streaming and shutdown. Blocking work, such as a DuckDB query, must never run on the thread that serves connections.

### Adding a unit to the server

A unit's PR adds a few lines to `app/units.blood` and its `Dep` to `app/package.blood`:

1. `Enabled`: a flag, only if a setting turns the unit off. Turned off means that its routes do not exist, as in Go Arc.
2. `unit_routes`: `unit.routes(mut b)?`.
3. `unit_handle`: a line for its hundred of route ids, and the unit's service in `needs`. Add the same service to `App` in `server.blood`. **One service per unit**, like `query.Queries` or `lifecycle.Requests`: what the unit itself needs stays behind its layer.
4. `read_settings` in `main.blood`: check its settings there, so that a wrong value stops the start before a file is created or a token is shown.
5. `serve_with_database` in `main.blood`: create its tables, before the first token is made, and turn a failure into `CannotStart` with a text for the operator. `with_units`: add its layers to the `provide` around `App`. Blood sorts them by what they need; only layers that wrap a service of the same name stack in the order of the list. If the unit can be off, its one layer does nothing then, like `auth.Tokens.Database` with `off`, because `unit_handle` needs the service in both cases. `NoUnits` in `app/server_tests.blood` needs such a layer too. The test that lists the routes without a token check changes when the unit has one.
6. `serve_units`: fork its `run_background`, next to the one of auth and with `may_begin` around it. It gets a token that is cancelled after the last request has ended. Put it before the fork of auth, and without an `if` around it: let a task that has nothing to do return at once. A task that can hang on a disk other than that of the data goes outside, as in `serve_with_backups`. Compiler 0.0.28 refuses other orders, and only `blood build arc.main` shows it, not `blood check`.
7. `finish_units`: write what the unit still holds in memory, such as the ingest buffer.
8. `pkg/arc_config/check.blood`: remove its keys from `NOT_PORTED` or `IDLE`.

The units' services and layers stand **one per line, in the order of the route ids**, so that two units that are added at the same time rarely conflict.

A route with the access `ReadAnywhere`, `WriteAnywhere` or `CheckedInHandler` asks `auth.Access.may(req.caller, "write", database, measurement)` for everything that it touches.

The server stops in this order: requests, MQTT, `finish_units`, background tasks, the units' layers (a `defer` in a layer can still use `arc.db`), auth's last writes, `arc.db`, DuckDB. A handler that ignores its cancel flag for longer than `server.shutdown_timeout` ends the process without these steps, so write what must survive before the answer is sent. Nothing else limits these steps, and a second signal does not end them, so each one has to end by itself within a few seconds, also when `arc.db` is locked: a write waits up to 5 s for that.

| Unit | Contents | Route ids |
|---|---|---|
| app | Wiring | 0-99 |
| server, arc_config, monitor, wal | HTTP loop, configuration, logging, metrics, write-ahead log | 100-199, 900-999 |
| auth, license | Tokens, RBAC, `arc.db`, license gates | 200-299 |
| ingest | Line protocol, buffer, flush, Parquet, Prometheus remote write | 300-399 |
| arc_msgpack, arc_import, arc_tle, gocompat | MessagePack, imports, two-line elements; Go-style JSON, names, decompression | 400-499 |
| query, duckdb | Queries, query management; the DuckDB pool | 500-599 |
| storage | Local, S3, Azure, GCS | none |
| backup | Backup and restore | 600-699 |
| compaction, cron | Compaction; cron schedules | 700-799 |
| lifecycle | Databases, delete, retention, continuous queries | 800-899 |
| audit | The audit log | 1000-1099 |
| mqtt | Subscriptions to MQTT brokers | 1100-1199 |
| tiering | Cold storage | 1200-1299 |
| governance | Query limits per token | 1300-1399 |
| iceberg_rest | The read-only Iceberg catalog | 1400-1449 |
| iceberg_export | The Iceberg export and its status | 1450-1499 |
| conformance | Comparison with Go Arc | none |

Assigned, without a row above yet: Iceberg (ssw5).

**Clustering, Flight SQL and edge sync are not part of this port.** It is a single server with the HTTP API: switching one of them on stops the start, and no unit prepares for them. Values and fields about the cluster keep what Go Arc answers without one.

## Shared conventions

- **`arc.db`:** the app opens each distinct SQLite path once, with 4 reader connections, and provides `sql.Db`. Units create their own tables. Keep write transactions short, with no file, network or DuckDB work inside. `WHERE id IN (...)` in a DELETE reads the whole table while it holds the only writer; delete ranges, `id >= ? AND id <= ?`, as `pkg/audit` does. `ORDER BY ... LIMIT n` sorts all rows that match, also with a fitting index: on a large table narrow the range first.
- **JSON:** use `gocompat`, not `std.json`, for response bodies. Go prints `1`, not `1.0`, sorts map keys and escapes `<`, `>` and `&`.
- **Error text:** Arc's own messages, status codes and JSON shape match exactly. Text from Go's runtime or its libraries may differ when the spec records it.
- **Metrics:** count with `arc_metrics.Metrics.add(arc_metrics.INGEST_RECORDS_TOTAL, n)`; `needs { arc_metrics.Metrics }`, and `arc_metrics.Metrics.Live` in tests. A call is one atomic step. `pkg/arc_metrics/values.blood` has every name of Go Arc, and one that nobody sets stays 0. The server counts requests, their time and token checks.
- **Log:** `std.Log` calls do not wait for standard output. `std.sys.Process.exit` skips lines that still wait, so call `server.LastLines.write()` before it. An answer with the header `X-Arc-Ingest-Refused` gets no request line, as in Go, so log the reason where you set it.
- **Uptime and timeouts** use the monotonic clock.

## Rules

- Every endpoint has the same authentication as in Go Arc. No route is added without it.
- Enterprise features keep their license gate.
- SQL text never contains unescaped input. Use parameters; where DuckDB allows none (`read_parquet`), double the single quotes.
- Check database and measurement names before they become paths.
- A runtime trap stops the whole server. For input from outside, use operations that fail (`checked_add`, `get_view`), not ones that trap, and use `std.SecureMap` for keys that a client chooses.
- Never put the rest of the server below two branches (`if on { provide { A } { serve() } } else { provide { B } { serve() } }`), and do not wrap a large layer in another one of the same service. Blood compiles everything below once for each: two such branches doubled the memory of the build to 15 GB. Use one layer that decides at run time.
- External dependencies are first-party Blood packages (`source: .Blood`) only. Units in this repository may depend on each other, without cycles.
- Copy nothing that is not in the public Arc repository.
- Do not send telemetry.

## Each change

1. Plan it, then have someone (or another agent) argue against the plan.
2. Implement it with tests. Base the branch on `main`; do not stack PRs. Work in your own clone or worktree.
3. Write the two review tables: which configurations reach the new code (including each new key at a non-default value), and what the change altered that other code relied on. Then get one deep review with those tables, and fix what it finds.
4. Set `export BLOOD_CACHE_MAX_GB=80` in each shell that calls `blood` when several worktrees build on one machine: they share a cache that is cut to about 1 GB otherwise, and a build takes minutes instead of seconds. Run `blood check`, `blood lint`, `blood test --all-reaching`, build the binary and exercise the change in it.
5. Open the PR with the tables and test results. Squash-merge it when CI is green.
   - The branch does not have to contain the newest commit of main. When all four jobs are green and GitHub reports no conflict, merge, also when main has moved since. In that case first merge main into your branch locally and run `blood check` and `blood build arc.main`: two pull requests that are green alone can break the build together. One such round is enough, also when main moves again meanwhile. Rebase and wait for CI again only when that fails, when there is a conflict, or when you know that a merged PR changed something yours calls.
   - After merging, watch the first CI run on main that contains your commit: main has one run at a time, and of those that wait only the newest stays. If it fails, look through the commits since the last green run. Fixing or reverting the cause comes before other work.

Branches: `feat/...`, `fix/...`, `docs/...`. Commits: `feat(scope): description`. No attribution lines.
