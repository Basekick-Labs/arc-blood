# Working on Arc in Blood

The goal is parity with Go Arc at commit `047188b2`: same HTTP API, configuration, storage layout and Parquet files. Copy quirks, and pin each one with a test. Record a deliberate difference in the unit's spec, with the reason.

## Units

Each unit is one package in `pkg/<unit>` with one owner, a spec in `docs/spec/<unit>.md`, and its own tests. Work only in your unit's folder. The coordinator owns `workspace.blood`, `app/`, `.github/`, `README.md` and this file; ask for changes there in your PR description, or make the smallest possible edit when a PR cannot work without it (a new dependency or grant, for example).

A unit does not listen on sockets or read global state. It exports:

- `routes(mut b: http.RouterBuilder)`, adding its paths with route ids from its own range;
- `handle(mut req: http.Request, ...) -> http.Response` for those ids;
- the `service` interfaces that other units call, with a `layer` for real use and, where useful, one for tests.

| Unit | Route ids | Unit | Route ids |
|---|---|---|---|
| app | 0-99 | storage | 600-699 |
| core | 100-199 | compaction | 700-799 |
| auth | 200-299 | lifecycle | 800-899 |
| ingest | 300-399 | wal | 900-999 |
| msgpack | 400-499 | | |
| query | 500-599 | | |

## Rules

- Every endpoint has the same authentication as in Go Arc. No route is added without it.
- Enterprise features keep their license gate.
- SQL text never contains unescaped input. Use parameters; where DuckDB allows none (`read_parquet`), double the single quotes.
- Check database and measurement names before they become paths.
- A runtime trap stops the whole server. For input from outside, use operations that fail (`checked_add`, `get_view`), not ones that trap, and use `std.SecureMap` for keys that a client chooses.
- Dependencies are first-party Blood packages (`source: .Blood`) only.
- Copy nothing that is not in the public Arc repository.
- Do not send telemetry.

## Each change

1. Plan it, then have someone (or another agent) argue against the plan.
2. Implement it with tests. Base the branch on `main`; do not stack PRs. Work in your own clone or worktree.
3. Write the two review tables: which configurations reach the new code (including each new key at a non-default value), and what the change altered that other code relied on. Then get one deep review with those tables, and fix what it finds.
4. Run `blood check`, `blood lint`, `blood test --all-reaching`, build the binary and exercise the change in it.
5. Open the PR with the tables and test results. Squash-merge it when CI is green.

Branches: `feat/...`, `fix/...`, `docs/...`. Commits: `feat(scope): description`. No attribution lines.
