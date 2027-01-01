# Conformance harness

Runs the same requests against an engine and compares the answers, and the files it leaves on disk, with those of Go Arc at commit `047188b2`. A case that passes here is what "ported" means.

```sh
export DUCKDB=/path/to/duckdb                                # CLI 1.5.x, for the disk checks
./scripts/fetch-seaweedfs.sh                                # for the cases on S3; $WEED or weed on the PATH also work
python3 conformance/conform.py check --bin target/arc        # against the recorded answers
python3 conformance/conform.py check msgpack -v --bin target/arc    # one unit, and why todo cases differ
python3 conformance/conform.py table                         # Markdown table of the last check
python3 conformance/test_conform.py                          # tests of the harness; no server, no DuckDB
```

Python 3.11 or later, standard library only.

With a Go Arc binary (`go build -tags=duckdb_arrow -o arc-go ./cmd/arc` in a checkout of `047188b2`):

```sh
conform.py record --go arc-go [filter]                       # write golden/ (unchanged answers are not rewritten)
conform.py check --bin target/arc --go arc-go                # Go Arc also reads the data that --bin wrote
conform.py check --bin target/arc --go arc-go --live         # compare with a Go run made now, not with golden/
conform.py check --bin arc-go --go arc-go --reference        # Go Arc against its own answers: all must pass
```

## Verdicts

| Verdict | Case is marked | Result | Exit status |
|---|---|---|---|
| `ok` | `pass` | same | 0 |
| `FAIL` | `pass` | differs | 1 |
| `todo` | `todo` | differs: not ported yet | 0 |
| `PROMOTE` | `todo` | same: change the mark to `pass` in the PR that ported it | 0, and a warning in CI |

**Unit owners change their own cases from `todo` to `pass`, in the PR that implements them.** CI fails when a `pass` case differs. It only warns when a `todo` case no longer does: two pull requests can make a case pass together, and that must not stop everybody else. Whoever sees the warning flips the mark.

## Deliberate differences

`exceptions.toml` is the whole list for answers and for the metadata of files. Arc's own messages, status codes and JSON shape match exactly; only wording from Go's runtime or a third-party library may differ, only inside an `error` member, and only when the unit's spec records it and names the case. An entry that is no longer needed fails the check. One with `go_reads = true` is for the phase in which Go Arc reads what the port left; it counts only there, and only with `--go`. Entries reach JSON answers only, not errors inside MessagePack answers.

A `[[metadata]]` entry there allows one more entry in the metadata of a Parquet file: this file, this key, this value. Everything else in the file must still be the same. At most one per file, and only in `data/arc`, not in backups. When only the live half of a swap case needs it, `case` is `<case>+live`.

On disk there are four more. A file that a row delete wrote again has mode 600, like every other data file, and 644 in Go Arc. The empty directories below `_delete_retired/` and `_compaction_state/` are not compared, because Go Arc and the port note unfinished deletes in different places; a file in them is compared. And the storage root can hold `.compaction-jobs.lock` and `.compaction-jobs-held.lock`, which Go Arc does not have. With them a server notices a compaction job that an earlier server left running (`docs/spec/compaction.md`, section 5.1). The storage root and the directory of the log can also hold `.arc-server.lock`, which keeps a second server out (`docs/spec/storage.md`). The check skips these names in the storage root, and only while the files are empty, and in the directory of the log.

`delete/time-in-the-path` stays `todo` for good. Go Arc leaves out files whose path is outside the time range of a delete, and so misses rows that lie under another time. The port reads the files that a query with the same clause reads and deletes exactly the rows that it returns (`docs/spec/lifecycle.md`, section 4).

## Cases

`cases/<unit>.toml`. Each case gets its own server and an empty directory, so ids and counts are exact. Steps run in order.

```toml
unit = "lineprotocol"

[[case]]
id = "example"
status = "todo"                     # or "pass"
about = "what it shows"
env = { ARC_DELETE_ENABLED = "true" }
disk = false                        # do not compare data/arc (default true); say why in a comment
kill = true                         # end with SIGKILL, so that cross steps start from the log it left
db = ["api_tokens"]                 # compare these arc.db tables; cross steps then start with the file
step = [
  { db = "d", lp = "m v=1 1700000000000000000", status = 204 },
  { flush = true },
  { sql = "SELECT * FROM d.m" },
]
cross = [ { sql = "SELECT * FROM d.m" } ]   # run by one engine on the data directory the other left
```

A **swap case** (`cases/swap.toml`) changes the binary on the same data. It also has `back`, run by the first engine again, and two verdicts:

| Key | Verdict on | Runs |
|---|---|---|
| `status` | `cross` and `back` by the engine under test, on the directory Go Arc left when `step` was recorded. `step` itself is not run | always, in CI too |
| `live`, listed as `<case>+live` | all three phases in one directory, in both orders: engine, Go, engine and Go, engine, Go | only with `--go` |

Without `status` there is only the live half, for cases that need something a recording cannot hold, such as the value of a token Go Arc made. Later phases start with another bootstrap token, so the admin token must be found in `arc.db`, and the new one must be refused. An exception for `<case>` counts for both halves, and for its step number in each phase. A phase also fails when it touches what was there before without a request asking for it: a data file renamed or rewritten, a table missing, a row in a table that `db` does not name, or a creation or run time in one that it does. `record` refuses a directory that names the machine, its user or a local path.

| Step key | Meaning |
|---|---|
| `req` | `"METHOD /path"`, sent as written |
| `sql`, `lp`, `msgpack`, `flush` | shorthand for the query, line protocol, MessagePack and flush routes; `req` overrides the route. `msgpack` is JSON text to encode; `{"$bin":"00ff"}` is a bin value |
| `prom` | a Prometheus Remote Write 1.0 request with its four headers, from JSON: `[{"labels":[["__name__","up"],["job","a"]],"samples":[[1.5,1700000000000]],"exemplars":0,"histograms":0}]`. A value may be text, such as `"NaN"`, or `"stale"` for a staleness marker; a label or its name may be `{"$bin":"ff"}`. Variables are not allowed. The Snappy block has literals only |
| `as` | with `sql`: `"msgpack"` or `"arrow"`, the answer format; it picks the route, so not with `req` |
| `upload` | a multipart form with one file: `{ text = "..." }` or `{ path = "types.parquet" }` from `files/`; also `field` (default `file`) and `name` (`""` leaves the file name out). With `gzip` the file is compressed, not the request. `text` is sent as written, final newline included. DuckDB 1.5.6 wrote `files/*.parquet`; `types.parquet` has a zoned time, text, a double with a null, an int, a boolean and a date in 3 rows |
| `json`, `body`, `hex` | other bodies; only `json` sets a Content-Type |
| `gzip` | wrap the body in gzip, as one stored block (set `Content-Encoding` yourself, or not); use `hex` for a really compressed one |
| `db`, `headers` | `x-arc-database`; any headers |
| `auth` | `"admin"` (default), `"none"`, or a token such as `"${tok}"` |
| `capture` | `{ tok = "token" }`: keep a member of the JSON answer as `${tok}` |
| `normalise` | `{ "tokens.*.last_used_at" = "now_any" }`: extra masks for this step. A list of exact values instead of a kind accepts any of them, for the few answers that depend on Go map order |
| `restart` | `"term"`, `"kill"`, or `"stop"` (end cleanly and check that nothing is left behind), then start again in the same directory |
| `object` | put objects in the bucket, or files in `data/arc`: `{ "s/cpu/notes.txt" = "text" }`, or many: `{ "s/{}.txt" = 1100 }`. |
| `copy` | copy every object or file whose key starts with the first text to the same key with the second text in its place: `["in/s/", "other/s/"]`. |
| `age` | `true`: stop, move the time in every data file's name back by two days, start. Compaction leaves young files alone. The mask shows it: `<flush-2d>` |
| `until` | a list of statuses: the request is repeated until the answer has `"status"` with one of them, at most 30 s. Only the last answer is compared. For background jobs |
| `file` | `{ "data/backups/x/manifest.json" = "text" }`: writes files in the server's working directory while it runs |
| `wait` | seconds to wait before the request, for things a server does shortly after start |
| `status` | what the author expects. `record` refuses an answer with another status, so a case cannot silently test something else |

With `backups = true` a case also compares `data/backups` after the last stop. `config` is the text of an `arc.toml` that is there before the first start.

Give rows fixed timestamps, and flush before you query: Arc does not query its write buffer.

## Using the answers without a server

`golden/<unit>/<case>.json` holds each request (`body`, or `body_b64` when it is not UTF-8) and its answer, so a unit test can feed the request to `handle()` and compare. `<kind>` marks a masked value. `golden/<unit>/<case>.data/` is a data directory Go Arc wrote: real Parquet files and, for `auth/persist`, `backup` and `swap`, a real `arc.db`.
