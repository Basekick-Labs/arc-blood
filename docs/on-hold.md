# On hold

Work that was begun or planned and then stopped on purpose, at the turn of the year 2026 to 2027. Nothing here is broken. Only Azure and Google Cloud as cold stores wait for it. Each section says what exists, what is known, and how to go on. [gaps.md](gaps.md) lists everything that Go Arc has and this port does not, also what else is on hold without work to hand over.

"The log" is the write-ahead log here. A "schema file" (also "anchor") is an empty Parquet file with the columns of a table, which is written again when a column is added.

- [Azure Blob storage](#azure-blob-storage): the storage layer is finished and tested, the server does not use it
- [Google Cloud Storage](#google-cloud-storage): only read, no code
- [Backups to object stores and named targets](#backups-to-object-stores-and-named-targets): a plan
- [Restoring to S3](#restoring-to-s3): a design, no code
- [Prometheus remote write](#prometheus-remote-write): recorded cases, no code

## Azure Blob storage

`storage.backend` set to `azure`, `azblob` or `gcs` stops the start: `this port of Arc has only "local", "s3" and "minio" so far` (`pkg/arc_config/check.blood`).

### What is on main

| Part | Where | Pull request |
|---|---|---|
| Settings, logins (account key, SAS, connection string with either), addresses, signatures | `pkg/arc_azure/address.blood`, `sign.blood` | #250 |
| The client: read, write, delete, list, and what each error means | `pkg/arc_azure/object.blood`, `answer.blood`; requests and retries in `pkg/store_http` (S3 still has its own, in `pkg/arc_s3/client.blood`) | #258 |
| Uploads in blocks that cannot appear after they have failed (one exception in the spec: a block that something on the way repeats much later) | `pkg/arc_azure/upload.blood` | #272 |
| The layer that makes `storage.Storage` of any object store, and Azure behind it | `pkg/remote_storage`, `pkg/arc_azure/objects.blood` | #285 |

The rules are in [spec/storage.md](spec/storage.md), section 4a. The server does not use these packages: no file in `app/` imports them, only tests and the small programs that the scripts below run (`tests/azure_steps`, `tests/store_probe`).

### How it is tested

On Azurite, the emulator of Microsoft, in CI, job "Server and conformance", in the step that runs scripts side by side. The commands and the digest of the image are in `.github/workflows/ci.yml`. To run one of them by hand, start Azurite and set `AZURE_STORAGE_ACCOUNT`, `AZURE_STORAGE_KEY` and `AZURE_STORAGE_ENDPOINT` to its published test account.

| Script | What it does |
|---|---|
| `scripts/azure_probe.py` | asks the service the questions that its documentation leaves open, and compares with what the port expects |
| `scripts/azure_steps.py` | one call of the client after the other |
| `scripts/azure_uploads.py` | uploads over a line that loses, delays and repeats requests; compares every key with what it must hold |
| `scripts/store_promises.py … azure` | what every store promises, and what one process does to the uploads of another |

`azure_probe.py` is the only one that has run against a real account. It needs the name and key of an account in the environment and no endpoint. It makes one container with a random name and deletes that one only. On 2027-01-01 (UTC) it ran once against the real service (StorageV2, Standard_LRS, no hierarchical namespace, HTTPS), and no answer differed. What the service answered is marked **[Azure]** in the spec.

**Only on the emulator:** the client of the port itself, uploads over a bad line, and DuckDB's reads. **Never, anywhere:** requests with a SAS (only its parsing has tests), load, and a server on Azure, also one that is killed.

### Decisions, and why

- **Every upload is a list of blocks, also a small one.** (A write on a condition, `write_if`, is one request.) Azure has no id for an upload and no request that ends one. Whoever commits a list makes the object, so a commit that is still under way could make a file appear long after it was given up, and its rows would count twice. A commit that names only open blocks can work once, and only while they are open.
- **The fence.** `settle` stores a block of its own and commits a list. The service then drops all other open blocks of the key, and no earlier commit can work any more.
  - Where no object is, the list has only that block. This makes a mark object (`void` in the code) for a moment, which counts as missing everywhere and is deleted. At a key that ends in `.parquet` it is a valid Parquet file without rows, because DuckDB lists the container itself.
  - Where an object is, the list has the object's own blocks, so its content stays. It gets a new version, and loses tags, encryption scope and policies.
- **An upload holds a small block from its beginning.** So `settle` also ends an upload of another process that had sent nothing else yet.
- **One owner for each key.** `settle` ends all uploads to the key, so whoever calls it must know that nobody else writes there. This is the rule of `storage.Storage`, not one of Azure.
- **"Not stored" is said only when it is certain.** No answer, 408, any status from 500 on, and an answer without a code of Azure mean "unknown" at first. Then `settle` runs and the object is looked up (`Upload.resolve`), and only when that gives no certain answer either must the log keep the rows. So does a refusal of the last request: one that is refused because of a lease works when it is sent again after the lease has ended **[Azure]**.
- **Errors are told by the code of Azure, never by the status alone.** 404 is "no object" only with `BlobNotFound`. A missing container is an error.
- **The account key first, managed identity later.** The login is fixed for each layer today. Managed identity needs one that is read anew for each request, as `arc_s3.Keys` does it.

### The next steps, in this order

1. **S3 onto the shared layer.** `pkg/arc_s3/layer.blood` and `pkg/remote_storage/layer.blood` say nearly the same, and every change must be made twice until then.
   - Condition: every test of S3 passes unchanged, also `scripts/kill_server.py` with `S3=1`, `S3=1 COMPACT=1`, `S3=1 scripts/compact_delete.py`, `scripts/s3_keys.py`, `scripts/file_versions.py` and `scripts/store_promises.py` without `azure`.
   - Decide first whether S3's own client (`pkg/arc_s3/client.blood`) moves to `pkg/store_http` too.
   - Trap: on S3 `write` is one PUT and the last one wins; an upload in parts has an id, and dropping it ends no other (`Words.drops_all`).
2. **Batch deletes.** `AzureObjects.delete_all` sends one request for each object. Go Arc sends up to 256 in one.
3. **Queries**, see below.
4. **The server.** `app/object_store.blood` and `app/store_keys.blood` are written for S3, and `main.blood`, `server.blood`, `units.blood`, `health.blood` and `room.blood` ask for it too.
   - When `settle` cannot do its work, for example because of a lease or a policy, a flush waits and tries again, and its rows stay in the log. That wait needs a limit, and `/health` must say so. At the start, `check_uploads` in `app/object_store.blood` tries on S3 whether uploads can be ended; Azure needs the same.
   - Refuse at the start: a missing container, and an account with a hierarchical namespace, whose directories are listed as objects. `account()` in `scripts/azure_probe.py` shows how to ask for it (`x-ms-is-hns-enabled`); the port's client has no such request yet.
   - At the start, look for mark objects and uploads that a killed server has left (`storage.Storage.list_staged`), and settle those keys. Where an object is, its open blocks are not listed, so a delete must settle its key too.
   - Compaction, deletes and backups stay off, with a warning, until the next step has passed.
5. **The kill test.** `scripts/kill_server.py` and `compact_delete.py` on Azurite. Their proxy that loses answers (`scripts/lossy_store.py`) starts SeaweedFS, so it has to learn Azurite first; `azure_uploads.py` has a small one for it. Include the schema files: an upload of `_schema/<database>/<measurement>.parquet` whose answer is lost, and then the next one to the same key.
6. **Managed identity.**
7. **A run of the port itself against the real service**, beginning with `scripts/azure_steps.py`, before anybody is told that it works there.

### Queries with DuckDB

DuckDB reads Azure with its extension `azure`. DuckDB's makers sign it. It was tried with 1.5.6 on Linux and macOS, both arm64, and would be shipped and checked like `httpfs` (`scripts/fetch-httpfs.sh`, `pkg/query/httpfs.blood`). To read through the port's own client is not possible: the C interface of DuckDB 1.5.6 lets nobody add a file system.

The branch `hold/azure-queries` (commit ad946bec, from main at b348d542, not kept up to date) has `scripts/azure_duckdb.py`, which shows what is marked with (s) here. Everything is from the emulator, and what is not marked was tried by hand.

- (s) **A file that is replaced while a query reads it gives a mix of both contents, and no error.** It happened with DuckDB's default, with `validate_external_file_cache = 'VALIDATE_ALL'` and without the cache; with `NO_VALIDATION` there were too few replacements to tell. So a data file must never be written again under its name, and schema files must be read through a local copy (`pkg/query/copies.blood`), as on S3.
- (s) **Between two queries it notices a replaced file**, except with `validate_external_file_cache = 'NO_VALIDATION'`: then it gives the old answer. So `skips_checks` in `pkg/query/versions.blood` must be false for Azure.
- `settle` commits the same content again. Queries that ran meanwhile gave the same answers.
- (s) After the lockdown (DuckDB's settings are locked, and only named directories are allowed) a query can read only below the allowed prefix. But `COPY … TO 'azure://…'` below that prefix writes, and a secret can be replaced. Only the server's own check of the SQL (`pkg/arc_sql/validate.blood`) refuses both, so it must stay in front of every query.
- (s) The extension takes `HTTP_PROXY`, with its password, into a setting that a query can read. Empty `azure_http_proxy`, `azure_proxy_user_name` and `azure_proxy_password` before the lock, and refuse the start when a variable for a proxy is set, as for S3.
- On Linux its default transport finds no certificates. Set `azure_transport_option_type = 'curl'` before the lock. A private CA is then taken from `CURL_CA_INFO` only.
- A SAS was never tried with DuckDB. It would reach it in a connection string (`BlobEndpoint=…;SharedAccessSignature=…`). Take `sig` out of its error texts.
- Code that means S3 by name today. It has to tell "not on this disk" from "the version goes into the URL":
  - `copies_in` in `app/units.blood` switches the local copies of schema files on, so it matters most
  - `is_remote` and `cold_failure` in `pkg/query/files.blood`
  - `versioned`, `current_path` and `VERSION_LEAD` in `pkg/query/versions.blood`
  - `pkg/query/tables.blood`: the text for a vanished file, and `[5..]`, which cuts off `s3://` by its length; `azure://` has eight characters
  - `is_scope` and `secret_sql` in `pkg/query/httpfs.blood`
  - `versioned_paths` in `pkg/lifecycle/delete_scan.blood`

### Azure as the cold store

`tiered_storage.cold.backend = azure` in Go Arc, with its own settings `tiered_storage.cold.azure_*`. Today every cold store stops the start while tiering is on (`tiered_storage.cold.enabled`), so this waits for the cold store on S3, [#260](https://github.com/Basekick-Labs/arc-blood/pull/260), and for the steps above.

`pkg/tiering` only calls `storage.Storage`; what means S3 is the store, its keys and DuckDB's secret. Tiering needs from a store ([spec/tiering.md](spec/tiering.md)):
- writes on a condition (`write_if`, `read_version`), for the file that says which server owns the store, and for the lists of moved files. A 409 or 412 must never pass for success
- `settle`, so that a write whose answer was lost cannot arrive later
- a full listing or an error, never a part, and no directories in it
- a difference between "not there", "not allowed" and "not now". A file in the archive tier of Azure has a size but cannot be read; a query must then fail and not leave its rows out. Nobody has tried that

The layer has the first three on the emulator. Cold files get a new random name for each upload and are never written again, as the first point about queries demands. Files that Go Arc moved keep their names, and must not be written again either. An object that is gone has another text in DuckDB than on S3: `No files found that match the pattern "azure://…"`.

First step: the tests of these promises against the real service. Then a type for both stores in `app/` in place of `StoreOnS3`, and the refusal at the start goes last.

### Open questions

- Does the real service behave under load, and over a bad line, as the emulator does?
- What the service does when the id of `settle`'s block has another length than those of blocks that were open before a DELETE. On the emulator it works; on the service only the same length was asked.

## Google Cloud Storage

No code. Go Arc's side is read and described in [spec/storage.md](spec/storage.md), section 4.

**The obstacle:** a service account key file needs a signature with RS256. Blood has none (checked in v0.0.28), and this project writes no RSA of its own. So a key file must stop the start, with a text that names the ways that work.

Order in which to build the logins:
1. The metadata server. It also covers workload identity on GKE.
2. A file of the kind `authorized_user`.
3. A file of the kind `external_account`.

In Go Arc, `storage.gcs_credentials_file` takes a service account key only. The other kinds come from the default credentials: `GOOGLE_APPLICATION_CREDENTIALS`, then the file of `gcloud`, then the metadata server.

Go Arc refuses a bucket with a hierarchical namespace or with requester-pays at the start, when it may read the bucket's metadata, and has no conditional write there.

The store goes behind `remote_storage.Objects` like Azure. There is no official emulator, so it needs a fake of its own. **First step**, and it needs a real bucket: find out how an upload there is ended for certain, and which conditions a write can have; every rule of section 4a is an answer to these two questions for Azure. That DuckDB can read there without a key of the kind it knows for S3 is not checked.

## Backups to object stores and named targets

On hold by decision of 2026-12-31. It is to be taken up again if this port, which is an experiment, is a success.

With `backup.enabled` (the default), `backup.default_target`, `backup.target_names` and a section `[backup.targets.<name>]` in the file stop the start. Variables `ARC_BACKUP_TARGETS_<NAME>_*` alone are not noticed. [spec/backup.md](spec/backup.md) describes what exists. Two things are separate work and not on hold, and change the same package: data on S3 as the **source** ([#275](https://github.com/Basekick-Labs/arc-blood/pull/275)) and the restore ([#279](https://github.com/Basekick-Labs/arc-blood/pull/279)).

A target is a named destination. Without targets there is one destination without a name, `backup.local_path`, and its files and answers must not change.

**Plan**, each step useful alone:
1. One named target, a directory or S3. More than one is refused until step 2, so that no database goes elsewhere than the settings say.
2. Several. A target can have `databases`; everything else, `arc.db` and the configuration go to the default one.

**Decisions**
- A target inside the data, or the data inside a target, is refused. For directories compare inodes, again at run time, because mounts change. For S3 compare endpoint, bucket and prefix, at a `/`.
- Each target on S3 has its own client, CA file and keys, so that the CA of one is never trusted for another.
- The SHA-256 is made from the bytes that are sent, in one stream with bounded memory, never in a second read. Afterwards compare the size. The ETag of an upload in parts is no checksum of the content.
- A target that is down does not stop the server. The backup fails and names the target. Clients get the kind of failure, and the store's own text goes to the log. Keys are in no log, answer, manifest or index.
- Several targets share one hold and one listing, so all have the same moment. The manifest of the default target is written last: when it is there, the whole run is complete. If one target fails, the run fails and is removed from all.
- The configuration file holds keys, so it is not included by default when a target is remote.
- With one target the manifest has only `target`; `run_targets` comes from two on. A restore must refuse a backup that is only a part, and accept one that is wholly in one named target.

**Traps**
- A request without an answer can still take effect. When the manifest gets no answer, end its upload and then look: there means complete, not there means failed. When the store cannot be asked, it counts as failed but nothing is removed, since it may be complete.
- To remove a backup, end the manifest's upload first and delete the manifest first. Otherwise a late one brings it back.
- With local data on a disk without hard links and a slow target, compaction and deletes wait until everything is uploaded.
- The check of a target must also try to list and end uploads, because removing a backup needs those rights.

**First step:** read and check the settings. The branch `hold/backup-target` (commit af0fccb7, from main at b45cd9ba, not kept up to date) has one unfinished commit that reads them. It checks the names but not the values. It also takes out the refusal of `[backup.targets.<name>]` while nothing uses the settings, so a server built from it would ignore them: put that refusal back first, then write the checks. The refusals of the other two keys are still there. Then replace the constant `STORE` in `pkg/backup/catalog.blood` by a list of destinations with one entry, without a change in behaviour. Nothing of Go Arc is recorded for named targets; `conformance/cases/backup.toml` has only the destination without a name.

## Restoring to S3

A server with its data on S3 makes backups, and no server of this port can restore one to S3. The way out is in [spec/backup.md](spec/backup.md), under "Data on S3". The restore for local data is in `pkg/backup/restore.blood` and `swap.blood`; its route comes first, and everything here builds on it. Read from the code and the spec, nothing of it tried.

### What is different on S3

There is no rename, so many files cannot change places at once. And a request without an answer can still take effect: an `upload` or `copy` not after `settle`, a `write` at any time, and **a DELETE at any time, with nothing that ends it** ([spec/storage.md](spec/storage.md), section 4).

### Design

**A restored file gets a new name,** `x_rewrite_<digits>.parquet`, by the rule of `storage.strip_rewrite_suffix`. Under its old name, a DELETE from an earlier compaction could still arrive and take its rows away without an error. Also no key ever gets other bytes, and until old files are deleted, going back only means deleting the new ones.

- One function says which file of the backup a file in storage is. `compare` and `refuse_overlaps` both use it, so restoring twice changes nothing. It always compares bytes: a row DELETE makes such names too, with fewer rows.
- Each file gets its own digits, because a backup can have both `x` and `x_rewrite_1`. A suffix that is there is replaced, not repeated. The longer keys are checked before anything changes.
- A compaction manifest that was set aside is not put back, because it names files by their old keys.

**Steps.** `<tag>` is new for each restore. When the server is killed in a step, the next start does what the last column says, before the recovery of compaction, the log, and any request.

| Step | What happens | The next start |
|---|---|---|
| a | Files go to `_restore_staging/<tag>/<n>`, with their SHA-256 checked, while the server goes on | ends open uploads there and removes them |
| b | As with local data: hold of everything, databases closed, queries ended, ingest sealed | the same |
| c | Open uploads below the databases and their schema files are ended. Then the files are listed and compared again | the same |
| d | The journal `_restore_state/<tag>`, by `upload`: what comes, what goes, the schema files before and after | **completes the restore, from here on** |
| e | `copy` to the new keys, then a list shows each with its size | goes on |
| f | The mark `<tag>.placed` | goes on with g |
| g | Schema files written, old files and notes deleted, listed until they are gone | goes on |
| h | Journal deleted, then the marks, then the staging; databases opened | removes what is left |

- The start ends open uploads below `_restore_state/` before it looks, so no journal appears late.
- **Taking back** when e fails for good: the mark `<tag>.undo` comes first, then the new files are deleted. With it a start never completes the restore. After f nothing is taken back.
- The journal goes before its marks, and they go only when a list shows that it is gone. Otherwise a kill could turn taking back into completing.
- The journal is in the bucket, so a new machine with an empty disk completes the restore too. Only a staged `arc.db` is then missing.

It is a second exchange beside `swap.blood`, not one interface for both: between the steps before and after they have almost nothing in common.

### Order of work

1. Journal, exchange and start on S3, with tests in which each step fails once and each answer is lost once.
2. Names, pairing, staging and times of rows.
3. Route and start in the server; a test that kills the server in every step, also while it takes back, on a store that loses answers; a late DELETE; the conformance cases of the restore with data on S3.

### Open

- **How long writes are refused.** From b to h the databases take no writes, and that grows with the number of files. Not measured.
- **Times of the rows in the bucket**, which `merge` needs. The plan is to ask the DuckDB of the queries, which has `httpfs`, and the reader of the restore for the files of the backup. Not tried.

Not part of it: backups that are in an object store, files in cold storage, and Azure, which refuses `copy`.

## Prometheus remote write

On hold by decision of 2026-12-31. It is to be taken up again if this port, which is an experiment, is a success.

`POST /api/v1/write/prometheus` answers 404. It is version 1.0 of the protocol. The seven cases of Go Arc in `conformance/cases/prometheus.toml` have the status `todo`; `docs/spec/conformance.md` says what they do not cover. The four metrics `arc_prometheus_remote_write_*` exist and stay 0. The answers are in `conformance/golden/prometheus/`, so nothing has to be recorded again. There is no code; the plan is below.

What is known from Go Arc's source (`internal/api/prometheus_remote_write.go` at 047188b2):
- The body is one Snappy **block**, not the framed format, and inside it a protobuf message. A block that declares more than 32 times its size plus 1024 bytes is refused before anything is allocated.
- Each metric is a measurement, each label a tag column, and the sample goes into the column `value`. In the name of a metric every character that is not an ASCII letter, a digit or `_` becomes `_`; what then does not begin with a letter or is longer than 128 characters is left out. Milliseconds become microseconds.
- Limits: 100,000 series, 1 million samples, 1 million labels, 4 million cells. A request may have `server.max_payload_size`, at most 100 MiB, and that holds three times: compressed, decoded, and for the bytes of the labels, which every sample repeats.
- A series that cannot be stored is left out and named, and the others are written. Staleness markers are left out without a word; histograms and exemplars are left out and named. A label with an empty value counts as no label, one with an empty name drops the series.
- The whole request is admitted to the write-ahead log at once. One that could never fit gets 413 and not 503, because Prometheus sends a 503 again for ever.
- A request with nothing but staleness markers gets 204. One where something was left out and named gets 400 with the text for a partial write, and the rest is stored. Over a limit is 413, a malformed body 400, a wrong `Content-Encoding` or `Content-Type` 415. Prometheus gives up on a 4xx (429 can be set to be sent again) and sends a 5xx again, so what can never succeed must be a 4xx.
- Order of the checks: `x-arc-wait` (refused), the database (`?db=`, the header wins, else `default`), headers, room for the request, decode, permission for each measurement, types, room in the log, write.

**Plan:** a package of its own like `pkg/arc_tle`, the smallest example of a write format: decode, one batch for each metric, then `ingest.settle_entry`, `type_refusal` and `write_entries`. Nothing new in the buffer. Before it decodes, it should take its room from the limit for writes in flight (`ingest.max_write_bytes_in_flight`), with the size from the Snappy header. The port does not have that limit yet, see row 8 in [gaps.md](gaps.md): build it first.

**First step:** the Snappy block and the protobuf message alone, with their limits, tested with the bodies that the runner builds from the recorded cases and with damaged ones; it reads what strangers send. Blood has the first-party packages `snappy` (`decompress`, with a limit for the output) and `proto`; neither is tried on these bodies. Then the route, and set the cases from `todo` to `pass` one by one.
