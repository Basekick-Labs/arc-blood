# On hold

Work that was begun or planned and then stopped on purpose, at the turn of the year 2026 to 2027. Nothing here is broken, and nothing waits for it. Each section says what exists, what is known, and how to go on. [gaps.md](gaps.md) lists everything that Go Arc has and this port does not.

- [Azure Blob storage](#azure-blob-storage): the storage layer is finished and tested, the server does not use it
- [Google Cloud Storage](#google-cloud-storage): only read, no code
- [Backups to object stores and named targets](#backups-to-object-stores-and-named-targets): a plan
- [Prometheus remote write](#prometheus-remote-write): recorded cases, no code

## Azure Blob storage

`storage.backend` set to `azure`, `azblob` or `gcs` stops the start: `this port of Arc has only "local", "s3" and "minio" so far` (`pkg/arc_config/check.blood`).

### What is on main

| Part | Where | Pull request |
|---|---|---|
| Settings, logins (account key, SAS, connection string with either), addresses, signatures | `pkg/arc_azure/address.blood`, `sign.blood` | #250 |
| The client: read, write, delete, list, and what each error means | `pkg/arc_azure/object.blood`, `answer.blood`; requests and retries for every store in `pkg/store_http` | #258 |
| Uploads in blocks that cannot appear after they have failed | `pkg/arc_azure/upload.blood` | #272 |
| The layer that makes `storage.Storage` of any object store, and Azure behind it | `pkg/remote_storage`, `pkg/arc_azure/objects.blood` | #285 |

The rules are in [spec/storage.md](spec/storage.md), section 4a. The server does not use these packages: no file in `app/` imports them, only tests and the small programs that the scripts below run (`tests/azure_steps`, `tests/store_probe`).

### How it is tested

On the emulator Azurite, in CI, job "Server and conformance", step "Azure Blob storage on an emulator". The commands and the digest of the image are in `.github/workflows/ci.yml`. To run one of them by hand, start Azurite and set `AZURE_STORAGE_ACCOUNT`, `AZURE_STORAGE_KEY` and `AZURE_STORAGE_ENDPOINT` to its published test account.

| Script | What it does |
|---|---|
| `scripts/azure_probe.py` | asks the service the questions that its documentation leaves open, and compares with what the port expects |
| `scripts/azure_steps.py` | one call of the client after the other |
| `scripts/azure_uploads.py` | uploads over a line that loses, delays and repeats requests; compares every key with what it must hold |
| `scripts/store_promises.py … azure` | what every store promises, and what one process does to the uploads of another |

`azure_probe.py` is the only one that may run against a real account. It needs the name and key of an account in the environment and no endpoint. It makes one container with a random name and deletes that one only. On 2027-01-01 (UTC) it ran once against the real service (StorageV2, Standard_LRS, no hierarchical namespace, HTTPS), and no answer differed. What the service answered is marked **[Azure]** in the spec.

**Everything else has run only on the emulator:** the client of the port itself, a SAS, uploads over a bad line, load, DuckDB's reads, and a server that is killed.

### Decisions, and why

- **Every upload is a list of blocks, also a small one.** Azure has no id for an upload and no request that ends one. Whoever commits a list makes the object, so a commit that is still under way could make a file appear long after it was given up, and its rows would count twice. A commit that names only open blocks can work once, and only while they are open.
- **The fence.** `settle` stores a block of its own and commits only that one. The service then drops all other open blocks of the key, and no earlier commit can work any more. Where no object is, this makes a mark object for a moment. It counts as missing everywhere and is deleted. At a key that ends in `.parquet` it is a valid Parquet file without rows, because DuckDB lists the container itself.
- **An upload holds a small block from its beginning.** So `settle` also ends an upload of another process that had sent nothing else yet.
- **One owner for each key.** `settle` ends all uploads to the key, so whoever calls it must know that nobody else writes there. This is the rule of `storage.Storage`, not one of Azure.
- **"Not stored" is said only when it is certain.** No answer, 408, any status from 500 on, and an answer without a code of Azure mean "unknown", and the log must keep the rows. So does a refusal of the last request: one that is refused because of a lease works when it is sent again after the lease has ended **[Azure]**.
- **Errors are told by the code of Azure, never by the status alone.** 404 is "no object" only with `BlobNotFound`. A missing container is an error.
- **The account key first, managed identity later.** The login is fixed for each layer today. Managed identity needs one that is read anew for each request, as `arc_s3.Keys` does it.

### The next steps, in this order

1. **S3 onto the shared layer.** `pkg/arc_s3/layer.blood` and `pkg/remote_storage/layer.blood` say nearly the same, and every change must be made twice until then.
   - Condition: every test of S3 passes unchanged, also `scripts/kill_server.py` with `S3=1`, `scripts/s3_keys.py`, `scripts/file_versions.py` and `scripts/lossy_store.py`.
   - Trap: on S3 `write` is one PUT and the last one wins; an upload in parts has an id, and dropping it ends no other (`Words.drops_all`).
2. **Batch deletes.** `AzureObjects.delete_all` sends one request for each object. Go Arc sends up to 256 in one.
3. **Queries**, see below.
4. **The server.** `app/object_store.blood` and `app/store_keys.blood` are written for S3, and `main.blood`, `server.blood`, `units.blood`, `health.blood` and `room.blood` ask for it too.
   - `/health` must show when `settle` cannot do its work, and the wait for it needs a limit. Until `settle` has worked, the rows stay in the log.
   - Refuse at the start: a missing container, and an account with a hierarchical namespace, whose directories are listed as objects.
   - At the start, look for mark objects that a killed server has left (`open_uploads`), and settle those keys.
   - Compaction, deletes and backups stay off, with a warning, until the next step has passed.
5. **The kill test.** `scripts/kill_server.py` and `compact_kill.py` with Azurite behind the proxy that loses answers. Include the schema files: an upload of `_schema/<database>/<measurement>.parquet` whose answer is lost, and then the next one to the same key.
6. **Managed identity.**
7. **A run of the port itself against the real service**, before anybody is told that it works there.

### Queries with DuckDB

DuckDB reads Azure with its extension `azure`. DuckDB's makers sign it. It was tried with 1.5.6 on Linux and macOS, both arm64, and would be shipped and checked like `httpfs` (`scripts/fetch-httpfs.sh`, `pkg/query/httpfs.blood`). To read through the port's own client is not possible: the C interface of DuckDB 1.5.6 lets nobody add a file system.

The branch `hold/azure-queries` (from main at b348d542, not kept up to date) has `scripts/azure_duckdb.py`, which shows what is marked with (s) here. Everything is from the emulator, and what is not marked was tried by hand.

- (s) **A file that is replaced while a query reads it gives a mix of both contents, and no error.** It happened with DuckDB's default, with `validate_external_file_cache = 'VALIDATE_ALL'` and without the cache; with `NO_VALIDATION` there were too few replacements to tell. So a data file must never be written again under its name, and schema files must be read through a local copy (`pkg/query/copies.blood`), as on S3.
- (s) **Between two queries it notices a replaced file**, except with `validate_external_file_cache = 'NO_VALIDATION'`: then it gives the old answer. So `skips_checks` in `pkg/query/versions.blood` must be false for Azure.
- `settle` commits the same content again. Queries that ran meanwhile gave the same answers.
- (s) After the lockdown a query can read only below the allowed prefix. But `COPY … TO 'azure://…'` below that prefix writes, and a secret can be replaced. Only the server's own check of the SQL (`pkg/arc_sql/validate.blood`) refuses both, so it must stay in front of every query.
- (s) The extension takes `HTTP_PROXY`, with its password, into a setting that a query can read. Empty `azure_http_proxy`, `azure_proxy_user_name` and `azure_proxy_password` before the lock, and refuse the start when a variable for a proxy is set, as for S3.
- On Linux its default transport finds no certificates. Set `azure_transport_option_type = 'curl'` before the lock. A private CA is then taken from `CURL_CA_INFO` only.
- A SAS was never tried with DuckDB. It would reach it in a connection string (`BlobEndpoint=…;SharedAccessSignature=…`). Take `sig` out of its error texts.
- Code that asks for S3 by name today, and has to tell "not on this disk" from "the version goes into the URL": `copies_in` in `app/units.blood` (it switches the local copies on, so it matters most), `is_remote` in `pkg/query/files.blood`, `versioned` and `current_path` in `pkg/query/versions.blood`, the vanished file in `pkg/query/tables.blood`, and the paths of a delete in `pkg/lifecycle/delete_scan.blood`.

### Open questions

- **Azure as the cold store** (`tiered_storage.cold.backend = azure` in Go Arc, with its own settings `tiered_storage.cold.azure_*`). `pkg/tiering` names no S3, it only calls `storage.Storage`. What names S3 is in `app/`: the store itself, its keys and the secret for DuckDB. Tiering needs from a store ([spec/tiering.md](spec/tiering.md)):
  - writes on a condition (`write_if`, `read_version`), for the owner file and the lists. A 409 or 412 must never pass for success.
  - `settle`, so that a write whose answer was lost cannot arrive later.
  - a full listing or an error, never a part, and no directories in it.
  - a difference between "not there", "not allowed" and "not now". A file in the archive tier of Azure has a size but cannot be read; a query must then fail and not leave its rows out. Nobody has tried that.

  The layer has the first three on the emulator. Cold files get a new random name for each upload and are never written again, as the first point about queries above demands; files that Go Arc moved keep their names, and must not be rewritten either. An object that is gone has another text in DuckDB than on S3: `No files found that match the pattern "azure://…"`. First step: the tests of these promises against the real service, then a type for both stores in `app/` in place of `StoreOnS3`, and the refusal at the start last.
- Does the real service behave under load, and over a bad line, as the emulator does?
- What the service does when the block of `settle` has another length than blocks that were open before a DELETE. On the emulator it works; on the service only the same length was asked.

## Google Cloud Storage

No code. Go Arc's side is read and described in [spec/storage.md](spec/storage.md), section 4.

**The obstacle:** a service account key file needs a signature with RS256. Blood has none (checked in v0.0.28), and this project writes no RSA of its own. So a key file must stop the start, with a text that names the ways that work.

Order of the logins:
1. The metadata server. It also covers workload identity on GKE.
2. A file of the kind `authorized_user`.
3. A file of the kind `external_account`.

Go Arc refuses a bucket with a hierarchical namespace or with requester-pays at the start, and has no conditional write there.

The store goes behind `remote_storage.Objects` like Azure. There is no official emulator, so it needs a fake of its own. First find out how an upload there is ended for certain, and which conditions a write can have; every rule of section 4a is an answer to these two questions for Azure. That DuckDB can read there without a key of the kind it knows for S3 is not checked.

## Backups to object stores and named targets

`backup.default_target`, `backup.target_names` and `backup.targets.<name>.*` stop the start. [spec/backup.md](spec/backup.md) describes what exists. Data on S3 as the **source** of a backup is separate work and not on hold.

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

**First step:** read and check the settings. The branch `hold/backup-target` (from main at b45cd9ba, not kept up to date) has one unfinished commit that reads them. It has no checks of the values, and it takes out the refusal at the start while nothing uses the settings, so a server built from it would silently ignore them: put both back first. Then replace the constant `STORE` in `pkg/backup` by a list of destinations with one entry, without a change in behaviour. Nothing of Go Arc is recorded for named targets; `conformance/cases/backup.toml` has only the destination without a name.

## Prometheus remote write

`POST /api/v1/write/prometheus` answers 404. It is version 1.0 of the protocol. The seven cases of Go Arc in `conformance/cases/prometheus.toml` have the status `todo`; `docs/spec/conformance.md` says what they do not cover. The four metrics `arc_prometheus_remote_write_*` exist and stay 0. The answers are in `conformance/golden/prometheus/`, so nothing has to be recorded again. There is a plan and no code.

What is known from Go Arc's source (`internal/api/prometheus_remote_write.go` at 047188b2):
- The body is one Snappy **block**, not the framed format, and inside it a protobuf message. A block that declares more than 32 times its size plus 1024 bytes is refused before anything is allocated.
- Each metric is a measurement, each label a tag column, and the sample goes into the column `value`. In the name of a metric every character that is not an ASCII letter, a digit or `_` becomes `_`. Milliseconds become microseconds.
- Limits: 100,000 series, 1 million samples, 1 million labels, 4 million cells. A request may have `server.max_payload_size`, at most 100 MiB, and that holds three times: compressed, decoded, and for the bytes of the labels, which every sample repeats.
- A series that cannot be stored is left out and named, and the others are written. Staleness markers, histograms and exemplars are not stored. An empty label counts as no label.
- The whole request is admitted to the write-ahead log at once. One that could never fit gets 413 and not 503, because Prometheus sends a 503 again for ever.
- A request with nothing but staleness markers gets 204. One with a series left out gets 400 with the text for a partial write, and the rest is stored. Over a limit is 413, a malformed body 400. Prometheus gives up on a 4xx and sends a 5xx again, so what can never succeed must be a 4xx.
- Order of the checks: `x-arc-wait` (refused), the database (`?db=`, the header wins, else `default`), headers, decode, permission for each measurement, types, write.

**Plan:** a package of its own like `pkg/arc_tle`, the smallest example of a write format: decode, one batch for each metric, then `ingest.settle_entry`, `type_refusal` and `write_entries`. Nothing new in the buffer. Before it decodes, it must take its room from the limit for writes in flight (`ingest.max_write_bytes_in_flight`), with the size from the Snappy header.

**First step:** the Snappy block and the protobuf message alone, with their limits, tested with the bodies that the runner builds from the recorded cases and with damaged ones; it reads what strangers send. Blood has the first-party packages `snappy` (`decompress`, with a limit for the output) and `proto`; neither is tried on these bodies. Then the route, and set the cases from `todo` to `pass` one by one.
