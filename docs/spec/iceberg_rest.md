# Iceberg REST catalog (pkg/iceberg_rest)

Reference: Go Arc `047188b2`, `internal/api/iceberg_catalog.go` and `internal/iceberg/published.go`. **[O]** = observed by running it. **[diff]** = differs on purpose. Clients such as PyIceberg, Spark, Trino and DuckDB find the exported tables over HTTP. They read the files themselves, with their own access to the storage. The catalog never writes.

**State:** the routes are in the server, and like the export (`iceberg.md`) only the server for tests, `arc.with_export.main`, lets `iceberg.rest_catalog_enabled = true` through. In the server for users it stops the start until the export is turned on there. `scripts/catalog_server.py` writes to that server and reads the exported tables through its catalog. `tests/catalog_probe` serves these routes alone, and its `check.py` reads tables of the real export through them, with PyIceberg and DuckDB.

Scope: a local disk. No cluster, no edge sync, and no `iceberg.load_export_min_interval`.

## 1. Settings

`iceberg.rest_catalog_enabled` without `iceberg.enabled` stops the start with Go's text. While the catalog is off there are no routes under `/iceberg`. The line at the start has no field `rbac` as in Go **[diff]**: teams are not in the server yet, so each token that may read sees all tables. The warehouse and the prefix come from the export as it has resolved them (`catalog_settings` in `app/catalog.blood`), so both always mean the same directories.

`Catalog.Live(Settings)`: the store, the prefix of the namespaces (`iceberg.namespace_prefix`), the warehouse as a directory below the root of the store ("" for the root), and the settings that `/v1/config` offers. Never put a secret into those.

## 2. Routes (ids 1400 to 1499)

| Path below `/iceberg/v1` | Answer |
|---|---|
| `/config` | `defaults`, `endpoints`, `overrides`. `endpoints` has only reads, so clients do not try to write |
| `/namespaces` | each database with a published table; `?parent=x` is an empty list |
| `/namespaces/N` | the name, and no properties |
| `/namespaces/N/tables` | the tables |
| `/namespaces/N/tables/T` | `metadata-location`, `metadata`, an empty `config` |
| `/namespaces/N/views` | an empty list; `/views/V` is 404 |

- No paging: `pageSize` and `pageToken` are ignored [O].
- HEAD on a namespace or a table is 204. On the lists it is 200 [O].
- Every other GET or HEAD at or below `/iceberg` is 404, and every other method 406, also on the paths above [O]. The route of `Routes.add_rest` answers these.
- Errors have Iceberg's form: `{"error":{"code":…,"message":…,"type":…}}`. Only the 401 is the server's.
- A name is decoded once. `+` stays. A message has the name as it was sent [O].
- **[diff]** A path with a wrong escape such as `%zz` never gets here: the server refuses the request. Go says 404.

## 3. Rights

- A token that may read nothing gets 403 on every path, also one that does not exist [O]. Each request asks this first (`door`).
- The lists have only what the token may read. Everything else gets the same 404 as something that does not exist, with the same text [O].
- A token with a role on a database without tables gets empty lists [O].
- Rights that cannot be read are 503, never 404.

## 4. Names and places

- The namespace of database `d` is `<prefix>_d`. A table is in `<warehouse>/<prefix>_d.db/T`. When `d` has a dot, the directory is `__iceberg_namespace_v1__:["<prefix>_d"].db`, and only this one way to write it counts. A directory of two levels is not ours.
- Clients and a database with a dot [O]: PyIceberg 0.12 finds the table and cannot read its files, because it does not decode the location. DuckDB 1.5.6 does not find it: it takes the dot for the border between two levels. New databases cannot have a dot.
- With the warehouse at the root of the store, a table can also be beside its data, in `d/T/metadata`; Go writes it there with `iceberg.layout=colocated`. The place in the warehouse comes first.
- Not served: names that begin with `.` or `_`, or have `/`, `\`, `%` or a control character; names that the store refuses; the warehouse's own directories. In the warehouse also names with `#` or `?` [O].
- `metadata-location` in the warehouse has the names as they are and only the root encoded [O]. Beside the data, all of it is encoded.
- With a prefix that has a dot, nothing is served.
- **[diff]** A name counts only as it is written on the disk, also where the disk takes `CPU` for `cpu`: anything else is 404. Otherwise the rights to one name would open the other.
- **[diff]** Links are not followed, because they can lead out of the store. A linked database or table is not listed. When it is asked for, or when the directory of the warehouse, `metadata`, the hint or the version is a link, the answer is 503 and not 404: something is there. Tables in the warehouse stay listed when the directory with the data of their database is a link. The log names each link once, with what to do; the client gets no path.
- So it is in the rest of the server, as in Go [O]: below the storage root, queries refuse what is behind a link, also for the directory of a whole database, and compaction does not find it. Writes do follow it: their rows are stored and cannot be read until the link is replaced. A backup follows the link of a database and refuses that of a measurement **[diff]**. The storage root itself can be a link, and a disk mounted below it is no link.

## 5. Which version

`version-hint.text` names it. Its number can have blanks around it, a `+` and zeros in front [O]; **[diff]** only ASCII blanks. No hint is 404. Everything below is 503 with the reason only in the log, because it can name other databases and paths. A client may drop a table that it no longer finds, so "not there" is only said when it is certain.

- the hint is no number, or its file is missing
- the metadata is not valid JSON, or one of `current-snapshot-id`, `location` and `snapshots` has a wrong type; **[diff]** for `location` also where it is not compared. `null` and `{}` are served [O]. The last of equal keys counts, and letter case in keys does not [O]
- the current snapshot is not in the list, or its manifest list is missing or outside the warehouse. It can be a URI or a path [O].
- beside the data: `location` is another directory
- **[diff]** the metadata has more than 64 MiB
- **[diff]** the root of the store is not there. A mount point without its disk cannot be told from an empty store, as in Go, and neither can a warehouse whose directory is missing

**[diff]** When a version cannot be used, the hint is read once more. If it names another version now, that one is served: the export may have published meanwhile.

The metadata is copied, without blanks and with `<`, `>`, `&`, U+2028 and U+2029 escaped. Numbers stay as they are written.

## 6. Lists and limits

- A table is listed when it has a hint, whether it can be served or not [O]. A failure is 503, never a shorter list; only links are left out (section 4).
- Lists are kept for 30 s, as in Go, but not empty ones and no failures. All who ask for a list at the same time get what comes of one reading. A table is read each time.
- **[diff]** Limits, so that a client cannot take all workers: together 11 of the 16 that queries leave free (`app/main.blood`, `server_options`). The next request gets 503 with `Retry-After: 1`.
  - Tables: 4 are read at a time, and 2 more requests wait for up to 5 s.
  - Lists: 3 requests make one or wait for one. A list that is kept needs no place.
  - Of tables with more than 4 MiB of metadata, 2 at a time. These are sent as a stream, and the place is free when the client has the body, so slow clients cannot fill the memory with them. The next one is refused at once and does not wait. Two very slow clients can hold up other large tables, but not the small ones.
  - `/config` and errors do not count.
- A list may take 60 s. It ends with 503 when the server stops, so that a slow disk does not hold up the end of the server.

## 7. Tests

`golden_tests.blood` has the answers of a running Go Arc: the plain ones, those for the three places of a warehouse, and those for damaged metadata. The other tests are for the rights on every path and method, faults of the storage, a version that is published during the request, and the limits.
