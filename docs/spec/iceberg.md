# Iceberg export: spec and plan

Reference: Go Arc at 047188b2, `internal/iceberg/`, `cmd/arc/main.go`, `internal/config/config.go`. Everything about Go here is read in the source, not run. The port's side is a plan; nothing of it is written yet.

Scope: one server, data on the local disk, no cluster. Later or never: S3, the REST catalog, Glue, the cold tier, `iceberg.layout=colocated`, edge sync.

## 1. What it does

Each measurement gets an Iceberg table. Its data files are Arc's own Parquet files at the place where they are; nothing is copied or rewritten. Only metadata is written. Other engines read the table; Arc does not.

A pass compares two lists: the files that a query of Arc would read now, and the files in the table's current snapshot. What differs goes into one new snapshot. A pass that fails is repeated and finds the same difference, so no change can get lost, whoever made it.

## 2. Config

| Key (`iceberg.`) | Default | In the first slices |
|---|---|---|
| `enabled` | false | yes. Only with `storage.backend` `local`; otherwise the server does not start |
| `warehouse` | `""` = the storage root | yes. Must be in the storage root, else no start |
| `namespace_prefix` | `arc` | yes. No dot |
| `reconcile_interval` | 300 s | yes, at least 1 |
| `ingest_export_interval` | 60 s | yes. 0 = only the timed pass |
| `retain_snapshots` | 10 | yes, at least 1 |
| `min_version_age` | 300 s | yes |
| `orphan_sweep_enabled` | true | yes |
| `catalog_db_path` | the file of `auth.db_path` | yes |
| `ingest_append_enabled`, `ingest_export_concurrency`, `reconcile_concurrency` | true, 8, 0 | read and checked; one pass at a time until measurements ask for more |
| `layout` | `warehouse` | another value stops the start |
| `rest_catalog_enabled`, `glue.enabled` | false | true stops the start, so nobody believes that it works |
| `namespace_migration_dry_run`, `cold_rescan_interval`, `load_export_min_interval`, `export_lag_table_series` | | read, no effect |

## 3. What is on the disk

```
<warehouse>/<prefix>_<db>.db/<measurement>/metadata/
    00004-<uuid>.metadata.json   the version that the catalog names
    v4.metadata.json             a copy of it, for readers without a catalog
    version-hint.text            "4", without a line break
    <uuid>-m0.avro               manifests
    snap-<id>-<n>-<uuid>.avro    manifest lists
```

- Files have mode 0600. The hint is written last, and each file through a temporary name and `rename`, so a reader sees the old version or the new one.
- Catalog: the SQLite tables of iceberg-go, `iceberg_tables` and `iceberg_namespace_properties`, catalog name `arc`. So PyIceberg's SQL catalog can open them too, and Go Arc can take over the directory, and the port Go's.
- Locations are absolute, `file:///…`, percent-encoded as Go does. A directory that was moved needs new tables; the port says so and does not guess.

### The table
- Format version 2. Fields 1 to N in the order of the first schema, all optional. New columns are added at the end with the next id, never renamed or removed.
- Partition: `day(time)`, name `time_day`, field id 1000. A measurement without a `time` column has none.
- `schema.name-mapping.default`, because Arc's Parquet files have no field ids. It is written again whenever a column is added.
- Types: Int64 `long`, Int32 `int`, Float64 `double`, Float32 `float`, String `string`, Binary `binary`, Boolean `boolean`, Timestamp with a zone `timestamptz`, without `timestamp`, Date32 `date`, Decimal128 `decimal(p,s)`. Any other type, or two files with different types for a column, fails the measurement: an error in the log, and the table stays at its last snapshot. `int` to `long` and `float` to `double` are not promoted, as in Go.

### A data file's entry
Path, size, number of rows, day, and for each column the number of values and nulls and the bounds, from the footer. A string bound is cut to 16 characters, an upper one is raised after the cut, and left out where that is impossible. A wrong bound makes a reader skip rows, so a missing one is always the better choice: none for NaN, none where the footer has none.

A file is left out, counted and named in the log, when its rows are of more than one UTC day or have no time. When only the statistics are missing, the day is read from the rows. A file whose size is not the listed one waits for the next pass.

## 4. Which files count

The list is the one of Arc's queries, through the same call, so both agree by construction: the listing of the measurement, without the inputs of a compaction whose output is in place, without a file that a row delete has replaced, and without outputs that are not yet valid. When that call says `Busy`, or a file under the measurement cannot be used, the pass ends without a commit. It is never read as "the file is gone".

Not databases: `<prefix>_*.db` in the storage root, and the directory of a warehouse below the root, by its first path segment. They are missing in every listing (databases, retention, compaction, backup's list of databases), and writing to or creating such a name is refused with 400. `wh` never matches `wh-other`: comparisons are by whole segments.

## 5. When a pass runs, and what goes into its snapshot

| Change | Who tells | The next snapshot |
|---|---|---|
| Flush | the buffer, after the file is in place | adds the file; at most one each `ingest_export_interval` for a table |
| Compaction, hourly and daily | the job, once queries read the output | adds the output and removes the inputs, together |
| Row delete | the job, once queries read the new file | adds the new file and removes the old one, together |
| Retention | the run, before it deletes | removes the files |
| Database delete | the delete | the tables are dropped, see 7 |
| Import, restore, files put there by hand | nobody | the timed pass finds them |

A file that replaces others is never in a snapshot beside them, and never missing while they are gone. Files that are only added may be spread over several commits, at most 256 in each.

### Files that a snapshot names must not vanish

Go deletes first and exports afterwards. Between the two, an external query of the current snapshot fails because a file is missing. The port turns that around **[diff]**:

1. Whoever removes files calls `Export.leaving(paths)` when Arc's own queries no longer read them, at the point where it waits for those queries anyway.
2. The export commits a snapshot without them. The call returns when that is published, or after at most 30 seconds.
3. Then the files are removed.

- Waiting has a limit because the export must never keep Arc from freeing space or from obeying a delete. After the limit, or when the export is broken, the files are removed all the same, a warning names the table, and the next pass repairs it. With a nearly full disk (the disk gate is closed) nobody waits.
- Until they are gone, the paths stay in a list in memory, so a pass does not add them again. After a restart that list is empty: the file is then there and counts, or it is gone.
- A reader that has already planned its query with the older snapshot can still fail. Nothing but keeping the files would help, and Arc does not keep deleted data.

**History.** A pass that removes files also ends the history: only the new snapshot stays. Older ones would name files that are gone, or bring back deleted rows. Passes that only add files keep the last `retain_snapshots`. So time travel reaches back to the last removal at most. As in Go.

**Metadata.** Versions `v<N>` beyond `retain_snapshots` + 1 are deleted once their successor is older than `min_version_age`. Manifests that no metadata file on the disk names are deleted after max(1 h, 2 × `reconcile_interval`). If any metadata file cannot be read, nothing is swept. Data files are never deleted here.

## 6. A commit, and a crash in it

1. Write the manifests, the manifest list and `NNNNN-<uuid>.metadata.json`; sync the files and the directory.
2. Move the catalog's row from the old location to the new one, on the condition that it still has the old one.
3. Write `v<N>.metadata.json`, then the hint.

| The process ends | Afterwards |
|---|---|
| before 2 | the table is at its old version; the new files are swept later |
| between 2 and 3 | the catalog is ahead of the hint. The next pass publishes `v<N>` and the hint, also when it has nothing to commit |
| after 3 | done |

**The catalog and the warehouse disagree** when one of them is restored from a backup. The published version wins when it has the same `table-uuid` and a higher number: the row is moved to it. Metadata that the row names and that is missing, with nothing published, is an error in the log, never a new table over the old one. The number of a version never goes back.

## 7. Deleting a database

First the tables' rows leave the catalog, then the hint, then the other metadata, and only then the data, all under a lock against passes of this database **[diff]**: Go removes the metadata after the data. A crash in between leaves metadata without a row; the next delete of the name or the next pass removes it, because a listing finds no measurement for it. A database created again under the same name gets new tables with a new `table-uuid`.

## 8. What we write ourselves

Blood's packages have Parquet, Arrow, deflate, JSON and SQLite, and nothing for Avro or Iceberg.

| Part | Size | Risk |
|---|---|---|
| Avro object container files: writer and reader, codecs `null` and `deflate`, records, unions with null, maps, arrays, `fixed`, the logical types that manifests use | medium | a wrong field id is accepted by one reader and refused by another |
| Table metadata as JSON, read and written, unknown keys kept | small | |
| Manifests and manifest lists, version 2, with inherited sequence numbers | medium | the inheritance rules |
| Bounds as Iceberg's bytes | small | wrong bounds lose rows without an error |
| Commit, catalog rows, publishing | medium | the order in section 6 |
| The comparison and the scheduler | medium | sections 4 and 5 |

The reader of Avro follows the schema in the file and not our own, because Go's manifests have fields in another order. Input is data from a disk: a damaged length must fail and not end the server.

## 9. Interface

```
service Export {
    fn added(database, measurement, path)        // after a flush; never waits
    fn changed(database, measurement)            // look again soon; never waits
    fn leaving(database, measurement, paths)     // at most 30 s, see 5
    fn drop_database(database) fails { Error }
    fn reserved(name) -> bool                    // also with the export off: the directories stay
}
```

`Export.Off` does nothing. No routes in these slices, so no range of ids is needed; the REST catalog will ask for one. The metrics are Go's `arc_iceberg_…`.

`pkg/iceberg` needs `compaction` (the view of a measurement), `storage` and SQLite. `ingest`, `compaction` and `lifecycle` must not need it in turn: they get a small service of their own (`wal.Flusher` is the model), and `app/` connects them.

## 10. Slices

1. **Format.** Avro, metadata, manifests, bounds. Fixtures: tables that Go Arc wrote, read by the port; tables that the port wrote, read by DuckDB and PyIceberg. Nothing in the server yet. This one decides whether the plan holds, so it comes first.
2. **One table.** Create, add, remove, history, publishing, catalog rows, and a crash at every step of section 6.
3. **The export in the server.** Config, timed pass, names that are reserved, metrics. From here on the feature can be used; removals go Go's way, with the gap.
4. **Told by others.** Flush, compaction, row delete, retention, database delete, `leaving`.
5. **Cleaning.** Old versions, orphaned manifests, merging of manifests, a restored catalog.

## 11. Tests

From the first slice that has a warehouse on:
- The warehouse at the default, in a subdirectory `wh`, and in `a/b/wh`; beside it a database `wh-other`; prefixes `arc` and `arc2` with databases whose names begin alike; a storage root reached through a symbolic link; a name with a space and one with `%`.
- The same rows through Arc, DuckDB's `iceberg_scan` (by the directory and by the metadata file) and PyIceberg (by the SQL catalog), after each kind of change in section 5, also with a filter on time and on a string, because that is where wrong bounds show.
- An external reader that queries without a pause during flushes, compaction, row deletes and retention: no wrong count, and no missing file when `leaving` was in time.
- Kills during commits; afterwards each row is there once for every reader.
- Go Arc on the port's directory, and the port on Go's: the same table goes on, with the same `table-uuid`.
- Damaged Avro and JSON files, with random bytes: an error, never the end of the server.

## 12. Open questions

1. `leaving` (section 5) changes jobs of compaction, row delete and retention: is that fine for their owners, and is 30 seconds right for the HTTP request of a row delete?
2. PyIceberg as the second reader, in a container and from PyPI. It is not a dependency of the server. In CI too, or only by hand?
3. DuckDB's extension comes from its extension server. May CI load it, pinned by version and checksum?
