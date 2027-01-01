# Iceberg export: spec and plan

Reference: Go Arc at 047188b2, `internal/iceberg/`, `cmd/arc/main.go`, `internal/config/config.go`. Most about Go here is read in the source; its tables were made by running it. Of the port, the format, the commits and their recovery are written (`pkg/iceberg`), and nothing in the server uses them yet.

Scope: one server, data on the local disk, no cluster. The REST catalog has its own spec, `iceberg_rest.md`. Later or never: S3, Glue, the cold tier, `iceberg.layout=colocated`, edge sync.

## 1. What it does

Each measurement gets an Iceberg table. Its data files are Arc's own Parquet files at the place where they are; nothing is copied or rewritten. Only metadata is written. Other engines read the table; Arc does not.

A pass compares two lists, by path and size: the files that a query of Arc would read now, and the files in the table's current snapshot. (A file that was replaced by hand with one of the same size is not noticed, as in Go.) What differs goes into one new snapshot. A pass that fails is repeated and finds the same difference, so no change can get lost, whoever made it.

## 2. Config

| Key (`iceberg.`) | Default | In the first slices |
|---|---|---|
| `enabled` | false | **Not yet for users**: the server refuses it, see section 10. In the server for tests: only with `storage.backend` `local` and without cold storage; otherwise no start |
| `warehouse` | `""` = the storage root | yes. Must be in the storage root, else no start; a relative path counts from the working directory. No start either when a name in it begins with `_` or `.`, or when it is a `file://` URI with a `%` |
| `namespace_prefix` | `arc` | yes. No dot, no `/`; empty means `arc` |
| `reconcile_interval` | 300 s | yes, at least 1 |
| `ingest_export_interval` | 60 s | yes. 0 = only the timed pass |
| `retain_snapshots` | 10 | yes, at least 1 |
| `min_version_age` | 300 s | yes, at least 120 |
| `orphan_sweep_enabled` | true | yes |
| `catalog_db_path` | the file of `auth.db_path` | only that file, else no start **[diff]**. The default, `./data/arc.db`, counts as not set when there is no such file |
| `ingest_append_enabled`, `ingest_export_concurrency`, `reconcile_concurrency` | true, 8, 0 | the first has no effect, because each pass compares. Workers: `reconcile_concurrency`, or with 0 the smaller of `ingest_export_concurrency` and 4; and one more for tables that somebody waits for |
| `layout` | `warehouse` | another value stops the start |
| `rest_catalog_enabled` | false | as `enabled`: only the server for tests lets it through ([iceberg_rest.md](iceberg_rest.md)) |
| `glue.enabled` | false | true stops the start, so nobody believes that it works |
| `compaction.refuse_misfiled_inputs` (not an Iceberg key) | true | any value: an output of several days has a place in the table, see "Files without a single day" |
| `namespace_migration_dry_run`, `cold_rescan_interval`, `load_export_min_interval`, `export_lag_table_series` | | read, no effect |

**A real database in the way.** The directories of the export are hidden from everything else in the server. When the export is turned on and such a directory holds data that is not of the export, the server does not start and names the directory **[diff]**: Go hides it with a warning, and its rows are gone from every query. Another warehouse or prefix helps, or moving the data. Metadata of a former prefix or warehouse is no reason to refuse. With the export off nothing is hidden, as in Go.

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
- The totals in a snapshot's summary are counted from its files, not carried on. Files that a snapshot removes stay in it as deleted entries, and go when their manifest is written again. When a snapshot is forgotten, its statistics go too.
- Catalog: the SQLite tables of iceberg-go, `iceberg_tables` and `iceberg_namespace_properties`, catalog name `arc`. So PyIceberg's SQL catalog can open them too, and Go Arc can take over the directory, and the port Go's.
- Locations are absolute, `file:///…`, percent-encoded as Go does. DuckDB 1.5.6 and PyIceberg 0.12 do not decode them, so neither can read a table whose path has a space, `%` or a letter outside ASCII. Names of new databases and measurements have none of these; the storage root can. A directory that was moved needs new tables; the port says so and does not guess.

### The table
- Format version 2. Fields 1 to N in the order of the first schema, all optional. New columns are added at the end with the next id, never renamed or removed.
- Partition: `day(time)`, name `time_day`, field id 1000. A measurement without a `time` column has none: that is decided once, when the table is made, by the first files that can be read (256 at most).
- `schema.name-mapping.default`, because Arc's Parquet files have no field ids. It is written again whenever a column is added.
- The type of a column comes from the footer of each file, never from `_schema/`: Go Arc writes BOOLEAN there for a column whose files disagree, and can name DECIMAL although one file has DOUBLE.
- Types: Int64 `long`, Int32 `int`, Float64 `double`, Float32 `float`, String `string`, Binary `binary`, Boolean `boolean`, Timestamp with a zone `timestamptz`, without `timestamp`, Date32 `date`, Decimal128 `decimal(p,s)`. Any other type, or two files with different types for a column, fails the measurement: an error in the log, and the table stays at its last snapshot. `int` to `long` and `float` to `double` are not promoted, as in Go. Timestamps in milliseconds are taken, with bounds in microseconds; nanoseconds, times of day, unsigned and shorter whole numbers, and columns with parts of their own are "any other type". So are JSON, BSON and ENUM as Parquet has them, decimals in byte arrays of any length, and INT96, which Go takes: Arc writes none of them, and a file put there by hand gets an error with the name of the column.

### Files without a single day
Arc files the rows of ingest by hour, so normally each file has one day. Others come from versions of Go Arc before 26.06.2 (times before 1970) and 26.02.1 (directories by arrival time), from a restore or a sync of such files, from hand, and from compaction with `refuse_misfiled_inputs = false`. Go leaves out files of several days and files without any time, with an error in the log, and when one replaces others, their rows are missing too. It reads the day from the rows when only the statistics are missing, and enters a file in which some rows have no time under the day of the others. **[diff]** The port enters them all:

- The table gets a second partition, without fields and with the id 1, when the first such file comes. The one by day stays the default.
- These files have manifests of their own, which say nothing about days. So no reader skips them because of a day, and each still goes by the bounds of `time` in the file's entry. Both kinds are never merged into one manifest.
- It is for files with rows of several days, files in which some or all rows have no time, files without the column `time` in a table that has days, and files whose footer does not say of which day the rows are (`ingest.write_statistics = false` in an older Go Arc). Only a file without rows stays out, and one whose `time` is no time, unless the table already has `time` with such a type. `arc_iceberg_files_left_out` counts these two; its help text is Go's and still names the other reasons. They decide nothing about a new table either: it has days when one of its first files has rows and a `time` of a fitting type, whichever file comes first.
- A file without statistics has no bounds for `time`, so outside readers open it in every query, also with a filter on `time`. The port writes statistics always. So a compaction turns such files into one under its day, and the next pass enters that. With `compaction.enabled` this happens by itself: old days are taken also when they have few files (`docs/spec/compaction.md`, settled days). `POST /api/v1/compaction/trigger` starts it at once.
- The columns of such a file count as those of any other. So one that has a column with another type stops the whole table, which an old file that was left out did not.
- An entry of Go with a day whose file has rows without a time is made again in the second partition, because a reader that looks for rows without a time would skip it.
- Go Arc reads and continues such a table. Its next passes take out those of several days and those without any time, with the usual error in the log, and enter the others again under a day. The data files stay.

### Reading what is there
- Fields of a manifest are found by their ids, because Go and Java write them in different orders. A manifest has to have the length and the numbers of files and rows that its list names, and its days must lie within the list's; otherwise it is refused, because a damaged file would lose rows without an error.
- Members of the metadata that the port does not know are written again as they were: statistics, a column's comment, what `main` says about keeping snapshots. Not kept: anything beyond the two members of an entry in the snapshot log and the metadata log, and `distinct_counts` of a data file, which the format has given up.
- An older Go Arc entered files without statistics under no day at all. They are read, and kept or removed as they are; the pass enters them again with their day, as Go does, or in the second partition, and so it does with a file that is in the table twice. At most 256 of these and of other new files go into one commit. An entry whose file cannot be entered again stays as it is, and is shown as waiting; Go drops one whose rows are of several days.
- An old file whose own sequence number of the file is missing keeps it missing.
- Refused, with the reason, and never changed: a format version other than 2, another partition than ours (the one by day, and beside it one without fields with the id 1), a branch or tag besides `main`, a current schema with a type that Arc does not write, manifests with deleted rows, files that are not Parquet or are encrypted, metadata that contradicts itself.
- Limits, because a small file can hold millions of equal rows: 64 MiB and a million values for the metadata, 512 MiB in memory for one manifest or one list.

### A data file's entry
Path, size, number of rows, day, and for each column the number of values and nulls and the bounds, from the footer. A string bound is cut to 16 characters, an upper one is raised after the cut, and left out where that is impossible. A wrong bound makes a reader skip rows, so a missing one is always the better choice. A footer does not say whether a column has NaN, so `float` and `double` have no bounds unless our own writer guarantees it; a bound of zero is -0.0 below and +0.0 above. The old `min` and `max` of the footer count only for what is stored as a whole number or a boolean. A bound is left out as soon as one row group with values does not say it. A footer that contradicts itself, or has more than 16 MiB, makes the file one that cannot be read.

A file is left out, counted and named in the log, only when it has no rows, or when its `time` is no time. Go leaves out every file without a single day, and reads the day from the rows when only the statistics are missing **[diff]**; the port enters both, see "Files without a single day".

A file that cannot be read now, or whose size is not the listed one, is left out of this pass. If files of the same UTC day would be **removed** in it, the whole day waits instead, also for a file that is left out and has rows: the file can be the output of a compaction, and its inputs must not leave the table without it. This is also so when the file was there before and has nothing to do with those that go, for example when retention removes the files beside it: nobody can tell. A day that waits keeps its old entries, so a reader gets an error at worst and never misses rows silently. Such days are in a metric and in the log, because a file that stays broken holds up its day until somebody removes it.

Entries that a commit takes over from an older manifest, and those it marks as deleted, carry their sequence numbers explicitly; only new ones inherit. The time of a snapshot is never before that of the last one, also when the clock went back.

## 4. Which files count

The list has to be the one of Arc's queries. The loop that makes it is private in `pkg/query` today, and row delete and backup have copies that differ. So before slice 4 there is one public call in `pkg/compaction`, `current_files(prefix)`, first for the export; queries, row delete and backup move to it later, one at a time: the listing, without what `OpenJobs.view` excludes (inputs of a compaction whose output is in place, files that a row delete has replaced, hidden files, outputs that are not valid yet), and with the same view before and after the listing.

It fails, and the pass ends without a commit, when the view refuses and when storage lists nothing although there are files, for example behind a link. A name that cannot be a data file is reported beside the list, and for its day section 3 applies. None of these is ever read as "the files are gone".

The view is asked once more right before a commit, and compared as a whole: hiding a file does not raise its counter. When it changed, the pass begins again. The third time it makes a second list, a file that is gone in it is not entered, and the days that lost one since the first list remove nothing; so a busy table is not held up for ever, and it is shown as waiting, with these days.

Files are compared by location and size. Which files belong together is decided by the day of their **paths**, for those on the disk and those in the table alike: what takes the place of a file is below the same day. The day of the rows is only what the table says about a file. A path without a day can belong to any. So when a file without one comes or goes in a pass that removes files, all removals and what can take their place go into one commit, or none of it when a day that loses files has to wait. A file without a day that cannot be entered is only named, and holds up nothing unless another file without a day goes: a job of Arc writes one only in place of such a file. What can come with any commit does not wait for them.

Only files that go into the commit count for its limit, so those that wait or are left out never keep out others. "There is more" is only said after a commit.

Names that are not data (`storage.OwnDirs`, one rule for every unit):
- A name with a dot: the namespace of database `a.b` is `__iceberg_namespace_v1__:["arc_a.b"]`, as iceberg-go writes it, in the catalog and as the directory.
  - Through a catalog neither reader can read such a table, with Go Arc's catalog as little as with the port's **[run]**. Its locations are percent-encoded, as Go's are: PyIceberg 0.12 finds the table and looks for its files under the encoded name. DuckDB 1.5.6 takes the dot for the border between two levels and does not find the namespace. Ingest refuses a name with a dot, so this is only for databases that are there already.
  - A name that also has `&`, `<`, `>`, `"` or a control character would need a backslash in the directory, which no key may have: the table fails with that error.
  - An older Go Arc wrote `arc_a.b`. A table whose entry in the catalog has that name fails, with both names, because a second one would be made beside it. Go refuses it too until `namespace_migration_dry_run` is false, and then renames the entry, with the files still in `arc_a.b.db`. The port does not rename it, and a table that Go has renamed fails as well, because its files are in another directory **[diff]**. Nothing of either is lost or changed.
  - When the catalog cannot be read, the table fails; Go goes on **[diff]**. Without files of the measurement the old entry is left alone: it can also belong to an edge.
- The REST catalog and the export's own comparison use the same rule.
- `<prefix>_*.db` at the top of the store, also in iceberg-go's encoded form for a name with a dot; and a warehouse `wh` below the root, as `wh`.
  - `GET /api/v1/databases`, SHOW DATABASES and SHOW TABLES do not list them. A database route with such a name: 404, create 400 `Database name 'wh' is reserved`, delete 403, as in Go.
  - Writes are refused with 400 `database name "wh" is reserved for the Iceberg warehouse`: line protocol, MessagePack, TLE, imports, continuous queries (when they are defined and when they run). The layer `storage.Storage.WithOwn` refuses the name where the write buffer asks for it. Go looks before it reads the body, so a bad body gets its own error here **[diff]**. An MQTT message is dropped and counted like one with a name that is not allowed; the subscription itself is not refused **[diff]**.
  - Rows in the write-ahead log for such a name, because the setting came after them, stay in a `.failed` file, with an error in the log. In a log of Go Arc with rows entry by entry, the entries behind it stay there too.
- A warehouse `a/b/wh`: `a` stays a database. Its measurement `b` is not listed, and deleting `a` is refused with 403, as in Go. Writes to `a`, `b` are refused with 400; Go takes the rows, and nobody ever sees them **[diff]**. So is a continuous query with that destination.
- The file of a continuous query's run that was noted, but not in place when the setting came, is still put there at the next start. It lies beside the older files of that name, which nobody sees either.
- `wh` never matches `wh-other`: comparisons are by whole names. On a volume that takes `WH` for `wh`, so does the rule, for ASCII letters, in the warehouse and the prefix **[diff]**. A volume that only takes other Unicode forms of a character for the same does not count.
- Compaction, tiering, retention, row delete and backup do not ask, as in Go. They look only at `*.parquet` files, and the export writes none. So the files of a database `wh` from before the setting stay in the backup.

## 5. When a pass runs, and what goes into its snapshot

| Change | Who tells | The next snapshot |
|---|---|---|
| Flush | the buffer, after the file is in place | adds the file; at most one each `ingest_export_interval` for a table |
| Compaction | the job, once queries read the output; also recovery, when it finishes or discards an output | adds the output and removes the inputs, together, or the other way round |
| Row delete | the job, once queries read the new file | adds the new file and removes the old one, together. |
| Retention | the run, once it has hidden the files | removes them. Those that it shows again, because it gave up, come back with the next pass |
| Database delete | the delete | the tables are dropped, see 7 |
| Import, files put there by hand | nobody | the timed pass finds them |

All additions and removals of one UTC day go into the same commit. The new files of a commit are spread over manifests of at most 64 MiB in memory, and a commit whose metadata could not be read again fails before anything is written. Days that only get files may be spread over several commits, at most 256 files in each.

### The queue

One queue has all tables. A worker takes one, makes one pass (one commit at most), cleans when it is time, and gives it back; there are never two passes of a table at once. A large table goes back to the queue after each commit, so others get their turn.

- **Order**: first tables that somebody waits for, then those that are due the longest. One worker takes only tables that somebody waits for, so large tables in the others cannot keep them waiting. While somebody waits for a table it is not cleaned, and a cleaning that runs ends after the file that it reads: an ordinary pass does it later.
- **When due**: at once for a job; for a flush not before `ingest_export_interval` after the last pass began; all tables each `reconcile_interval`, once after a start and once after a pause, whatever `ingest_export_interval` is. A database whose directory cannot be listed is named in the log, and the others go on, as in Go; until it can be listed, who wants to remove files of its tables is told that they are published. A request during a pass asks for another one, because the list of that pass can be older.
- **Who asks while no pass can begin** (a pause, a delete, after a failure) hears no at once, and the next pass is asked for, because the files will go.
- **A drop that did not end** is a failure of its tables with a text that says to repeat the delete. Passes of a database whose delete runs only wait for its end.
- **A table without files and without an entry in the catalog** is forgotten after its next pass.
- **A failure** waits `ingest_export_interval`, then twice as long each time, at most `reconcile_interval` and at least a second **[diff]**; Go tries again at each tick. New files do not make it sooner, and whoever wants to remove files is told at once. The status keeps the text, and since when.
- **A day that waits** is no failure. The rest of the table is published as ever, and only the tries that nobody asked for get rare in the same way.
- **A quiet table** costs one list of its files and a look at the catalog's row and the hint. When the list (names, sizes, times) and the version are those of a pass that had nothing to do, and the published copy is as long as the version itself, no manifest and no footer is read. This is kept in memory only, so after a start each table is read once. Damage to a manifest of a quiet table, or to a copy that keeps its length, is therefore found by the next pass with a change, or after a start.
- **A pause** (restore) and a **block** of one database (delete) tell running passes to end and wait for them with a limit. When the time is over, a pause is off again; a block stays, because the delete goes on. A pause also holds the task that ends drops. A pass looks for this before each file that it reads and before its commit, not while it opens the table or writes. Each pause has its own end: when one restore needs a restart, another that ends does not lift its pause, as in Go.
- **Another prefix**: after a change from `arc_x` to `arc` the table `arc_x_db.a` looks like that of a database `x_db`. When that database has no such files and the table names only files from elsewhere, the pass fails with a text that asks for the former prefix, and the table stays. Other tables with the former prefix stay as they are, and nobody keeps them up to date. As in Go.

### Files that a snapshot names must not vanish

Go deletes first and exports afterwards. Between the two, an external query of the current snapshot fails because a file is missing. The port turns that around **[diff]**: whoever removes files calls `Export.settle(measurement, limit)` when Arc's own queries no longer see them, and removes them afterwards. The call means only "run a pass of this measurement now and wait for it". It takes no list of paths: what counts is what the view says, so files that are shown again come back by themselves.

- **The export must never keep Arc from freeing space or from obeying a delete.** The wait has a limit, after which the files are removed all the same and a line in the log names the table. The next pass repairs it. The call returns at once when the export is off, when the table is not exported, when its last pass failed (a type conflict, a full disk), when the disk gate is closed, and after a stop signal. So a retention run that a stop overtakes can leave a version that names missing files for as long as the server is down. **Missing**: a last export at the stop, which would repair that; Go has one. A table that used up the time is asked again in the next run, within the budget of that run.
- A delete that a person ordered (rows, a database, retention by hand) never fails because of the export.
- `arc_iceberg_removed_unpublished_total` counts the files that went without a published version **[diff]**, beside the line in the log.
- **Such a table is written down** in a table of our own, `arc_iceberg_missing`: its name in Arc and since when. That happens before the files go, so it is known after a crash too. The caller has files locked, so it waits for at most a second, for all its tables together, and after one wait in vain nobody waits for the next minute. When it cannot be written, the log says so, and the files go all the same.
- The note goes when a pass that began after the last such removal has published a version without these files, or finds that there is nothing to change. A pass that fails leaves it. The drop of the table removes it. After a restart it is there until the first pass of the table, which also settles one that is wrong, such as after a restore that was taken back. When a restore puts an older SQLite file in place, the newer notes are lost with the other one: then only "since when" is missing until that pass.
- **What it waits for**: a pass whose view was taken after the call; one that runs already does not count. The answer says whether the current snapshot is without the hidden files. A day that waits (section 3) is a no when it has such files in the table, and a yes when only new ones are missing.
- **Limits**: retention asks once for each lot of 1000 files or more, and waits in vain for at most 30 seconds in a run (`docs/spec/lifecycle.md`). Compaction's background task, which finishes the jobs of all tables, has 10 seconds for a round: a table that did not make it is tried in the next round, and 30 seconds after its first try its files go.
- **Row delete**: files in which every row matches are hidden, then there is one call for the measurement, at most 5 seconds, then they go. A file that was replaced is left to the background task while the export is on, so a delete of thousands of files does not wait for each. Its limit is 10 seconds and not 30, counted from the first time that the export was asked. A second DELETE that needs such a file asks itself, for at most 10 of the 30 seconds that it waits, and then deletes it. With the 5 seconds between two looks of the task it should be gone after about 15, when no other table is slow; more than 20, once measured, is a reason to look at it again.
- **Compaction**: a job runs in a child process that cannot ask. With the export on it leaves its old files, and the server deletes them after the wait, on the path that exists for files that the write-ahead log still needs. The export is told as soon as queries read the new file, so it has normally published before the background task looks again, which it does every 5 seconds. Until an old file is gone its job is open, and another DELETE on that file can be refused.
- **Locks**: the caller may hold its files (`FileLocks`). A pass never takes such a hold, and it never asks ingest for anything, so nobody waits in a circle. A database delete does not wait here at all, because ingest is sealed during it.
- A reader that has already planned its query with the older snapshot can still fail. Only keeping the files would help, and Arc does not keep deleted data.

**History.** A pass that removes files also ends the history: only the new snapshot stays. Older ones would name files that are gone, or bring back deleted rows. Passes that only add files keep the last `retain_snapshots`. So time travel reaches back to the last removal at most. As in Go.

**Small manifests.** Every commit adds a manifest, and a reader opens each. Four or more manifests of about the same size and of the same partition, the new one included, become one; sizes are four times apart, and count what the live files take in memory, up to 4 MiB. A manifest with more removed files than live ones is written again without them, whatever its size. The files keep their snapshot and sequence numbers, and new files have a manifest of their own, so a reader of appends sees each file once. **[diff]** Go merges what is below 64 KiB on the disk, and on a pass everything from 12 manifests on. The schema is in each manifest, so with about 700 columns nothing is below 64 KiB; and to write all again costs more with every file in the table. Large manifests are at most one for each 1 to 4 MiB, so 512 to 2,048 for the largest table that Arc writes, plus about three for each of the five sizes and two partitions.

**Old versions.** Of the copies `v<N>` the newest `retain_snapshots` + 1 stay, that of the row, and each one until the next copy is `min_version_age` old. Copies are counted, not numbers: commits that failed have numbers too, and no reader saw them. Of the files `NNNNN-<uuid>.metadata.json` stay that of the row, the one it had before, and those that the `metadata-log` of the current version names; another one goes when the next one that stays is `min_version_age` old, or after the time for leftovers when its number is above the row's. **[diff]** Go, through iceberg-go, removes those that leave the log, and never one that was in no log, such as those of failed commits. The hint is never removed. `retain_snapshots` = 0 keeps every version, as in Go.

A reader without the catalog reads the hint, then that version. What it can count on is `min_version_age` after the next version, not more: the manifests of an old version are old too. One case has less: when a damaged copy lies between two versions, its time counts, and the older one can go as soon as the table is repaired. As in Go.

**Leftovers.** Manifests and lists that no metadata file in the directory names are removed after max(1 h, 2 × `reconcile_interval`), when `orphan_sweep_enabled` is on. All metadata files are read for that. When one of them, or a list, is missing or cannot be read, nothing is swept and the log names it. After the reading, the catalog's row and the hint must be as before. Without a row, a hint and a `v<N>`, the metadata of a first commit that never ended goes after the same time. Data files are never removed here, nor anything in a subdirectory.

- Only a table that is published at the row's version is cleaned, by one pass at a time, and not during a restore: files from a backup have old times and can arrive before those that name them.
- A pass says when something that stayed can go, or when to try again after a failure. Until then, and while the row is the same, there is nothing to do, so a quiet table costs nothing.
- A table that gets commits is swept once in the time for leftovers, not at each pass, because all of its metadata is read. With `retain_snapshots` = 0 that is every version there ever was.
- A name in the metadata directory that is not UTF-8 stops the cleaning of that table, because it cannot be listed for certain; the log says so. A leftover with a time ahead of the clock stays until then.
- A version that cannot be read blocks the sweep until enough commits have come after it. A `*.metadata.json` without a usable number is never removed, and one that cannot be read blocks it until someone removes it; the log names it at each pass.
- Slice 4 sets the two properties of the table about the log (`write.metadata.delete-after-commit.enabled`, `write.metadata.previous-versions-max`) to what is done here, and keeps at least `retain_snapshots` + 1 versions in the log.

## 6. A commit, and a crash in it

1. Write the manifests, the manifest list and `NNNNN-<uuid>.metadata.json`; sync the files and the directory.
2. Move the catalog's row from the old location to the new one, on the condition that it still has the old one.
3. Write `v<N>.metadata.json`, then the hint.

| The process ends | Afterwards |
|---|---|
| before 2 | the table is at its old version; the new files are swept later |
| between 2 and 3 | the catalog is ahead of the hint. The next pass publishes `v<N>` and the hint, also when it has nothing to commit |
| after 3 | done |

**The catalog and the warehouse disagree** when one of them is restored from a backup:

"Whole" is a version that can be read with its list and all its manifests. A file that is missing or damaged makes it not whole; a file that the disk does not give is an error, see the last lines. A file that is whole and not for Arc is neither: another compression, another format version, files with deleted rows, a branch, or above a limit. The table then stays as it is, with an error, because an older version would hide a committed one. What is no metadata at all (`{}`) is damage. "Published" is `v<N>` when the hint names it and it is whole. A hint without its file means that nothing is published.

The two lines about errors, at the end, are looked at first. Of the others the first that fits counts, from the top.

| Catalog's row | Published in the warehouse | What happens |
|---|---|---|
| behind, whole or not | newer, same `table-uuid` | the row moves to the published version. When there is a row, this is the newest whole `v<N>` with the `table-uuid` of the row, or when its file cannot be read of the version it had before, then of the `v<N>` with its number, then of the hinted one, also when the hint names an older one: a process that ended before the hint, and then a restored catalog. As in Go |
| its version is whole | older with the same `table-uuid`, or nothing | the row's version is published |
| its version is whole | the same number with other content, or another `table-uuid` with the same or a higher number | the published version wins, as in Go; the log names both. With a lower number the row wins, also as in Go |
| its file is missing, or it is not whole | the published version; a version that the row had before and that is newer; without them the newest whole `v<N>`; without that the newest whole `NNNNN-<uuid>` | the row moves there, and it is published |
| the same | no whole version at all | an error in the log at each pass, never a new table over the old one |
| no row | a published version, or without one the newest whole `v<N>` | the row is made from it |
| no row | no `v<N>`, only `NNNNN-<uuid>` files | leftovers of a first commit that never ended: a new table, and the sweep removes them |
| no row | no metadata file, at most a hint or manifests | a new table |
| no row | `v<N>` files, all of them read and none whole | a new table with a number above all of them. The log names the old files. They stay until as many commits have come as for any old version |
| any | a read fails for another reason than a missing file | an error; nothing is touched, and no other version is taken instead |
| any | the row, or the version that would be chosen, has a table, list, manifest or metadata location outside this table's directory | an error; nothing is touched. Data files are never in it. A copied directory would otherwise change the original |

- The number of the next version is above that of the row, the hint, and every file in the directory. When a repair leaves a `v<N>` above the chosen version, that one is written again above it: Go Arc would otherwise take the old one back.
- A version that the row is moved to is on the disk, synced with its directory, before the row moves.
- Limits: a file of 256 MiB, 2 GiB in memory for all files of a table, 100 versions tried beyond those that the row and the hint name, and version numbers below 10^12; files with higher ones are not looked at. Above the limits the table stays as it is, with an error. A commit that adds files fails at three quarters of the 2 GiB, or at seven eighths when it also removes some, so that no commit makes a table that cannot be read; to remove is always possible.
- A damaged byte can also make a file look like one that is not for Arc, or that belongs elsewhere. Then the table stops too, although an older version is whole: the safe side.
- Before the hint the row is read again: when another process moved it on, the hint is left to that one. Only one process may write to a table all the same; with two, the hint can be behind until the next pass.
- The first catalogs of iceberg-go have no column `iceberg_type`; new rows go in without it.
- When the change of the row fails, it is rolled back and the row read again. The files of that commit are left to the sweep, because the change can still turn out to have happened.

The backup of the port leaves the warehouse out today. It has to copy the metadata, after the catalog, or a restored server has rows without files. A restore of the catalog pauses the export until the restart that it needs anyway.

## 7. Deleting a database

1. **Look**, before ingest is sealed: which tables there are, and the `table-uuid` of each. Only reads.
2. **Begin**, before any data is deleted. One transaction writes down the drop in a table of our own, `arc_iceberg_drops`, with a new id and the `table-uuid`s, and deletes the tables' rows, if they are still what the look saw; otherwise it looks again. The commit is synced. Then the hints are removed. Readers now find no table, and not one with missing files.
3. The data is deleted.
4. **End**, when the passes of the database have ended: the rest of the metadata is removed, and then the record.

- **No file goes before the record is on the disk.** SQLite does not sync each commit here, so a power loss can take the last ones back. A row that is back without its files would be an error at each pass, for ever. So this commit runs with `synchronous = FULL` and `fullfsync = 1`, and the setting is checked inside of the transaction, because all writers share the connection. A checkpoint would do too, but one that waits for readers of the catalog, while ingest is sealed. The end syncs the record again before it removes anything: it can come from a process that was killed in the middle.
- **When the catalog cannot be written**, which a full disk can cause, no metadata is touched and the delete of the database goes on all the same. The caller lets no pass of the database run and begins again, at the latest once the data is gone. Only the process knows of such a drop: a restart before the second try loses it, and the tables then name files that are gone (see the end of this section).
- **One table that cannot be read stops nothing.** Without a `table-uuid` from the row's version or the hinted one, those of all published versions count, and the format of the rest does not matter. When there is none at all, or the disk did not give all of them to read, the record says so, and the log names the table.
- **While the record is there, no table of the database can be made or repaired.** The transaction that changes a row looks for it, and so do a pass at its start and publishing, which takes its hint back when a drop began meanwhile. A pass that is past these looks can still write other files, which is why the end waits for it. The server cancels a running pass and waits for at most 2 seconds, because ingest is sealed at that moment; the end can come later.
- **The end** takes everything that is in the directories of the tables in the record, because no other pass can be there, and nothing of any other table. A commit that a drop has overtaken, so that its row was not moved, takes its own files back. It is complete when no hint and no `v<N>` is left and the directories are synced; a manifest that cannot be removed is named in the log and holds nothing up. When it is not complete, the record stays, and the end is repeated before the next pass. An end with the id of an earlier drop does nothing. A delete that is repeated keeps what is written down, and gets a new id.
- **After a restart** others can have been at work: a restored catalog holds an old record, and Go Arc does not know the record at all. So a table that has a row now stays as it is. In the other directories only metadata with a `table-uuid` of the record goes, or all of it when the record says that not all were known. A directory that the record does not know stays as it is. What belongs to another table, or is damaged beside versions that were known, stays, with a line in the log, and then the manifests do too, for the sweep. The hint stays only with a version that stays. A published version that the disk refuses to give is tried again, and stays after the last try. The start of the server does not wait for this, only the passes of the database do.
- Only a directory with exactly the name counts. On a file system that ignores case, another spelling is another database. Directories with a name that the storage layer hides, such as `x.part`, are not looked at: no table that ingest makes has one.
- All steps also run for a database without data (404), and while the export is off (see below), so that no old table waits for a new database of that name. A database without tables gets a record too: its first pass can be running.
- **Only tables of this export go.** Anybody can register a table in the same catalog under a namespace of Arc's, or write into its directory. A table goes when its row, if it has one, names the place where the export puts it, and when one of these is true: it has a hint, it has a `v<N>`, or the metadata that the row names has both properties that an export sets (`write.metadata.delete-after-commit.enabled` and `…previous-versions-max`). Each Arc writes hint and copy with every version, and the properties are for a table whose first version could not be published, as on a full disk. Any other table stays, with its row and its files. The log names it, and when it has a row, the answer of the delete says so. What cannot be read proves nothing, so such a table stays too, until the delete is repeated. The namespace's properties stay with a row that stays.
  - Not told apart: a table without a row here, of a program that also writes `v<N>` or a hint into this directory. It goes.
  - Not recognised as ours, and named: a table of Go Arc with `retain_snapshots = 0` whose first version was never published, and all tables after `storage.local_path` was changed.
- The record has the directory, so a drop ends in the right place when `iceberg.warehouse` was changed before the restart. A second delete of the same database first tries once to end the one in the old place; what is left there stays, and the log names the place. The record has the root of the store too. When the store is another one at the next start and has no such directory, five tries find nothing; then the drop ends, and the log names the old place. When it has one, as after the data was moved, only metadata with a `table-uuid` from the record goes.

In `pkg/iceberg_export` the service `Drops` does this for the routes, in the three calls of `lifecycle.ExportedTables`:
- `look` blocks the passes of the database at once, and waits at most 2 seconds for one that runs. Whether it ended or not, the delete goes on. Then it reads the tables: a listing and up to two metadata files for each, more when they are damaged. Ingest still takes rows.
- `dropping` begins another try to write the drop down for half a second. One try can take longer: it waits as long as SQLite does for the lock (5 seconds here), and deletes one hint for each table. After the warehouse was moved it first tries to end the drop in the old place. When all that fails, or a hint cannot be removed, the answer of the delete says that the tables are still there, without a path; the log has the reason.
- `dropped` starts the rest. One task, `run_drops`, begins what could not be begun, waits for the last pass, and ends the drop. It tries again after 0.5 seconds, then after twice that each time, at most a minute. While a pass still runs it looks twice a second. Only then may passes of the database run again, and its measurements are compared at once.
- Only the namespace that the port writes is dropped. What an older Go Arc left for a name with a dot, an entry `arc_a.b` or its directory, stays, as with Go: it can also belong to an edge.
- At the start of the server, before any pass, `take_up` blocks the databases of the drops in the record. What cannot be read there stays after the fifth end that came as far as the files.

**While the export is off** **[diff]**: Go drops no tables then, and they name files that are gone. Here the delete drops them all the same, when an earlier server, Go Arc too, has exported tables.
- The start looks into `arc.db`. Without a table in the catalog and without a drop that has not ended, nothing of this runs, and no table is created in `arc.db`. A table that another process exports later is seen at the next start, and so is one in a restored `arc.db`, which replaces the old one only then.
- Passes, the status route, reserved names and waiting for a published version stay off. The task for the drops runs, and a restore pauses it. There is no pass to wait for.
- `iceberg.warehouse` and `iceberg.namespace_prefix` say where the tables are, so leave them as they were. Settings that the export would refuse do not stop the start. When the server cannot tell where the tables are (`storage.backend` is not `local`, the warehouse is not inside of the store, `layout` is `colocated`), they stay, and so does the record of a drop that has not ended: a warning at the start, and at each delete the answer has `iceberg_cleanup` and the log names the tables. Once the setting is right, the next start ends the open drop, and a repeated delete drops the tables, also when the database has no data any more (404).
- A catalog in another file (`iceberg.catalog_db_path`) is read once at the start and never written, also when `arc.db` has tables of its own. Its tables stay and are named in the same way. When it cannot be read, or is locked for more than 2 seconds, each delete says that there can be tables.
- With another warehouse that is valid, the tables count as somebody else's: they stay, and the log names them. With another prefix they belong to another namespace, and nothing is said.
- The warehouse counts as a database while the export is off, as in Go. Who deletes that one deletes the metadata of all tables, and their rows stay.

If data is left, because the delete stopped half-way, Arc still shows the database, and the next pass makes a new table from what is there. A database that is created again gets a new `table-uuid`, in a directory without old versions.

Go deletes the data first **[diff]**, because without a record a pass could make the table again in between. The markers and records that Go keeps for several nodes on one bucket are not ported.

Not solved, and the same in Go: a catalog restored from before a drop, without a record, names tables whose files are gone. While there is no such database, no pass looks at them. When it is made again, each pass of such a table ends with an error (section 6), until the database is deleted once more.

## 8. What we write ourselves

Blood's packages have Parquet, Arrow, deflate, JSON and SQLite, and nothing for Avro or Iceberg.

| Part | Size | Risk |
|---|---|---|
| Avro object container files: writer and reader, codecs `null` and `deflate`, records, unions with null, maps, arrays, `fixed`, the logical types that manifests use | medium | a wrong field id is accepted by one reader and refused by another |
| Table metadata as JSON, read and written, unknown keys kept | small | |
| Manifests and manifest lists, version 2, with inherited sequence numbers | medium | the inheritance rules |
| Bounds as Iceberg's bytes | small | wrong bounds lose rows without an error |
| Commit, catalog rows, publishing | medium | the order in section 6 |
| The comparison and the scheduler | medium | sections 4 and 5: rows missing without an error when a removal is taken over without its addition |

The reader of Avro follows the schema in the file and not our own, because Go's manifests have fields in another order. Input is data from a disk: a damaged length must fail and not end the server.

## 9. Interface

One pass is `iceberg_export.run_pass(target, options, idle, stop, repaired)`: at most one commit, and only one pass of a table at a time. It says what waits and why, what is left out, and whether there is more to add. It takes no paths of the machine, only keys in the store of the hot files.

```
service Export {
    fn added(database, measurement, path)         // after a flush; never waits
    fn changed(database, measurement)             // look again soon; never waits
    fn publishes(database, measurement) -> bool   // whether a snapshot can name its files; true from before the first pass takes its view
    fn settle(database, measurement, limit_ns) -> bool  // a pass now, see 5
    fn look(database) -> Tables fails { Error }   // step 1 of section 7
    fn begin_drop(Tables) -> Dropped              // step 2; never fails
    fn end_drop(Dropped)                          // step 4
    fn pause()                                    // until the restart, after a restore of the catalog
}
```

Which names are reserved is a plain function of the settings. With the export off none are, as in Go: a database with the name of the warehouse is there again, and the directories `arc_<database>.db` are listed. The metrics are Go's `arc_iceberg_…`, see below.

### The status **[diff]**

`GET /api/v1/iceberg/status`, which Go does not have, and only while the export is on. It needs a token that may read, and shows only the tables that this token may read; `status` and `count` are about these too. `complete` and `paused` are about the whole export. It reads nothing from the disk.

```json
{"status":"waiting","complete":true,"paused":false,"tables":[{"database":"db","measurement":"cpu","iceberg_namespace":"arc_db","state":"waiting","since":"2027-01-01T06:00:00Z",
 "exported":true,"names_replaced_files":false,"files_left_out":0,"failures":0,"days_waiting":1,"waiting":[{"day":"2026-12-31"}]}],"count":1,"time":"2027-01-01T06:10:00Z"}
```

- `state` of a table: `ok`; `behind`, while it has more new files than one commit takes and the next commits follow; `waiting`, when some days are as before and everything else is published (`waiting` names up to 100 of them, and up to 1,000 in the whole answer, `day` null for files that are on no single day; `days_waiting` counts all); `failing`, when the last pass failed; `dropping`, while its database is deleted, which can go on after the answer to the delete; `pending`, when no pass has looked at it since the start or since a restore. `since` is for `behind`, `waiting` and `failing`. New files that no pass has seen yet do not show here.
- `missing_files_since` is there while the published version names files that are gone: queries of other engines can fail until the next version. It survives a restart. `names_replaced_files` says that the version still has rows which Arc's queries do not have any more.
- `status` is the worst of all: `failing`, also with `missing_files_since`; `paused` during a restore; `waiting`; `behind`; `starting`, until all tables are known and each had a pass; `ok`. While the directory of any database cannot be listed after a start, `complete` stays false for everybody, and the log names that database.
- `exported` says whether there is a table, null when that is not known.
- Administrators also get `warehouse` and the texts of the errors, which have paths of the disk in them.
- 503 when the rights of the token cannot be read.

### The metrics

Names, help texts and bounds are Go's. With the export off all of them are 0.

| Metric | What counts |
|---|---|
| `export_lag_seconds` | For each file of ingest, the time from its name, which is when it was written, until the version with it is published. A file whose commit could not be published counts when a later one is; 10,000 of these are kept for a table, and a restore or the delete of the database forgets them. When a pass fails after it has made an older version readable, the files of that one count with the next version, so their time is too long; when it fails right after its own commit, its new files count nowhere |
| `export_backlog_files_total` | Files of ingest that were written before the process began, when they are committed. They are not in the histogram |
| `export_pending_seconds` | How long the oldest file that a flush reported has waited. A pass covers what was reported before it began, and only when it leaves nothing behind; so the value goes on growing while a day waits, a pass fails, or more files are there than one commit takes. 0 with `ingest_export_interval = 0`, because then no flush reports |
| `vanished_passes_total` | Passes after which days wait because files went while they looked three times. The next try comes after `ingest_export_interval`, and then later each time **[diff]**; the help text is Go's and says "within seconds" |
| `files_left_out` | Files that no table gets, as of the last pass of each table |

Files of compaction, and files that a row delete wrote again, count in none of these, as in Go. So rows that were merged before their first export count nowhere. `ingest_appends_total`, `ingest_append_files_total` and `ingest_append_fallbacks_total` stay 0 **[diff]**: each pass compares the whole table, and none only adds. The series for single tables (`export_lag_table_series`, 0 by default) do not exist yet. `load_fresh_total` belongs to the catalog.

`pkg/iceberg` needs `compaction`, `storage` and SQLite. `ingest`, `compaction` and `lifecycle` must not need it in turn: they get a small service of their own (`wal.Flusher` is the model), and `app/` connects them.

## 10. Slices

1. **Format.** Avro, metadata, manifests, bounds. Fixtures: tables that Go Arc wrote, read by the port; tables that the port wrote, read by DuckDB and PyIceberg. Nothing in the server. This one decides whether the plan holds, so it comes first.
2. **One table, with its whole life.** Create, add, remove, history, publishing, catalog rows, deleting old versions, sweeping and merging manifests, dropping, the table in section 6, and a crash at every step. Nothing in the server.
3. **`current_files`** in `pkg/compaction`, built by its owner after the compaction's own work.
4. **The export in the server.** Config, timed pass, reserved names, database delete, metrics, and the calls of the flush. From here on it can be used. Removals still have Go's gap, which is an error for the reader and never wrong rows. So `arc` does not offer it yet: `iceberg.enabled = true` stops the start with a text that says so. Tests build a second program, `arc.with_export.main`, which is the same server and takes that key. It is in no release and goes away with the switch.
5. **`settle`** in compaction, recovery, retention and row delete. The server switches the export on when both readers have read a table after ingest, compaction, retention and a row delete.
6. **Backup** of the metadata, and the pause after a restore. Until then the spec of the backup says that it is missing.

## 11. Tests

- The warehouse at the default, in a subdirectory `wh`, and in `a/b/wh`; beside it a database `wh-other`; prefixes `arc` and `arc2` with databases whose names begin alike; a storage root and a database directory that are links; a name with a space and one with `%`. From the first slice that has a warehouse.
- The same rows through Arc, DuckDB's `iceberg_scan` (by the directory and by the metadata file) and PyIceberg (by the SQL catalog), after each kind of change in section 5, also with a filter on time and on a string, because that is where wrong bounds show. Columns with NaN, -0.0, nulls only, and strings that are cut inside a character.
- An external reader that queries without a pause during flushes, compaction and retention: no wrong count, and no missing file when `settle` was in time.
- A retention that gives up and shows its files again; an output that recovery discards after a snapshot named it; an output that cannot be read, once and for good, with new flushes on the same day.
- Read errors while the catalog has no row: nothing in the warehouse changes. A copied warehouse: the original does not change.
- `scripts/export_kill.py`: kills and stops of the whole server during a row delete, retention, the delete of a database and writes, all at once. After each start PyIceberg and DuckDB have Arc's rows, and no drop and no note of missing files stays. Before the stop signal no reader meets a version that names a missing file.
- Kills during commits, and at each step of a database delete, which is then created again.
- Each line of the table in section 6; the clock going back by an hour.
- A type conflict: jobs do not wait for that table.
- A data directory that Go Arc wrote, with DATE, TIMESTAMP with and without a zone, and DECIMAL(20,4): each keeps its type. DECIMAL in one file with DOUBLE or BIGINT in the other is a conflict that names the column and both files.
- A thousand commits: the number of files in the metadata directory has a limit.
- Go Arc on the port's directory, and the port on Go's: the same table goes on, with the same `table-uuid`.
- Damaged Avro and JSON files, with random bytes: an error, never the end of the server.

## 12. Decided, and open

- Publish first, then delete, with the limits of section 5.
- PyIceberg is the second reader, in CI too, with pinned versions and hashes. DuckDB's extension is loaded by a script with a fixed SHA-256. Both only for tests.
- A directory whose tables Go exported goes on with the same `table-uuid` and history. Where that is not possible, the start says why.
- DuckDB 1.5.6 skips files with rows before 1970 when a query filters on `time`, also in a table that PyIceberg wrote: it seems to round the day of a negative time towards zero. The tables are right, and PyIceberg finds the rows. Nothing to change here; `pkg/iceberg_steps/check.py` leaves that filter out for DuckDB.
- Open: how strict DuckDB, PyIceberg, Spark and Trino are. Slice 1 finds out for the first two. The Java library behind Spark and Trino should read a table once before slice 4 is merged.
