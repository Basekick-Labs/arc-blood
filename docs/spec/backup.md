# Backup and restore

Reference: Go Arc at commit 047188b2 (`internal/backup`, `internal/api/backup_routes.go`, `cmd/arc/main.go`).
**[run]** = observed by calling a build of that commit (local storage, single node). Untagged lines about Go are taken from the source only.

Sections 1 to 3 describe Go's interface and files, which this port keeps so that each server can restore the other's backups. Sections 4 to 7 are the rules of this port. Implemented so far: everything but restoring `arc.db` and the configuration, and named targets.

## 1. API

Every route needs an admin token when authentication is on. With `backup.enabled = false` the routes do not exist.

| Route | Answer |
|---|---|
| `POST /api/v1/backup` | 202 `{"message":"Backup started","status":"running"}`, with `databases` if the backup is limited to some [run] |
| `GET /api/v1/backup` | 200 `{"backups":[...],"count":n}`, sorted by id, so the oldest first [run] |
| `GET /api/v1/backup/status` | 200 `{"status":"idle"}`, or the progress of the last operation [run] |
| `GET /api/v1/backup/targets`, `POST /api/v1/backup/targets/check` | write checks of the destinations |
| `GET /api/v1/backup/:id` | 200 the manifest, with `targets` and similar fields if it spans several; 400 `Invalid backup ID format`; 404 `Backup not found`; 503 if the destination cannot be read |
| `DELETE /api/v1/backup/:id` | 200 `{"backup_id":"...","message":"Backup deleted"}`; 400, 404 and 503 as above |
| `POST /api/v1/backup/restore` | 202 with `backup_id`, `message`, `mode`, `status`, `restart_required` when `arc.db` or the configuration is restored, and `staged` when `arc.db` is |

- `arc.db` and the configuration cannot be restored yet. A request that wants one of them from a backup that has it is answered with 501 before anything starts, and the text says what to send instead: `"restore_metadata":false`. Nothing is left out without a word.
- A restore is refused with 503 when the manifest of the backup cannot be read, and with 400 for a `replace` of a backup that names a database without files.
- While a restore has not ended (see "An error after the journal"), no backup is made or deleted and no other restore begins.
- One operation runs at a time. A second one gets 409 `{"error":"A backup or restore operation is already in progress","status":...,"operation":...}`.
- An id is `backup-YYYYMMDD-HHMMSS-` and 8 hex digits, and must match `^backup-\d{8}-\d{6}-[a-f0-9]{8}$`.
- `POST /backup` accepts an empty body. A body needs `Content-Type: application/json`. Fields: `include_metadata` and `include_config` (both true by default, false with `databases`), `databases` (at most 256; unknown ones are 400 with `unknown_databases`, a repeated one is 400, and an empty list means all [run]). A limited backup never contains `arc.db`: asking for it is 400.
- `POST /backup/restore` fields: `backup_id`, `confirm` (must be true), `restore_data` (default true), `restore_metadata` (default true), `restore_config` (default false), `mode`. While `auth.platform_token` is set, `restore_config` is 403.
- An id that does not exist is still answered with 202, and the operation then fails [run].
- The list also has `filtered_foreign` and `hint` when another instance wrote backups to the same place (`?include_foreign=true` lists them), `incomplete_runs` for runs without a manifest, and `warning` with `unreachable_targets`.

## 2. Configuration

| Key | Default |
|---|---|
| `backup.enabled` | true |
| `backup.local_path` | `./data/backups` |
| `backup.operation_timeout` | 2h |
| `backup.default_target`, `backup.target_names`, `backup.targets.<name>.*` | empty: backups go to `backup.local_path` |

A target name matches `^[a-z0-9_]{1,64}$`. Until named targets are ported, a configured target stops the start with a clear error instead of sending backups somewhere else.

## 3. Files of a backup

Below `<local_path>/<id>/`, directories 0700 and files 0600 [run]:

| File | Content |
|---|---|
| `index.json` | Written first with `status: "started"`, at the end with `"complete"` |
| `data/<storage key>` | Data files, schema anchors, `_compaction_state/` manifests |
| `metadata/arc.db` | Copy of the SQLite database |
| `config/arc.toml` | Copy of the configuration file, with its secrets |
| `manifest-files.json` | `path`, `sha256`, `size_bytes`, `database`, `measurement`, `partition_time` and `created_at` of each data file |
| `manifest.json` | Written last. A backup without it does not count as one |

- JSON is Go's `encoding/json`. `manifest.json` and `index.json` are indented by 2 spaces; `manifest-files.json` is `{"version":1,"from_cluster_manifest":false,"files":[...]}` with a line break after each file, and the commas at the start of the next line.
- `total_files` also counts files that Go skipped, so `total_files - skipped_files` are there. `total_files` and `total_size_bytes` include schema anchors, which are also counted in `auxiliary_files`; `databases` counts data files only [run].
- `owner_instance_id` comes from `.arc-backup-instance-id`, a UUID in a 0600 file beside `arc.db`, created when it is missing.
- Left out: `_compaction_staged/`, `_rehome_staged/`, `_delete_retired/`, and every file that a note there calls replaced, also when the replacement is gone: compaction can have merged it since. A log line names each such file. Go Arc keeps the file in the last case. Other files that do not end in `.parquet` are left out too, as in Go.
- `_arc_write_check/` in the destination belongs to the write check and is no backup.

## 4. Making a backup

1. Take the only slot and choose the id. Refuse a destination inside the data directory, or the reverse. Write `index.json` with `"started"`.
2. Copy the configuration. Then store the rows that were accepted before the request: take `Wal.position()`, flush the ingest buffer, and repeat until `Wal.pending_before` is 0 for that position, for at most 120 s. The repetition is for rows whose flush failed earlier: they are only in the write-ahead log until its maintenance replays them, which `Wal.replay_soon()` asks for. The pauses grow from 1 s to 15 s, because each flush makes small files. If this fails, so does the backup.
3. Take `FileLocks.hold("")`, for at most 30 s (data on S3: see below), because everyone who comes later waits behind it. The backup reads like a query and finishes no compaction itself. It fails, and can be tried again, while the server does not know yet what an earlier one left (`OpenJobs.hidden`), while a manifest is damaged or cannot be read (`unfinished_files`), and while queries are refused (`OpenJobs.view`). In a limited backup only the chosen databases count, with one exception: a note in `_delete_retired/` that cannot be read fails every backup, because it can be about any file. A chosen database that does not exist fails the backup.
4. With `arc.db`: take its state, as an image or an open read transaction. Then look whether `arc.db` notes a run of a continuous query whose rows are not in their database yet; see below. List the `.parquet` files, leave out those that a query leaves out, and hard-link the others into `_backup_links/<id>/`. A listed file that is missing fails the backup: under the hold nobody in the server removes one. The directory of a database and a data file can be symbolic links, and are followed; a linked directory further down fails the backup, as queries refuse it. Then flush again and link the schema anchors: ingest stores a file before its anchor, so an anchor taken first could lack a column. Columns whose anchor could not be written before are written now, for at most 10 s each: only the running server knows that they are missing. `Schemas.unsaved` names these tables, so no other anchor is read for it. A backup fails here when the file system of the destination would take two of its files for one, because their names differ only in case. Link the manifests that were set aside. Release the hold.
5. Write the copy of `arc.db`. Copy from the links, computing SHA-256, and compare each size with the listing. Remove the links.
6. Write `manifest-files.json`, then `manifest.json`. From here on the backup is complete, whatever happens. Then write `index.json` with `"complete"`; if that fails, the log has a warning. Every file is written as an upload: synced, then renamed.

**Why links.** Ingest, compaction, delete and retention never change a published file in place: they write a new one, rename it, and remove names. So the links are one consistent state, and the server works normally during the copy. The links keep the space of files that are deleted meanwhile until the copy is done. If a link is refused, for whatever reason, the hold is kept until the copy is done, and `arc.db` is written before the data; writes and queries go on, compaction and retention wait, and a delete gets 503.

**Data on S3.** An object store has no links. There the server puts a file aside only when somebody deletes it before the backup has copied it (`pkg/backup/aside.blood`):

1. Under the hold the backup lists the files as in step 4. An object whose upload got no answer can appear late, so it looks at the open jobs again after the listing, and lists anew until nothing has changed, at most 5 times. Then it notes each file as needed, in memory, and releases the hold.
2. It copies 4 files at a time, and SHA-256 is computed from the same bytes that go to the destination. A file that is copied is not needed any more.
3. Every removal of a data file goes through `Storage.delete` or `delete_batch`: compaction, retention, a delete of rows or of a database. For a file that is still needed, the layer `Storage.KeptForBackup` first copies it inside the store to `_backup_links/<id>/<n>`, compares the size, and then deletes it. When the backup does not find a file any more, or the file was an anchor that has been replaced, it begins that file again, from the copy if there is one.

- **The backup may fail, the delete never does.** A copy inside the store has 10 s for each file, and 1 s more for each 100 MB; to end one that takes longer can take another 5 s. If it takes longer, fails or has another size, the log has an error, the file is deleted all the same, and the backup fails with its name. So deletes answer and count for queries as they do without a backup, and take longer by these copies, one file after the other. A database takes no writes while it is deleted, so that lasts longer too. No file that is missing is left out of a backup.
- A data file that was deleted while the backup was made is in it, with its rows.
- The bucket grows by the files that are put aside, at most by the size of the data in the backup, until the backup ends. `/status` has `put_aside_files` and `put_aside_bytes`, only when the data is on S3.
- What is needed is only in memory, so after a kill nothing is held. `_backup_links/` is emptied, and open uploads there are ended, after each backup, and again before the next one and at the start of the server, for what could not be removed.
- A compaction has its files while it loads them, merges them and stores the result. So the backup asks for the hold again and again for up to 10 min, 30 s at a time, and others get their turn in between. It does not ask again when the files are held until the next start (`keep` in [compaction.md](compaction.md)).
- The keys need the same rights as for compaction: `s3:PutObject` and `s3:GetObject` also cover the copy.
- **Restoring such a backup:** this port does not restore to S3 ([on-hold.md](../on-hold.md#restoring-to-s3)). There are two ways **[run on SeaweedFS]**:
  - A server of this port whose data is on a local disk restores the data, without `arc.db` (`"restore_metadata": false`). Tried with `merge` into empty storage, then with `replace`, and the rows were the same after a new start and a compaction.
  - Go Arc restores the data and `arc.db` onto a local disk or into an empty prefix on S3, and this server can then use the result. Tried with `merge`.

  Both were tried with three small tables that a compaction and a row delete had changed. Nothing else was tried.

**Names of links and staged files** are numbers without an extension, with a list beside them. Go Arc's own backup copies every `.parquet` file below the storage root, and a long key would not fit below another directory.

**Continuous queries.** A run notes in `arc.db` that it counts and that its rows are to be published, and holds the lock of its destination from before the note until they are. So under the hold of step 3 only a run whose publishing failed can be noted. The files of such a run are not in the backup, and a restored server would leave its rows out. So the backup lets go of the hold, publishes these runs, and begins again at step 3. After about 30 s, or at `operation_timeout`, it fails, and `error` in its status names the query, the destination, the time range and the reason. A run that it is publishing then may finish first. When the rows are there but the note cannot be removed from `arc.db`, it fails in the same way. Runs that write to databases outside of a limited backup do not matter, and neither do any to a backup without `arc.db`, or when `continuous_query.db_path` names another file. A run that ends while the backup has the hold waits for it before its rows count.

**Files in cold storage** are not in a backup. Under the hold of step 3 it asks the lists of cold storage (`OpenJobs.tables_elsewhere`, and the view of each table in them). It leaves out every hot file that counts no more, whether its rows are in cold storage or deleted, and never contains the lists in `_arc_tiering/`. It fails when two tables `a/b` and `a/b/c` both have files there, or had: then nobody says which of `a/b` are missing. A file that is only being copied there still counts in the hot store, and is in the backup. `cold_files_excluded` in the manifest and the status is the number of files that count in cold storage, those with a hot file left among them, and `cold_files_excluded_databases` has it for each database; a log warning names the databases. There is no backup while a list of one of its databases cannot be read, or while it is not known whether the last change of one is stored: neither copy is sure then. `replace` refuses such a backup, `merge` and `append` restore the rest. Protect the bucket of the cold store by itself, with versioning or a copy. **[diff]** Go Arc's backup also reads the files in cold storage when it has the store, and then counts only those that are missing there.

**Compaction manifests.** While a compaction is open, its inputs and its output are both in storage. The backup takes those that count, so it holds no open manifest and a restore has nothing to finish. A manifest that recovery has set aside (`.quarantined`) does not fail the backup: queries read all files of such a job, so rows that are there twice are counted twice before and after a restore. The backup contains the manifest, and an error in the log names it. "A manifest that cannot be read" in [compaction.md](compaction.md) says what to do.

**Room.** There is no check before the start: Blood's standard library does not say how much space is free. A full disk fails the backup, which then removes what it wrote. A destination on the same disk can fill the disk of the data, so use another one.

**`arc.db`.** Blood's SQLite has no `VACUUM INTO`. The live file is never copied directly.

- Up to 128 MiB: `Sqlite.export_bytes`. It is a consistent image, and writes to `arc.db` wait meanwhile. Measured on an M-series Mac with 300 inserts running: the slowest took 26 ms at 170 kB and 186 ms at 51 MB.
- Above that, where `export_bytes` fails: rows are copied in pages inside one read transaction, on a connection of its own. (`Db.begin` on the shared pool would take the only writer.) Copied are tables, indexes, triggers, views, `sqlite_sequence`, `user_version` and `application_id`; triggers are created after the rows. The time depends on the number of rows: 68 s for 207 MB with 900,000 rows, on a busy M-series Mac, and 13 s for 195 MB with fewer, larger rows. The slowest of 3000 concurrent inserts took 40 ms. A table without rowid or a virtual one, one with a column of the name `rowid`, a row that breaks a CHECK, or text that is not UTF-8 fails the backup. The read transaction keeps the live WAL from starting again, and Blood's SQLite takes no more writes when it reaches 1 GiB.
- The row copy is made in `.arc-snapshot-<id>/` beside `arc.db`, mode 0700, and removed after the upload. The next start removes what a killed backup left there, because it holds the hashes of tokens.
- A missing or empty `arc.db` fails the backup: opening it would create an empty one.
- Every copy has mode 0600 from its first byte, and its `PRAGMA integrity_check` must be `ok`. The row copy must also have the same schema, except for the statistics of `ANALYZE`, and per table the same number of rows and the same first and last rowid as in the read transaction.
- The copy in memory needs about three times the size of `arc.db` for a moment.
- `operation_timeout` and a stop of the server end the copy at the next 1000 rows or 1 MiB. Not during the export of the image, the making of indexes and the check at the end.
- `retention.db_path` and `continuous_query.db_path` can name other files than `auth.db_path`. Like Go, a backup contains only the one of `auth.db_path`; a log warning names each file that is left out.

**Rows it cannot contain.** A log warning counts files of the write-ahead log that were set aside because they could not be replayed, and all of its files while the log is off.

**At the start** the server removes what a killed backup left (links and partial copies of `arc.db`) and checks the destination once, as Go Arc does. With `backup.enabled = false` it only removes the leftovers. If `backup.local_path` cannot be created or is no directory, the server runs without backups. The same holds when nobody set it and its default, `./data/backups`, overlaps the data directory, as with `storage.local_path = "./data"`; the server logs an error and does not create it. An empty one stops the start, as in Go. So does one that somebody set and that overlaps the data directory **[diff]**.

**At the stop** a running backup gives up. If a system call of it hangs, for example on a network disk, the server waits 5 seconds, stores all rows, closes the log, and then ends without the backup, with exit code 1.

**Failure.** The backup fails if any requested part is missing: a file that cannot be read, `arc.db`, or the configuration file when the server was started with one. It then removes its own directory, so nothing is left to list or restore. After a kill there is a directory with `index.json` at `"started"` and no manifest; it appears in `incomplete_runs`, cannot be restored, and can be deleted. Links are removed at the next start. A stop of the server ends a backup in the same way: at the next piece of 1 MiB, without cleaning up.

**Delete** removes `manifest.json` first and makes that durable, so a delete that stops half way leaves no backup that looks complete. `index.json` goes last, so that the list shows what a delete left as an incomplete run. It also removes what an unfinished upload left (`*.part`), and the empty directories. It never follows a link out of the backup. As in Go Arc, the list hides a backup directory that is a link, but its detail can be read by id: whoever can put a link there can also change the manifest. A file that listings hide stays, and the log names the backup: so a backup writes its files as uploads, never with `Storage.write`, whose `.arc-*.tmp` nothing can list.

## 5. Restoring data

`mode` decides what happens to what is there:

| `mode` | Effect |
|---|---|
| `merge` (default) | Adds missing files. Refused when that could store rows twice |
| `append` | The same without that check |
| `replace` | The databases of the backup contain exactly the backup's files afterwards. Other databases are not touched |

**When rows could be stored twice.** This is decided for each table by the times of the rows, never by the names of files. A name does not say where rows came from: files are compacted, rewritten by row deletes, replayed from the write-ahead log under a new name, and moved to another hour. For each table that would get files and also has files that are not in the backup, the lowest and highest `time` of all these files is read. If a file to add and a file that is not in the backup have a moment in common, the merge is refused. A row that is in two files has the same time in both, so without a common moment no row is there twice. A file whose times cannot be told, because it is damaged or a row has no time, has every moment in common. A file without rows has none. Nanoseconds and microseconds are compared with the coarser of the two. If the backup has a `.quarantined` compaction manifest, its files that are here already are compared too: such a job can have left a row in two files.

This refuses some merges that would be safe, for example when rows arrived late. The refusal names one table and two files, how many tables there are, and what `append` and `replace` would do.

This check cannot see that rows were deleted since the backup and nothing is left of them, so the log says when a `merge` starts that it brings such rows back. When a backup lacks files, `merge` and `append` restore the rest, and the log says how many are missing. A continuous query that runs again for an old window can also write rows that a merge has brought back; `replace` together with `arc.db` avoids that.

**Always refused**, before anything changes:

- with `merge` and `append`, a file of the same name with another size. The content of files that are there already is not compared; the log says so;
- two names that differ only in the case of letters, in the backup or between it and the storage, if the file system does not tell them apart;
- any restore while this server has files in cold storage, in whichever database, or cannot tell whether it has: see section 5 of [tiering.md](tiering.md). This is asked before anything is written, and once more right before the journal;
- with `merge` and `replace`, data files here whose names storage cannot use: nothing is known about their rows;
- a file that is missing in the backup or differs from its SHA-256 (anchors and compaction manifests have none in the backup; for them only readability is checked);
- a manifest that cannot be read, or not enough room: a restore leaves free what the watched directories on that disk need to take writes, or 128 MiB when none is watched, and 64 MiB more. It is measured on the disk of the data, also with `wal.disk_pressure_enabled = false`;
- a backup whose files are not as many as its manifest says (`total_files` without `skipped_files`, `compaction_state_files`), or that has a link, or a file that is none of its kinds;
- `replace`, if the backup says that it lacks something (`skipped_files` that are not in `skipped_reconciled`, `unaddressable_files`, `manifest_only_files`, `cold_files_excluded`, or more than a tenth in `unregistered_skipped`), or if one of its databases has no data files. It would remove rows that the backup cannot give back;
- `replace`, while the WAL is off and its directory has files: they would be replayed once it is on again.

A schema anchor that ingest had set aside as damaged (`_schema/.../x.parquet.damaged-<time>`) can be in a backup. It is counted, but not restored: nobody reads it.

**Compaction manifests in the backup are settled, never restored.** If the output is in the backup with the size in the manifest, its inputs are left out. An output without rows also counts with another size, as in recovery: otherwise deleted rows would come back. Otherwise the output is left out and all inputs must be there. Refused is anything else, and a manifest whose input is the missing output of another one. A `.quarantined` manifest is put back under its name with all files, and the log names it: queries then count what they counted before the backup. "The backup's files" are always those that are left after this.

Steps:

1. Check all of the above. Then take the hold for a moment and settle the compactions and row deletes of these databases that were cut off, as recovery does; that may not run on this server. Refused while a job is not settled or a file is hidden. Rows of a continuous query that are not in their database yet are only a reason in step 3: a run that goes on now will store them. The server goes on as usual until step 3.
2. Copy every needed file to `_restore_staging/`, checking size and SHA-256. Sync each. Their names there (`s0`, `s1`, ...) are not yet the numbers of the journal, because it is not known yet which of them are needed.
   - `replace` compares the bytes of a file that is in storage with the right size, and remembers its inode, size and time. It copies the file if the bytes differ, or if the backup has no checksums.
   - Not enough room: refused. The old files stay until the end, so all copied bytes are needed at once, above the space that the server keeps free.
   - Refused too: a database whose files cannot be renamed from `_restore_staging/` and back, because it is on another file system, on another mount of the same one, or in a directory of another user. This is tried in every directory with an empty file, `_restore_probe`. The list of these directories, relative to the storage, is in `_restore_state/probes` before, so the next start or restore finds the file if the server is killed meanwhile.
   - Stage `arc.db` and the configuration, each in the directory of the real file (links resolved), because it can be on another disk.
3. Store the rows that runs of continuous queries have noted for these databases, which waits for a run of the same query, then pause these queries (`QueryRuns.pause`) and wait for those that run, which takes at most 11 minutes. If one has noted rows in between, they go on and this is repeated, three times. Meanwhile a run that begins is refused with 503, in every database. One by the schedule comes again within a minute and covers its window; one that never ran keeps the start of its window. Then pause the Iceberg export (`Exports.pause`), which takes no file locks, and wait for a pass that runs, at most 150 s. Both go on after step 8 and after every failure, except when the databases stay closed until a restart. Nothing is published meanwhile, so the tables whose old files go are written down before the first file moves (`OpenJobs.missing`, `docs/spec/iceberg.md` section 5), and also what step 1 removes of a compaction that was cut off. The first pass of a table after that settles its note, also when the files were put back. With an older `arc.db` from the backup the notes are those of then, and count as little as anything else that it says of the export before each table had its first pass. Take `FileLocks.hold("")`, for at most 10 minutes. The reasons of step 1 to refuse are asked again. `OpenJobs.close("restore", ...)` for the affected databases: new queries get 503. Then wait for the running ones, each at most as long as `query.timeout` and 5 s, or 5 minutes without a limit; one that still goes on then is a reason for another round. Writes still work.
4. With `merge` and `append`, write the columns that wait for their anchor; a sealed database writes none. Seal the databases in the ingest buffer, sorted, each folded name once, with a short limit for each. Writes to them get 503 with `Retry-After: 1` from here on. In every mode a seal fails while the WAL still has rows of the database, so no row from before the restore can come back. If columns wait for their anchor even now, the restore fails.
5. **List the files again**, because ingest and compaction went on until now. Repeat the check for duplicates, and decide now what to remove and what happens to the anchors and notes. New anchors are staged like files. If a file is needed that is not staged, everything is released, that file is compared or copied, and steps 3 to 5 are repeated. A wait of step 3 or 4 that passes its limit also means another round, and what is staged stays. After three rounds the restore fails and says so. Then the staged files get the numbers of their entries in the journal.
6. Write the journal: `_restore_old/journal`, then the directories that are missing, then `_restore_state/journal`, both with the same text and its SHA-256. It has one entry for each file, anchor and note that comes, goes or is replaced, with the size of the new one, and the directories that it makes. Before that, check that every new file is there with its size, that its place is free or has the file that goes, and that the journal reads back as it was written: an exchange that begins but cannot be completed would stop every later start. If writing fails, the journal is removed and synced; if this fails too, it counts as an error after the journal. **While `_restore_state/journal` is there the restore will be completed; before that it has changed nothing.**
7. Move all old files to `_restore_old/`, sync, then rename the staged files into their places, sync. A directory that gets a name is synced before the one that loses it. `_restore_staging/` needs no sync when it loses one: a name that comes back there is a second name of the same file.
8. Remove both copies of the journal, the second one first, and sync. With an `arc.db`, remove its note and then `_restore_state/arc-db`, each with a sync (section 6). Then remove the three directories. Only then: `unseal(seal, true)`, `OpenJobs.sync`, `OpenJobs.open`, and release the hold. Queries come after `unseal`, which makes ingest read the anchors again. What cannot be removed is only logged.

**Notes.** One in `_delete_retired/` names a file that a finished row delete of Go Arc still has to remove, and hides it. It is removed only if its file is published by this restore or kept by `replace`: otherwise compaction and backups of this port would leave out a restored file, and Go Arc would delete it. With `merge` and `append`, a hidden file that is still there keeps its note, or its rows would come back beside those of its replacement. Its functions are lifecycle's (`pkg/storage/retired.blood`).

**An error before the journal**, also a limit that passes in step 1, 3 or 4, undoes the steps in reverse, with `unseal(seal, false)`, and removes staged files and directories that it created.

**An error after the journal** is tried again, three times within about half a minute. If it stays, the old files are put back as with `undo` below, with the same number of tries, and the restore has failed without effect. If that does not work either, or `backup.operation_timeout` passes or the server stops meanwhile, the operation is `failed`, and the hold, the seals and the closed tables are **kept until a restart**: otherwise queries and compaction would work with half of the new files. The error says so, and that compaction, retention, deletes, backups and restores wait or fail for all databases until then. Once the old files are being put back, the next start goes on with that, not with the restore.

**Every part of step 7 can be repeated.** Until step 8 files are only renamed, never copied or deleted. A new file that is still in `_restore_staging/` has not been published; when it is gone, its place must have a file of the size in the journal. After a power loss a renamed file may have both names; then the wrong one is removed. That it has none of them is not provided for: file systems with a journal and those that copy on write do not let that happen.

**After a kill.** The next start does this first, before `arc.db` is opened, the WAL is recovered or anything is served: with a journal, take the locks of `hold("")` and of compactions by hand, and do steps 7 and 8; without one, remove the three directories, the directories that the restore had made, and what was copied beside `arc.db` and the configuration, which have fixed names: `arc.db.restoring` and `arc.db.trial`, but not an `arc.db.pending-restore`, whose data is restored. With a journal that names an `arc.db` the start does either only where the note of that restore is, and removes the note and `_restore_state/arc-db` last (section 6). It removes `arc.db.trial` always, and `arc.db.restoring` only when no note is there. When only the second copy is there although files were moved, somebody has removed the first one, and the start fails. A journal that cannot be read or completed stops the start with a clear error. As long as there is a journal, Go Arc must not be started on the directory: it does not know about it. The limit is 60 s, because a compaction process of the killed server can still be ending, or one by hand can run; if the locks do not get free, the start fails and says so. It takes them as soon as one of the three directories is there. Another server on the same directory is not a case here: this one has waited for its end ([storage.md](storage.md#one-server-for-each-directory)). Without these directories it takes none.

**A restore that cannot be finished.** Until step 8 nothing is deleted: moved files need no room, and everything from before is in `_restore_old/`. So there are two ways out. The 503 of the closed databases says only to restart the server. If the start cannot finish the restore either, its message names the journal, the file, the reason, and these steps:

| Situation | Steps | Cost |
|---|---|---|
| The disk is full, or a mount or a permission is wrong | Put that right and start Arc: it finishes the restore | None |
| A staged file is missing or damaged | Copy it again from the backup to the name that the message gives, and start Arc. It checks the size | None |
| It should not be finished | Create an empty file `_restore_state/undo` and start Arc. It takes out what the restore published, moves the old files, anchors and notes back, puts the old configuration back, and removes the `arc.db` that it has copied. Of the data this needs only the old files, so it also works when restored ones are lost or damaged. An undo that is cut off continues at the next start; without the file `undo` the next start completes the restore instead | The restore has no effect. No rows are lost: the databases took none in between |
| The journal is damaged | Arc uses the second copy by itself | None |
| Its `arc.db` is not where `auth.db_path` is | See section 6, `arc.db.restore-open` | None, or the restored `arc.db` if its files are lost |
| Both copies are damaged | Move `_restore_state/`, `_restore_staging/` and `_restore_old/` out of the storage, and `arc.db.restoring`, `arc.db.pending-restore` and `arc.db.restore-open`, if they are there, away from `arc.db`. Start Arc, and restore again with `replace` | Rows written after the backup are only in the files of `_restore_old/`, without their names |

Slice 4 tests every row of this table, and an undo after a kill at every step, with and without `arc.db`. `arc.db` itself is replaced only when the journal is gone, so an undo never has to bring it back.

**Schema anchors.** With `replace`, the databases have exactly the backup's anchors afterwards, and only of measurements with files in the backup. With `merge` and `append`, only measurements that get files are touched. If one had no files, it gets the backup's anchor. Otherwise the live anchor and the backup's are merged as ingest merges them, and the result is `complete` only if both exist and are: every file is from here or from the backup, and nobody writes to these databases at that moment. An anchor of the backup can lack a column of its files, for example after a time with `query.stable_schema = false`. A query that leaves out files by their time then does not know this column, whether the anchor is complete or not. So before the databases are closed, the footers of the files that come are read, and columns that the anchor lacks are added. The mark goes when a footer cannot be read, or when a column has no name or has, and the anchor lacks, a type that no anchor made from data files can have; the log says which columns queries may not know then. When nothing is missing the anchor stays as it is, byte for byte, and no anchor gets the mark by this. Not covered: `replace`, which takes the backup's anchor as it is; what the live anchor lacks of files that are here already; a file whose type for a column is another than the anchor's. No row is lost by any of these. A damaged anchor refuses the merge, and the error says what to do.

**Its own DuckDB.** The times of rows are read by a DuckDB with one thread and 512 MiB that the restore opens and closes. It may read the data and the backups and nothing else. That of queries may not read the backups.

**Continuous queries after `replace`.** Their output is that of the backup, but they go on where they were, so the windows since the backup are missing. The log names the queries that are ahead of it, or says that it cannot tell, when they are not in `arc.db`. Ahead is a query whose last window ends after the start of the backup, or that has completed a run since then: the end of a window is set when a run begins, and its rows can be stored much later. Not seen is a run that ended before the backup and whose rows were published after it, because that had failed at first; a backup with `arc.db` publishes such rows before it begins. To fill the gap, run such a query by hand for the time ranges that the restored data lacks; its history lists its runs.

**Answer.** The answers and the progress have exactly Go's fields, and count as Go does: `processed_files` includes files that are there already. The log states the number of files added, removed, replaced and left, and the bytes. If the WAL directory has `*.failed` files, it says that these may hold rows from before the restore; nothing replays those by itself.

## 6. Restoring `arc.db` and the configuration

`arc.db` is replaced at the next start, as in Go: `restart_required` and `staged` are true. Both `arc.db` and the configuration are staged as new files with mode 0600. An existing file or link under that name is never followed.

The restore copies the database in step 2 to `arc.db.restoring`, beside the real file, with the checks of step 1 below, and then tries it. A failure ends the restore, and nothing of the copy is left. Step 7 renames it to `arc.db.pending-restore` last, when every data file is in its place, so a file that waits always belongs to data that is restored. When no data file changes there is no journal, and only this rename. While an `arc.db` of an earlier restore waits, another one is refused **[diff]**: Go Arc replaces it.

**The trial [diff].** Right after the copy, and before anything is closed or changed, a second copy, `arc.db.trial`, goes through what the next start does with `arc.db` before it listens, with the settings of the running server: the tables of the Iceberg export, retention, continuous queries and MQTT, and the step that makes the first token. Start and trial use the same function for the tables (`prepare_tables`), so that they cannot differ. What would stop the start refuses the restore. So does a database after whose restore no valid token has the permission `admin`; `auth.platform_token`, or `auth.force_bootstrap` with a new token, is the way out. With `auth.enabled = false` that is not checked, and the log says so. Retention and continuous queries with a file of their own are left out, because that file is not in the backup. Files in cold storage refuse it too, also those that this port has moved itself: their lists are not in a backup yet. When the token of `auth.force_bootstrap` is the only way in, the restore goes on and the log says that the setting must stay on for the next start. The answer names tables and settings, and never a token or its hash.

The copy has mode 0600. It gets what a start writes, so it is removed at once, with SQLite's files beside it, and the file that waits stays as it came. After a kill the next start removes it. An older version of this port does not know the name and leaves the copy there; it holds the hashes of tokens, and can be removed by hand. Settings that change between the restore and the restart can still make that start refuse; its message says how to go back.

**`arc.db.restore-open`** is a note beside it, from right before the journal is written until right after it is gone. It names the backup and the storage, and has a random text that the journal and `_restore_state/arc-db` have too, so it is recognized when the storage has moved. The start ends the restores of its storage first. If the note is still there then, the start has another storage, or a disk is missing, and it stops: it would apply the `arc.db` without knowing whether its data is there. The message says what to do, also if that restore is not wanted any more.

The journal then has the version 2, and names the `arc.db`. A version of this port that does not know it stops and changes nothing, but says that both copies of the journal are damaged: **start the newer one again, and do not move the directories away.**

A start completes the restore, or takes it back, only where its note is beside `auth.db_path`. The directory can have moved with its files. Without the note the path is another one, or a disk is missing, and the start stops: it would leave an `arc.db` behind that a later start pairs with the wrong data. If the files are really lost, the operator creates the empty file `_restore_state/without-arc-db`. Then the restore ends without them, one way or the other. The start refuses this while a file `arc.db.restoring` or `arc.db.pending-restore` without the note is beside `auth.db_path`, because it would apply or remove it. Should they come back, their note is still there, and no start applies them by itself.

While `_restore_state/arc-db` is there, no other restore begins. One with `arc.db` is refused too while an `arc.db.restoring` is there, because another server can have the same `arc.db`. It is not built for two servers that restore the same `arc.db` at the same moment: before the journal is written nothing tells their copies apart. A second server that only starts in that time removes them, and the restore is refused. `arc.db.restoring` is removed at every start, once no journal and no note is left. While an `arc.db` waits, also one that Go Arc has staged, no restore of the data begins either, or that `arc.db` would be paired with the later data.

**Windows that would come twice [diff].** The `arc.db` of a backup has each continuous query as far as it was then. What it has stored since can still be there, and after the restart it would compute and store these windows again. So with `arc.db` this is checked right after the trial, before any data is copied, and once more when no query runs any more:

| `mode` | Refused when a query that is turned on in the restored file writes to a table |
|---|---|
| `merge` | with a file that is not in the backup |
| `replace` | with a file, in a database that the backup does not have. In the others such files are removed |
| `append` | never: it says that rows may come twice. The log names the queries |

It looks only into these tables. When one cannot be listed, `merge` and `replace` are refused for it too. Files decide, and not the times in them. A run stores its rows under the time of their group: with an interval of ten minutes and groups of an hour, the last run before the backup and the first after it both store rows of 12:00. So a table that clients write to as well is refused too, and so is one whose source rows are gone.

On a server that goes on working nearly every `merge` with `arc.db` is refused for this reason. The refusal names up to five tables, the queries that write to them, one file of each, and the ways on, in this order: `restore_metadata: false` restores only the data, and the queries go on from where they are; `append` restores everything, with these rows twice; `replace` restores everything and deletes what was written since the backup. It says when `replace` would not help, or is not possible with this backup. When the request had `replace`, `append` would also double what was compacted or rewritten since, and `replace` without `arc.db` leaves a gap in the results of the queries; the refusal says both, and names `merge` with `restore_metadata: false` first, which can be refused itself when files were compacted since.

Queries that are turned off in the restored file do not refuse it, and are named in the log: they would store rows twice when somebody turns them on. When continuous queries are off in the settings, all count as turned off. With `continuous_query.db_path` naming another file nothing is checked.

A later mode could keep the present position of such queries instead. That would mix two databases, so somebody has to ask for it.

**Until the restart [diff].** The server has the data of the backup then, and still the `arc.db` from before. Go Arc goes on as if nothing were. This port does the following, from before the exchange until the restart; after a restore that fails everything goes on.

| What | Rule | Why |
|---|---|---|
| Continuous queries | First the runs of all databases store what they have computed, or the restore is refused. Then none runs, and one by hand gets 503 | The notes about such rows are in the `arc.db` that goes, and the restored one computes the windows again |
| Retention | None begins, and one that goes on ends between two files. By hand it gets 503. The log says so at each time of the schedule, once an hour at most | The policy can be the very mistake that the restore repairs. It is the same when `retention.db_path` or `continuous_query.db_path` names another file, which no restore replaces: a server in between two states deletes and computes nothing |
| The Iceberg export | Stands still | What it has published is noted in the `arc.db` that goes |
| Another restore | 409 | See above |
| A backup with `arc.db` | 409, which names `include_metadata: false` | Its data and its `arc.db` would be of two times |
| Queries, writes, deletes of rows, compaction | Go on | They don't depend on `arc.db` |
| A delete of a database, with the Iceberg export on | Goes on. After the restart delete it once more | The restored `arc.db` can still have its Iceberg tables |
| Moves to cold storage | Go on, by the policies from before. No rows are lost, because the lists beside the data decide | To be settled before moves are switched on: this server refuses further restores of data once it has moved files |

None of this is kept over a restart, which applies the `arc.db`. To keep the current one, remove the file that waits and restart.

At the start, after an unfinished data restore and before `auth.prepare_db_file`, which would create a missing `arc.db`:

0. Look for the staged file beside `auth.db_path` and, if that is a symbolic link, beside the file it leads to: Go stages beside the link, this port beside the file. Two files stop the start, because only a person knows which one counts. One beside the link is renamed to be beside the file; if that is another file system, the start stops here, with nothing changed.
1. Check the staged file: header, size (at least 512 bytes), `PRAGMA integrity_check`, at least one table of Arc, tokens that can be read, the rules for tiering that hold for every `arc.db` at the start, and with authentication on, that this port supports its content. A missing table has no unsupported rows, and the file is not migrated. The check leaves no sidecar, and removes those that it finds: nobody writes to a file that waits.
2. If there is an `arc.db`: compare the tokens, and log by name those that work in the restored one and do not now, or work now with other permissions or another expiry. Move its WAL into it, which waits for another program that has it open, for at most 30 s; then the start stops. If the database is damaged, its sidecars are kept with it, and it is not known whether another program has it open.
3. Write `arc.db.cold-metadata-unverified`, which Go Arc reads, before anything moves, so that no kill can lose it.
4. Remove the `arc.db.before-restore` of an earlier restore, its sidecars first. Write `arc.db.restore-begun`, rename `arc.db` to `arc.db.before-restore`, and **after it** its remaining sidecars.
5. Make sure that no sidecar of `arc.db` is left, rename the staged file to `arc.db`, sync the directory, remove `arc.db.restore-begun`, and log a warning that a restore was applied. An old WAL must never meet the new file.

`arc.db.restore-begun` tells what a missing or new `arc.db` means. A start that finds no staged file removes it.

| `arc.db` | `restore-begun` | What happened | What the start does |
|---|---|---|---|
| missing | there | an earlier start was cut off | sidecars that are still there go to `arc.db.before-restore`, then step 5 |
| missing | no | a new server, or somebody removed it | sidecars go to `arc.db.left-over`, because their database is not known, then step 5 |
| there, and `before-restore` too | there | another program has started since the cut, and made an empty one | that one is kept as `arc.db.made-in-between`, then step 5 |

Sidecars are the `-wal`, `-shm` and `-journal` files.

If the staged file fails a check, the server does not start, and `arc.db` is unchanged **[diff]**: Go Arc sets a damaged one aside as `.rejected` and starts with the current database, so an operator can take the restore for done. The error says that removing `arc.db.pending-restore` keeps the current database, or, when an earlier start was cut off between two renames, which files to remove and to rename. A file that is locked, or cannot be opened, is no damaged file: then the error says to repair that and start again. A damaged current database does not stop the restore that repairs it.

`arc.db.before-restore` is one generation, as in Go, with mode 0600. To go back: stop the server, remove `arc.db` **and its `-wal`, `-shm` and `-journal`**, and rename it to `arc.db`, and its `-wal`, if there is one, to `arc.db-wal`. A log that stays beside another database damages it. The log of the server says so too.

**Another program starts first.** Go Arc applies what this port has staged, and the reverse; both were run. A version of this port from before this section ignores the file: it runs with the current `arc.db`, or with an empty one if a start was cut off just before (the table above), and the next newer one applies the restore then. What was changed in `arc.db` in between is only in `arc.db.before-restore`. So start the new version once before going back to an older one, or remove the file.

**A restored `arc.db` brings back the state of that time.** Revoked tokens work again, and newer ones are gone. Continuous queries continue from their old position, and with `append` they write windows again that are already there; the other modes are refused then (see above). The log says that the state is the old one when the restore has succeeded and when it is applied. `restore_metadata: false` leaves `arc.db` alone. `license_clock.json` is never restored.

**`restore_config`** does nothing if the backup has no configuration file, as in Go [run]. Otherwise it is refused before anything changes if:

- the server was started without a configuration file, or the file or its directory cannot be written, or the file cannot be replaced by a rename (a mounted file, for example);
- this port would not start with the restored file. Go Arc's can turn on features that are not ported;
- its `storage.local_path` or a database path differs from the running one. The next start would then miss the journal or the staged `arc.db`.

The current file is kept as `arc.toml.before-restore-<id>`, created with mode 0600 and never overwritten, also not when step 7 is repeated. The new one takes effect at the next start.

## 7. Safety

- Paths are built only from the keys found by listing `<id>/data/`, each checked by the storage's key rules. The `path` in `manifest-files.json` is only compared with them. `..`, absolute paths, symbolic links, names that differ only in case on a disk that ignores case, and keys that are too long are refused.
- Only database data and `_schema/` are restored, and `_compaction_state/` is read. Any other key that starts with `_` or `.` is refused.
- The destination must not be inside the storage directory, or the reverse.
- Numbers from a manifest are checked before any arithmetic. `manifest-files.json` can have hundreds of megabytes and is read as a stream, with a limit for each entry. Older backups of Go do not have it; then only sizes from the listing are known, and the log says that no checksum was compared.
- A stop of the server ends a backup, see section 4. A restore stops before step 6 or completes.
- `_backup_links/`, `_restore_staging/`, `_restore_state/` and `_restore_old/` begin with `_`, which Go Arc and this port do not treat as databases. Each of them is removed when it is empty.

## 8. Differences from Go

| Case | Go | Here |
|---|---|---|
| Buffered rows | not in the backup [run] | flushed first |
| Files that vanish or cannot be read | skipped up to 10 % | the backup fails |
| `arc.db` or configuration cannot be copied | warning | the backup fails |
| Files in cold storage | in the backup when the store is there | left out and counted |
| A failed backup | leaves its files | removes them |
| `backup.targets.*` or `backup.default_target` | used | stops the start until targets are ported |
| Restore that is interrupted | leaves the files copied so far | completed at the next start, or without effect |
| Restore that could store rows twice | adds the files | refused unless `append` is given |
| `replace` on a single server | 400 | available |
| `append` | 400 | available |
| Text of the 400 for another `mode` | names `merge`, and `replace` for cluster nodes only | names the three modes |
| Delete of a backup | leaves its empty directories [run] | removes them |
| JSON nested deeper than 128 in a manifest | read, up to 10,000 | cannot be read, so the list fails |
| Delete that stops half way | the list may show nothing of what is left | shown as an incomplete run |
| Compaction manifests of a backup | restored | settled during the restore |
| Staged `arc.db` that is damaged | set aside, the old one is used | the server does not start |
| `arc.db` check | `quick_check` | `integrity_check` |
| Restored configuration | written as it is | refused if this port cannot start with it |

Not ported yet: named targets, object stores as destination, restoring to data on S3, the cold tier, Iceberg. Clusters are not ported at all. A backup that needs one of these, or that was made on a cluster and cannot be restored completely, is refused with a clear error, never restored in part.

## 9. Slices

1. This spec.
2. Formats, list, detail, delete, status, write check.
3. Making a backup.
4. Restoring data, with tests that kill the server at every step, undo a restore after each of them, and use several seals at once.
5. `arc.db` and the configuration.
6. Named targets, and object stores as destination. Data on S3 as the source works.

The conformance cases come before slice 2. Two of them cross over, in both directions: `other-engine` restores a backup that the other server made, and `staged-by-the-other` applies an `arc.db` that the other has staged.
