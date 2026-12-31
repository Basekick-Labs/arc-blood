# Cold storage tiering

**State: plan. Nothing of this is built.** A licensed feature (`tiered_storage`): finished daily files move from the hot store (`storage.*`) to a cold object store, and queries read both.

**The rule:** at every moment, also after a crash or a power cut, each stored row counts exactly once. When the server cannot tell, the query answers 503. It never leaves rows out silently.

Scope: one node, S3. Clusters come later. Azure and GCS need nothing here once `storage.Storage` has them.

## 1. Who decides where a file is

The file name says nothing: a file has the same key in both stores. **A row in `arc.db` decides, and only that row.**

| Row for the key | Queries read | Left to do |
|---|---|---|
| none, or `hot` | the hot file | |
| `hot`, and `copying` | the hot file | a copy may be in cold, whole or not |
| `cold` | the object, never a hot file | if a hot file with this key exists, delete it |
| `removing` | neither | delete the object, and a hot file with this key |

**One rule carries the rest: a hot file whose key is `cold` or `removing` never counts**, wherever it comes from: a move that is not over, a restore, an old data directory. Queries leave it out, and so does everybody else who lists hot files to rewrite, delete or copy them.

- `tier_files` (`hot` and `cold`), `tier_migrations`, `tier_state` and `tiering_policies` have Go Arc's columns and indexes. `tier_moves` and `tier_stays` (section 4) are this server's own tables. `tier_moves` has `copying` and `removing`, size, number of rows, time of the newest row.
- Hot rows are only for the routes. The truth there is the listing of the hot store.
- An object without a `cold` row never counts, and finding one never writes a row, except in section 5.

**Queries do not read SQLite.** `tiering.Cold` holds the `cold` and `removing` rows in memory, as a map by table. It is filled before queries may read, and changed after each commit. `view("db/measurement/")` gives the files, a number that goes up with each change, and a reason to refuse. A query fixes its files as today, in a loop until nothing changed: both views, the hot list, both views again. It adds the cold files before it decides that a table is empty.
So one change of `Cold` is the switch, in one step. `OpenJobs.hidden(prefix)` names these keys too; compaction, retention, DELETE and backup ask it already, the deletion of a database has to.

**One slot.** Rounds, `reconcile`, settling, removals of objects and receipts, and moves back take the same slot, one at a time. Whoever has it reads the row again before each delete.

## 2. A move

Only files of finished days, `*_daily.parquet` or a DELETE's rewrite of one, older than the policy's age.

0. **Once per round:** raise the epoch (section 5).
1. **Record** `copying`, for a batch. Not synced: if it is lost, an object without a row is left, and that never counts.
2. **Copy**, without a hold, as a stream. Then ask the cold store for the size. After `OutcomeUnknown`, call `settle` and ask again.
3. **Hold the day**, with a short limit. Busy: come back later.
4. **Check** under the hold: the file is still in the hot store with that size, and neither in `unfinished_files` nor in `hidden`. If not, release the hold, and then delete the copy and the row.
5. **Switch**, in one transaction for the files of the day: `cold`, and `copying` goes. Then `Cold.add`, and release the hold.
6. **Sync** `arc.db`, once per batch.
7. **Receipt:** write the empty object `_arc_tiering/moved/{key}`. It says that the hot copy may be gone from now on.
8. **Wait** for the queries that began before the switch. Not for the write-ahead log: no flush writes a daily file.
9. **Look** at the object once more, then delete the hot copies and sync their directories. If the object is missing or has another size, the row goes back to `hot`: the hot copy is whole.

When 6 or 7 fails, the hot copies stay, and later rounds go on from there. They count once all the same.

**Sync.** `arc.db` uses WAL with `synchronous=NORMAL`: a power cut can take back the last commits, and no file may be deleted on the word of such a commit. `Sqlite.wal_checkpoint_mode(.Full)` syncs the log and the main file. When busy it fails with `Error.Busy`, after up to 5 s in which nobody else can write to `arc.db`. A long read, such as a backup's copy, makes it busy. So: one per batch, and a growing pause after `Busy`. `log = -1` counts as a failure.

**A commit with an unknown outcome** in step 5: both copies are whole, so `Cold.add` goes ahead. The files are *undecided*: the same transaction is repeated until it is known to have succeeded, and nothing of them is deleted before.

| Crash after | On disk | At the next start |
|---|---|---|
| 1 to 4 | hot, perhaps an object | hot counts. The next move writes the object again; if the hot file is gone, the object is deleted |
| 5, not synced | both | what the row says; both copies are whole |
| 6 to 8 | both, `cold` | cold counts, the hot copy never does; then from 7 on |
| 9, in part | `cold`, some hot copies | the same |

**At the start**, `first` of `compaction.run_background` checks the epoch and loads the rows. It uses no network and lists nothing. Leftover hot copies are found by the first round.

**An unclear delete.** A delete that got no answer can still take effect later. So a leftover object is overwritten, not deleted, while its hot file exists. A key whose delete was unclear is not uploaded again: its `removing` row stays until a delete has succeeded.

## 3. Taking files out of cold

Used by DELETE, retention and the deletion of a database. It works for each `cold` file, also while a hot copy is left.

1. Under the hold: one transaction turns `cold` into `removing`. Then `Cold` is changed. After an unknown outcome the files are undecided, as above.
2. Sync. Before that nothing is deleted.
3. Delete the receipts, then report success. If that takes too long, the answer says that the removal goes on; the rows are out of all queries by then.
4. In the background: wait for the queries, delete the object and the hot copy, then the row.

| Who | Cold files |
|---|---|
| Query | reads them; a missing object is an error, never skipped |
| `SHOW DATABASES`, `SHOW TABLES`, database routes | names, numbers and sizes from both, each file once |
| DELETE | fixes its files as a query does. A file whose rows all match is removed. One with some matching rows stays: 207 with `cold_files` and `cold_rows_not_deleted`. Cold store unreachable: 207 with `cold_not_examined` |
| Retention | also tables that are only in cold; removes a file whose newest row, as recorded at the move, is older than the cutoff |
| Deleting a database | exists also when it is only in cold. All its rows become `removing` in one transaction; if that fails, the database stays. `cold_files_deleted` counts them |
| Compaction | hot files only. Late rows of a moved day become a new hot file |
| `arc compact` by hand | cannot read `arc.db`, so it refuses while `_arc_tiering/state.json` in the hot store says that files are in cold |
| Column types (`_schema`) | an anchor is complete only when the cold files were read too |

## 4. Without a license, or turned off

- **Moves and routes** need the license. It is checked at the start and before each round. The routes answer as Go Arc's do.
- **Reading does not.** While there are cold rows and `tiered_storage.cold.*` names the store, queries read them, whatever the license or `tiered_storage.enabled` says.
- Cold rows, but no usable cold store in the settings: queries of these tables answer 503 and name the setting. Other tables work.
- A move that was switched is finished in any case, and so is a removal.
- **Retention, DELETE and the deletion of a database** reach moved files as well, by section 3, with or without a license. When the cold store does not answer or is not in the settings, they say so and never report success while cold rows remain: DELETE with 207 and `cold_not_examined`, retention with an error in its run, and the deletion of a database is refused.
- **At the start** the server warns when tiering is on without a license: no more files are moved, and how many are in cold.

**Moving files back. Difference:** Go Arc has no such way: `migrate` takes only hot to cold, and `hot_only` leaves moved files where they are. Here `POST /api/v1/tiering/migrate` with `"from_tier":"cold"` and `"to_tier":"hot"` does it, for all, one database or one measurement, by admins and **without a license**. `dry_run` works too.

**Do this before you turn tiering off, or go back to a server without it.** When it is done, `GET /api/v1/tiering/status` shows no cold files.

- **Room first.** The sizes of all files of the request, and what the disk gate keeps free, must fit on the disk. Otherwise nothing is moved, and the answer is 507 with the bytes needed, free and missing (not the gate's 503, since waiting does not help). This is checked also while `wal.disk_pressure_enabled` is off. The gate is asked again before each file, since others write too; if it refuses then, the answer says how many files were moved and how many bytes are missing.
- **They stay.** The request writes a row to `tier_stays` for what it named: everything, the database or the measurement. Automatic rounds move nothing of that any more, new files included. A mark on single files would not do: compaction makes new files of them. It is written before the first file is moved.
- **It ends** when an admin moves that database or measurement, or something that contains it, to cold by hand (`migrate` from hot to cold), or sets or deletes the policy of the database. `status` and the effective policy show it.

One file, in the slot:

1. Raise the epoch, once per request. Download to a file that no listing shows, check its size, sync it.
2. Hold the day. Put the file in place and sync the directory. Its key is `cold`, so it does not count yet.
3. One transaction: `hot`, and `copying` for the object, which is a leftover now. Change `Cold`, release the hold, sync.
4. Wait for the queries, delete the receipt, then the object, then the `copying` row.

After a crash before 3 the object counts, and the first round deletes the hot copy. After that the hot file counts.

## 5. When `arc.db`, the files and the objects do not belong together

After a restore, a copy by hand, or the loss of one of them. The listing of the cold store alone cannot tell what is right, so two proofs lie outside `arc.db`:

- **The epoch**, in `tier_state` and in `_arc_tiering/state.json` in the hot store. Before the first switch or removal of a round: write the next number to `arc.db` as *prepared* and sync, write it to the file and sync, then *confirm* it in `arc.db` and sync.
- **The receipt** in the cold store (section 2, step 7).

At the start they are compared. Fine is: the confirmed number equals the file's; or a prepared one, with the file at that number or the one before. Fine is also: no numbers and no file, as before the first move. Everything else, Go Arc's marker `arc.db.cold-metadata-unverified`, and `cold` rows of Go Arc without an epoch mean **check first**: queries of all tables answer 503 until the cold store was listed, also when it cannot be reached. Then, for each data file in it:

| Row | Hot file | Receipt | Then |
|---|---|---|---|
| `cold` | any | any | the row holds, if no hot file of that day is older than the time in the object's name |
| `removing` | any | any | the removal goes on |
| other | yes | any | hot counts |
| other | no | yes | the only copy: write a `cold` row, under the same condition |
| other | no | no | a leftover: it is not used and not deleted, and `status` names it |

- **The condition:** hot files from before a compaction can be back beside its output. Such a table answers 503 until the operator chooses one side with `POST /api/v1/tiering/reconcile`.
- **A `cold` row without an object:** 503 for this table, until the operator gives the file up in the same way.
- Without a receipt nothing proves that rows are missing. So a server that takes over from Go Arc, whose objects have none, only trusts Go Arc's rows.
- **Known limit:** when all of it comes from one older image of the disk, everything agrees. Then the operator has to start the check: `arc.db.cold-metadata-unverified` as an empty file does it.

**One server for each bucket and prefix.** `state.json` and `_arc_tiering/owner.json` in the cold store hold the same random id. `state.json` is in no backup. So a restored or cloned server has none or another: it reads cold files, but moves and deletes nothing there until an operator claims the store. The object `owner.json` missing counts as another id.

**Backup and restore.** No round and no removal runs meanwhile. A backup has `arc.db` and the number of cold files, not the objects. A restore starts only when nothing is `removing`, treats `cold` files as files of their day in its check for double rows, and `replace` takes the cold files of its databases out by section 3. Until the backup unit does this, it refuses both while there are cold rows, as its spec says today.

**Changing to Go Arc:** let this server finish first; `GET /api/v1/tiering/status` then shows no open moves and no leftovers. An object left by an unfinished move could count there.

## 6. Settings and routes

All keys of `tiered_storage.*` with Go Arc's defaults: a move at 02:00 UTC every day, files older than 30 days, 4 at once, 100 in a batch, `scan_timeout` and `migration_timeout` 2 h, history for 90 days. `azure` and `gcs` as backend stop the start until they are ported.

All routes need admin and the license, except for moving back and `status`, which work without one. Route ids 1100-1199.

| Route | |
|---|---|
| `GET /api/v1/tiering/status`, `/files`, `/stats` | state, files (at most 100 without `limit`), numbers and the last 10 moves |
| `POST /api/v1/tiering/migrate` | moves now, or back; `database`, `measurement`, `dry_run`; 409 while a round runs |
| `POST /api/v1/tiering/scan`, `/reconcile` | updates the hot rows; finishes open moves |
| `GET /api/v1/tiering/policies`, `GET`, `PUT`, `DELETE .../{database}`, `GET .../{database}/effective` | age or `hot_only` for one database |

`migrate` answers `kept_hot_copies` as Go Arc does. Here they are still read once.

## 7. What others have to add

| Unit | Needed |
|---|---|
| storage | the S3 layer for `.Cold` with `OutcomeUnknown` and `settle` |
| compaction | keys that `hidden` names for good, fed by `Cold`; a wait for queries only; the refusal of a job by hand |
| query | the cold view in `fixed_files`; S3 names in the file list; a DuckDB secret for the prefix. Without partition pruning, each query of a moved table reads the footer of every cold file |
| lifecycle | section 3 in DELETE, retention, the deletion of a database and the lists of names |
| ingest | the mark of a complete anchor |
| backup | the end of section 5 |

## 8. Order of work

Each step is a PR that changes nothing for a server without cold storage.

1. Tables, policies and their routes, `status`, `files`, `stats`, `scan`.
2. `Cold`, its use in queries and in `hidden`, and 503 for tables that cannot be read. Tested with a second local store as `.Cold`.
3. Epoch, owner, and the check of section 5.
4. Moves, with a process that is killed after each write.
5. Taking out of cold: retention, DELETE, databases. Backup and restore.
6. Moving back.
7. S3 in the server, then `tiered_storage.enabled` no longer stops the start.

Moves (4) wait until the S3 store runs in the server. Step 1 and `dry_run` can come first.

Tests that decide: each line of the tables in sections 2 and 5; a crash model where every commit that was not synced is lost; queries that count rows without a pause while files move; compaction, DELETE, retention and the deletion of a database against a move of the same day; an S3 that loses answers of uploads and deletes; a full disk and a locked `arc.db`.
