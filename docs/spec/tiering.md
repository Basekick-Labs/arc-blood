# Cold storage tiering

**State: plan. Nothing of this is built.** A licensed feature (`tiered_storage`): finished daily files move from the hot store (`storage.*`) to a cold object store, and queries read both.

**The rule:** at every moment, also after a crash or a power cut, each stored row counts exactly once. When the server cannot tell, the query answers 503. It never leaves rows out silently.

Scope: one node, S3. Clusters come later. Azure and GCS need nothing here once `storage.Storage` has them.

## 1. Who decides where a file is

The file name says nothing: a file has the same key in both stores. **The row in `arc.db` decides, and only that row.**

| `tier_files` | `tier_moves` | Meaning | Queries read |
|---|---|---|---|
| none, or `hot` | none | Not moved | hot |
| none, or `hot` | `copying` | A copy may be in cold, whole or not | hot |
| `cold` | `switched` | Cold counts. The hot copy still has to go | cold |
| `cold` | none | Moved | cold |
| none | `removing` | Taken out of cold; the object still has to go | neither |

- `tier_files`, `tier_migrations`, `tier_state` and `tiering_policies` have Go Arc's columns and indexes. `tier_moves` is this server's own table: key, state, size, when.
- Hot rows in `tier_files` are only for the routes. No query asks them; the listing of the hot store is the truth there.
- An object in cold without a `cold` row never counts, and finding one never writes a row, except in section 5.

**Queries do not read SQLite.** `tiering.Cold` holds the cold rows in memory. It is filled before queries may read, and changed after each commit. `view("db/measurement/")` gives the cold files, a number that goes up with each change, and a reason to refuse.

A query fixes its files as it does today, with one more view: views, hot list, views again, and once more if one of them changed. A hot file whose key is in the cold view is left out. So adding a key to `Cold` is the switch, in one step.

## 2. A move

Only files of finished days, `*_daily.parquet` or a DELETE's rewrite of one, older than the policy's age.

1. **Record.** Write `copying`, and sync it. From here on a lost answer from S3 can be settled without a listing.
2. **Copy**, without a hold. Upload the file as a stream. Then ask the cold store for its size: it must be the size that was sent. After `OutcomeUnknown`, call `settle` and look again.
3. **Hold the day**, with a short limit. Busy: leave the files as they are, and come back.
4. **Check** each file under the hold: it is still in the hot store with that size, and neither in `unfinished_files` nor in `hidden`. If not, others have taken it: delete the copy, then the `copying` row.
5. **Switch.** One transaction for the files of the day: `tier_files` = `cold`, `tier_moves` = `switched`. Then sync it (see below).
6. **Show it to queries:** `Cold.add(files)`, then `OpenJobs.hide(files)`, so that compaction, DELETE, retention and backup leave the hot copies alone. Release the hold.
7. **Wait** with `wait_for_readers`. Go on only after `.Free` or `.Late`. Otherwise the files stay `switched`, and the next round tries again.
8. **Look at the object once more**, then delete the hot copies, sync their directories and delete the `switched` rows. If the object is missing or has another size, the hot copy stays, the table is refused, and an error is logged.

**Sync.** `arc.db` uses WAL with `synchronous=NORMAL`: a power cut can take back the last commits. A hot file must never go on the word of such a commit. So after steps 1 and 5 `PRAGMA wal_checkpoint(FULL)` has to succeed. If it is busy, the files stay `switched` until a later one succeeds. To be tested first: that bsqlite syncs there.

**A commit with an unknown outcome** in step 5: both copies are whole and the same. Go on with step 6, but not with 7, until the row can be read. Whatever it says after a crash is right, because nobody changes either copy meanwhile.

### What a crash leaves

| After | On disk | At the next start |
|---|---|---|
| 1 | `copying`, no object or a part of one | hot counts; settled later |
| 2, 3, 4 | `copying`, whole object | hot counts; settled later: moved again, or the copy is deleted |
| 5, not synced | either row, both copies whole | what the row says |
| 5, 6, 7 | `switched`, both copies | cold counts, the hot copy is hidden before queries read; then steps 7 and 8 |
| 8, some deleted | `switched`, cold copy | the same; deleting a file that is gone is a success |

**At the start**, `first` of `compaction.run_background` loads the cold rows and hides the hot copies of `switched` files. It uses no network. Everything else happens in the background.

**`copying` rows of an earlier run**: until they are settled, compaction, retention and DELETE must leave these hot files alone, although queries read them. This needs a new call in `OpenJobs`, `keep(files)`. Without it a compaction could take the file away, and nobody could tell later whether the object is a leftover or the only copy.

## 3. Taking files out of cold

Used by DELETE, retention and the deletion of a database.

1. Hold the prefix. Only files without a `switched` row; the others are for the next run.
2. One transaction: delete the `cold` row, write `removing`. Sync it.
3. `Cold.remove(files)`, release the hold, `wait_for_readers`.
4. Delete the objects, then the `removing` rows. An error: try again in the next round.

| Who | Cold files |
|---|---|
| Query | reads them; a missing object is an error, never skipped |
| `SHOW DATABASES`, `SHOW TABLES`, database routes | names from both tiers |
| DELETE | removes a file when all of its rows match. A file with some matching rows stays: 207 with `cold_files` and `cold_rows_not_deleted`. Cold store unreachable: 207 with `cold_not_examined` |
| Retention | removes a file when its newest row is older than the cutoff |
| Deleting a database | removes all cold files first; `cold_files_deleted` counts them. If one cannot be recorded as `removing`, the database is not deleted, so that nothing comes back with a new one of the same name |
| Compaction | hot files only. Late rows of a moved day become a new hot file |
| Backup | does not copy cold objects. The manifest says so, with their number |

## 4. Without a license, or turned off

- **Moves and routes** need the license. It is checked at the start and before each round. The routes answer as Go Arc's do.
- **Reading does not.** While there are cold rows and `tiered_storage.cold.*` names the store, queries read them, whatever the license or `tiered_storage.enabled` says.
- Cold rows, but no usable cold store in the settings: queries of these tables answer 503 and name the setting. Other tables work.
- A move that has reached `switched` is finished in any case.
- **Retention, DELETE and the deletion of a database** reach moved files as well, by section 3, with or without a license. When the cold store does not answer or is not in the settings, they say so and never report success while cold rows remain: DELETE with 207 and `cold_not_examined`, retention with an error in its run, and the deletion of a database is refused.
- **At the start** the server warns when tiering is on without a license: no more files are moved, and how many are in cold.

**Moving files back (proposal, needs a decision).** Go Arc has no such way: `migrate` takes only hot to cold, and `hot_only` leaves moved files where they are. Here `POST /api/v1/tiering/migrate` with `from_tier` `cold` and `to_tier` `hot` would do it, by admins and without a license, so that nobody depends on one to get their data back. It is a move in the other direction with the same steps:
the state `returning`, the download to a file that a listing does not show, the check of its size, one transaction that deletes the `cold` row, and only then the object. It needs free disk space, so it asks the disk gate first, and the age rule must not move the file away again: the database has to be `hot_only`, or the request is refused.

## 5. When `arc.db` is not the one that made the objects

This happens after a restore, or when the file is lost. The signs: Go Arc's marker `arc.db.cold-metadata-unverified`, which our backup writes too; or no `tier_state` row for this cold store while the store has data files.

Then queries of all tables wait with 503 until the cold store was listed. For each data file in it:

| Row | Hot file with this key | Then |
|---|---|---|
| `cold` | any | nothing to do; the size is compared |
| none or `hot` | yes | hot counts; the object is a leftover, and the next move writes it again |
| none or `hot` | no | the object is the only copy: write a `cold` row |
| `copying` | no | nobody can tell: this table answers 503 until the operator decides |
| `removing` | no | delete the object |

A `cold` row without an object: the table answers 503 and the log names the file, until `POST /api/v1/tiering/reconcile` is told to give it up. At the end the marker is removed and the `tier_state` row is written.

Only one server may write to a bucket and prefix. `tier_state` and an object `_arc_tiering/owner.json` hold the same random id; when they differ, nothing is moved or deleted.

**Changing to Go Arc:** let this server finish first: `GET /api/v1/tiering/status` then shows no open moves. An object left by an unfinished move could count there as well.

## 6. Settings and routes

All keys of `tiered_storage.*` with Go Arc's defaults: a move at 02:00 UTC every day, files older than 30 days, 4 at once, 100 in a batch, `scan_timeout` and `migration_timeout` 2 h, history for 90 days. `azure` and `gcs` as backend stop the start until they are ported.

All routes need admin and the license. Route ids 1100-1199.

| Route | |
|---|---|
| `GET /api/v1/tiering/status`, `/files`, `/stats` | state, files (at most 100 without `limit`), numbers and the last 10 moves |
| `POST /api/v1/tiering/migrate` | moves now; `database`, `measurement`, `dry_run`; 409 while a round runs |
| `POST /api/v1/tiering/scan`, `/reconcile` | updates the hot rows; finishes open moves |
| `GET /api/v1/tiering/policies`, `GET`, `PUT`, `DELETE .../{database}`, `GET .../{database}/effective` | age or `hot_only` for one database |

`migrate` answers `kept_hot_copies` as Go Arc does. Here it counts files that are `switched`: they are read once.

## 7. What others have to add

| Unit | Needed |
|---|---|
| storage | the S3 layer for `.Cold` with `OutcomeUnknown` and `settle` |
| compaction | `OpenJobs.keep(files)`; whether the hold may be released in step 6 |
| query | the cold view in `fixed_files`; S3 names in the file list; a DuckDB secret for the prefix. Without partition pruning, each query of a moved table reads the footer of every cold file |
| lifecycle | cold files in DELETE, retention, database deletion and the lists of names |
| backup | the number of cold files in the manifest; a file that moves during a backup |

## 8. Order of work

Each step is a PR that changes nothing for a server without cold storage.

1. Tables, policies and their routes, `status`, `files`, `stats`, `scan`.
2. `Cold` and its use in queries, with 503 for tables that cannot be read. Tested with a second local store as `.Cold`.
3. Moves and the start, with a process that is killed after each step.
4. Taking out of cold: retention, DELETE, databases.
5. Section 5.
6. S3, then `tiered_storage.enabled` no longer stops the start.

Tests that decide: every line of the crash table with a killed process; queries that count rows without a pause while files move; compaction, DELETE and retention against a move of the same day; an S3 that loses answers; a full disk and a locked `arc.db` in steps 1 and 5.
