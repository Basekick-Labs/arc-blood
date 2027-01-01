# Cold storage tiering

**State: plan. Built are policies, `status`, `files`, `stats` and `scan` (section 6), and the lists of section 1 with `Cold` and `Elsewhere`. The moves, `migrate` and `reconcile` are built and switched off: each file is refused, and nothing makes a list yet. Queries read cold files: with `tiered_storage.cold.enabled` the server opens the cold store for them, and changes nothing in it.** A licensed feature (`tiered_storage`): finished daily files move from the hot store (`storage.*`) to a cold object store, and queries read both.

**The rule:** at every moment, also after a crash or a power cut, each stored row counts exactly once. When the server cannot tell, the query answers 503. It never leaves rows out silently.

Scope: one server, a local hot store, S3 as the cold one. When the hot store is an object store too, tiering stops the start with an error that names `tiered_storage.enabled` and `storage.backend`: a `write` there can take effect after a later one, and the lists of section 1 do not allow that. The lists of a directory that somebody copied to an object store are not used either: queries of all stored tables answer 503, also with tiering off. Azure and GCS need nothing here once `storage.Storage` has them.

## 1. Who decides where a file is

**The table's list decides:** `_arc_tiering/files/{database}/{measurement}.json` in the hot store. It has an entry for each file of the table that is not simply hot:

| Entry for a hot key | Queries read | Left to do |
|---|---|---|
| none | the hot file | |
| `copying` | the hot file | the object may exist, whole or not |
| `cold` | the object, never a hot file | if a hot file with this key exists, delete it |
| `removing` | neither | delete the hot file with this key |

It also has a list `drop`: names of objects that count no more and have to be deleted. No name is in a `copying` or `cold` entry and in `drop`; that of a `removing` one is.

```json
{"version":1,"waits":"why the operator has to decide first","schemas":[{"id":"0f3c…","columns":[{"name":"host","kind":"string"}]}],"files":[{"key":"2026/03/01/x_daily.parquet","tag":"k3v9a2m1","state":"cold","size":123,"rows":10,"newest_us":1772323199000000,"since":1775000000,"schema":"0f3c…","etag":"5d41402abc4b2a76b9719d911017c592-3","refused":"why the last try was refused"}],"drop":["2026/03/01/y_daily-p0q1r2s3.parquet"]}
```

- `key` and `drop` are relative to the table, so a list can name nothing outside of its directory. The object is `{key without .parquet}-{tag}.parquet`, and with an empty `tag` it has the name of the key.
- `schemas` has the columns of the files with their types, each set once and in the order of the file (of two spellings of a name the first counts); `schema` says which one is that of a file. Its `id` is made from the columns (32 hex digits of a SHA-256), so equal sets have equal ids. So no write has to ask the cold store what type a column has. The types are texts of `pkg/ingest`, and nothing here interprets them. A file without `schema` has unknown types, and one with an empty set has no column but `time`. A file whose footer cannot be read is not moved. At the start the lists are read once for the types alone, without writing (`Cold.peek`), before the rows of the log are stored again: until the lists are open, which a compaction job of an earlier server can hold up, only queries wait.
- `etag` is the version of the object that the upload has made, without quotes. `cold` entries have it, and `removing` ones that were `cold` before. One from a list written before this field was known has none. A build from before refuses a list with it, so its queries of that table answer 503.
- `waits`, `schemas`, `rows`, `newest_us`, `schema`, `etag` and `refused` can be missing. `newest_us` is the time of the newest row in microseconds, also before 1970. `since` is in Unix seconds.
- It is read strictly. Another version, an unknown field or state, a field, key or object that is there twice, a name that is no data file or that DuckDB would read as a pattern, more than 64 MiB: the list cannot be read. It is never taken for a shorter or empty one, and the server never writes one that it would not read.
- A list without entries, `drop` and `waits` is removed, after it was written once more with nothing in it: so a removal that a power cut takes back does no harm. A server that never moved a file writes nothing.

**Each upload gets an object name that is used only once:** the hot key with random letters before `.parquet`. The entry keeps it. So a delete that takes effect late can only hit a name that this server does not count any more. Section 5 has the same for copies of this server. Only for files that Go Arc moved is the name the same as the key.

With each entry: size, and since when. `rows` and `newest_us` come from the end of the file when it is moved, so retention need not ask the cold store for them. A file whose end cannot be read is not moved.

**One rule carries the rest: a hot file whose key is `cold` or `removing` never counts**, wherever it comes from. Queries leave it out, and so does everybody else who lists hot files to rewrite, delete or copy them. An object that no `cold` entry names never counts either.

**Why not in `arc.db`:** the list belongs to the files. Who copies, restores or loses the data directory does the same to the list, so the two always tell of the same moment. A name always means the same bytes, in both stores: a file is never changed, only replaced by one with another name. So what DuckDB remembers of an object stays right. An old or lost `arc.db` cannot make rows count twice or vanish. It is also how `arc compact` by hand knows.

- **Changing a list** is one `Storage.write`: a new file, synced, renamed, and the directory synced. So a change is there as a whole or not at all, for all files of the table together.
- **One lock for the changes of all lists.** Whoever changes an entry has the hold of the files first, also for recording `copying`, and then takes the lock and names the whole entry that it expects, with its tag. If the entry is another one, nothing is changed; a change that is there already succeeds. `Cold` changes inside the lock, and only after the write.
- **A change with an unknown outcome** (the last sync failed) makes the table *undecided*. Queries go on with what they read before, and nobody deletes a file of the table. The first who wants to change the list, and a look every 5 seconds, end it with one more write: a switch and a move back are tried again, a removal is taken back to `cold`. Until that has succeeded, a DELETE answers that it is unclear and can still happen. When the store failed before anything changed, the old list still stands byte by byte, and the change is only refused.
- **At the start every list is written anew** before queries may read. After a kill a list can be visible and still be lost in a power cut, and nothing may be deleted on its word. A sync alone proves nothing when an earlier one has failed; only on a full disk it has to do. If this fails, the whole table waits as with a list that cannot be read, and nothing in its `drop` is deleted. This takes a few syncs per list, so with thousands of lists the start takes longer, and queries wait for it.
- **A list that disappears** while the server runs, or whose name is a link that leads nowhere, is not an empty one: its table answers 503 until it is back. Without cold files, start the server again without it.
- **When nobody can tell which tables have a list**, because the directory cannot be read or a link stands where a directory can be (`_arc_tiering` and `files` included), queries of all stored tables answer 503 until it is put right. The answer has no path and no name of another table; the log has. A file with another name is only reported.
- **Before a hot file with a `copying` entry is removed**, by compaction, DELETE or retention, the entry goes away and its object into `drop`. From then on the other unit's own rules decide about the hot file, as without tiering. So `copying` without a hot file never happens by itself. If it is found, the object may be the only copy: the table answers 503 until the operator decides.
- **`arc compact` by hand** refuses a table that has a list, whatever it says: the server compacts it.
- **A list that cannot be read:** queries of this table answer 503, and nobody changes its files. Other tables work, and so do writes to this one, except that they get a 503 when the table has no complete `_schema/` file to tell the types of its columns. The server looks again every 5 seconds, so a repaired list needs no restart.
- `tier_files` in `arc.db`, with Go Arc's columns, is a copy for the routes and for Go Arc. Nothing here decides by it. It may lag: each change goes to the list first and then to the copy, so right after a removal the routes can show a file for a moment that is gone. At the start it is made anew from the lists, after the comparison in section 5.

**Queries do not read the lists.** `tiering.Cold` holds them in memory, as a map by table. It is filled before queries may read. `view("db/measurement/")` gives the files, a number that goes up with each change, and a reason to refuse. It reaches everybody through `compaction.OpenJobs.view`: `elsewhere` has the cold files and the hot ones that never count, and `changes` counts both. A query fixes its files in a loop until nothing changed: the view, the hot list, the view again. A file in the view has key, object name, size, number of rows and the time of its newest row. `names()` gives the tables with cold files or with a list that cannot be used, or says that nobody can tell. The query adds the cold files before it decides that a table is empty.
So one change of `Cold` is the switch, in one step.

**Queries and a DELETE read cold files, and nothing else does.** With `elsewhere` the view also has `refuse`. A query passes over that, a backup, which leaves these files out, and a DELETE, which takes cold files out as a whole by section 3. The scan does not look at `elsewhere`, so it refuses such a table and never takes its hot files for all. That also holds for whoever asks about a whole database or everything. Retention takes old cold files out by what the lists say. The deletion of a database takes its cold files along. Each of them gets its own step in section 8.

What a query does with `.Cold`:

- A table whose directory also holds another one (`spoke.db` above `spoke/db/m`) answers 503 when that one has files in cold storage, removed files whose local copies are not cleaned up yet, or a list that cannot be used.
- It chooses cold files by the times of the statement as hot ones, by the key that the file had.
- Without a cold store in the server, a table with `cold` entries answers 503. One with only `removing` entries needs none.
- A cold file that is missing makes the query start again with a new view, three starts in all. After that it is a 503. Any other failure of the store is a 503 at once, with the HTTP status if there was one. The answer names no file, bucket or host; the log has one line for each such query, with DuckDB's first line, which names them. Whoever may read the table can still see the places of its files in good answers, hot and cold, as DuckDB's column `filename` and in `EXPLAIN ANALYZE`, as in Go Arc. Keys of the store are in neither. It is never an answer without the rows.
- A hot directory that is a link, or only has files with names that are not allowed, is an error as without cold files: the cold ones alone are not the table.
- A cold file that is damaged is a 500, as a damaged hot file is.
- SHOW DATABASES and SHOW TABLES list what is only in cold, for whoever may read it. While nobody can tell which tables that are, they answer 503. As in Go Arc, `file_count` and `total_size_mb` are those of the hot store.

**The other units** learn of it through one service, which `pkg/compaction` declares and this unit provides, so that compaction does not depend on tiering:

- `Elsewhere.keys(prefix)`: hot files that never count, and undecided ones. `OpenJobs.hidden(prefix)` adds them to its own. Compaction and retention ask that. DELETE asks `blocked`, and the deletion of a database asks that and the lists themselves. Section 7 says what is still missing before files are moved. `OpenJobs.view` does not count undecided files among them: queries still read those.
- `Elsewhere.blocked(prefix)`: why nobody may change files under it now, be it a day, a table or a database. `OpenJobs.hidden(prefix)` fails with that reason, except for the empty prefix.
- `Elsewhere.before_delete(files)`: called under the hold, right before hot files are deleted. It takes `copying` entries away, puts their objects into `drop`, and returns when that is on the disk. When it fails, also because the table is blocked, nothing is deleted. Compaction calls it at the end of a job and in recovery; `replace_file` leaves the old file to recovery. Retention, a DELETE of whole files and the deletion of a database call it as well. A move takes no file that an unfinished job names (`OpenJobs.may_name`).

**One slot** for everything that uploads or deletes objects: rounds, `reconcile`, removals. A round keeps it to its end, and reads the policies again before each batch. A `migrate` while another one runs gets 409.

## 2. A move

Only files of finished days, `*_daily.parquet` or a DELETE's rewrite of one, older than the policy's age.

1. **Record** `copying` with a new object name and the types of the columns, for the files of one day, with their hold. A file that is not as the last scan saw it, or that an unfinished job may name, is left out. A table that the Iceberg export publishes is not moved: its versions name the hot files, and the export cannot name cold ones yet. Go Arc can do that.
2. **Copy**, without a hold, as a stream, and only while this server has the store (section 5). The answer to the upload says the ETag of the new object. When that answer gets lost, a look at the object says it, if the object has the random mark of this upload. Who copies an object in its place can keep that mark, so this can be the ETag of such a copy. Then a second look has to show the recorded size and the same ETag. Any other outcome is a failure: the object goes into `drop`, and the next try uploads it under another name. A store that says no ETag ends the round with an error, because every file would be uploaded again and again. With another ETag at the second look the table is paused, as in step 7.
3. **Hold the day**, with a short limit. Busy: come back later. Before the first switch the token is renewed (section 5), because the copies can have taken hours. After a stop it goes on with switches for 3 seconds at most, so that good copies need not be made again.
4. **Check** under the hold: the file is still in the hot store with that size, and neither in `unfinished_files` nor in `hidden`. If not, take the entry away, put the object into `drop`, and release the hold.
5. **Switch:** `copying` to `cold` in the list. Then change `Cold`, and release the hold. After each batch, copy the changed lists to the cold store, for the case that this data directory is lost. These copies have fixed names, and a server that has lost the store must not write over those of the new owner:
   - Read the version of the copy, then renew the token (section 5), then write on the condition of that version.
   - Each copy begins with a line of random text, and the list follows. Equal contents would have equal versions.
   - A new owner writes the copies of all its tables, and an empty one for each table that it does not have, before it deletes its first hot copy. An earlier write of the server before it comes to nothing then.
   - A copy is never deleted, only written empty. That of a list that cannot be read stays as it is: it can be all that is left.
   - It has to fit into 8 MiB, which is the most that can be read with a version. So a table whose list would pass 4 MiB gets no more moves, and the log says so: that is about 15,000 files. Taking files out makes a list longer for a while.
   - When the copy of one table cannot be written, its hot copies stay, and the other tables go on. The same holds for a table that became undecided meanwhile.
   - A list that has not changed since its last copy is not copied again.
6. **Wait** for the queries that began before. Not for the write-ahead log: no flush writes a daily file.
7. Only when the list is copied, and with a permission of section 5 that began after that: **look** at the object once more, then delete the hot copy and sync its directory. Size and ETag have to be those in the list. If the object is missing, has another size or another ETag, and the hot copy is there with the recorded size, the hot copy stays and counts again: take the entry away and put the object into `drop` with one write, under the hold, then change `Cold`. If the hot copy is gone too, the entry stays, and the table answers 503.

   - That the hot copy counts again deletes nothing, so it needs no permission. To delete it does, and the permission has to hold when the answer of the look arrives. If it does not, a new one is asked for, and then the look is repeated. What somebody does to the object in the moment between the look and the deletion, nobody can see.
   - An entry without an ETag is compared by size alone, and the log says for how many files. When the list has an ETag and the store does not say one, the hot copy and the entry stay, and the log says so.
   - Another ETag means that somebody has written the object again, for example to change its encryption. The file moves again, but not before a day is over: until then, or until `reconcile`, no file of this table moves. `status` lists the table in `cold_files.paused_tables`, and `migrate` counts its files as `paused` and not as candidates. A restart ends that too. Everything else goes on: deletes, retention and the clean-up. When the entry cannot be taken back, because others work with the files of the day, nothing is paused and it is tried again.
   - After the hot copy is gone nobody compares ETags any more: queries and the search for lost files go by size, so an object that was written again with the same content, or brought back from a copy, is right.
   - Nothing is read back. A store that keeps the ETag and loses or changes bytes on its own disks is not noticed: that they stay is the store's promise.

| Crash after | On disk | At the next start |
|---|---|---|
| 1 to 4 | hot, perhaps an object, `copying` | hot counts. The next round puts the object into `drop`, and a new move takes a new name |
| 5, 6 | both, `cold` | cold counts, the hot copy never does; the first round goes on with 7 |
| 7, in part | `cold`, some hot copies | the same |
| a compaction of the file, after `before_delete` | the output, the old file, no entry | as without tiering, also when the output is damaged |

**At the start**, `first` of `compaction.run_background` loads the lists. It uses no network. Leftovers of a crash are cleaned up by the first round, also without a license and whatever `tier_stays` says.

**Deleting objects:** for each name a round waits for the queries that began before it came into `drop`; after a start there are none. Then it deletes the object, with a permission of section 5 that began when the name was in `drop` already, and takes a name out when the store has confirmed it. An unclear delete stays in the list and is sent again. After a restart, and after `OutcomeUnknown`, `settle` comes before the first look at an object.

## 3. Taking files out of cold

Used by DELETE, retention and the deletion of a database. It works for each `cold` file, also while a hot copy is left. An undecided file is settled first; if that fails, it is reported as not done.

The removal of the hot copy can be lost in a power cut as long as it was not synced, and a round that finds no hot copy does not know that. So whoever takes an entry away calls `sync_removed` for the hot file first, also when there is none.

1. Under the hold, with one write: the objects into `drop`, and the entries to `removing`, also when no hot copy is left: step 2 finds that out, and makes its removal durable. Then change `Cold`. Now it is done, and success may be reported.
2. In the background: when the queries of that moment are over, delete the hot copy, make its removal durable (`Storage.sync_removed`), and take the `removing` entry away last. That needs no cold store, so rows that somebody deleted do not stay on the server's own disk while the store is down. The object goes when the store answers and belongs to this server.

For the units this is one call for each table, `remove_cold(hold, table, cold, hot)`, with the answers done, unclear and failed. `cold` are files to take out; `hot` are hot files that the caller deletes right after it, and for them it does what `before_delete` does. All of it is one write, so all or none. After a kill at any point it can be repeated: a file without a `cold` entry counts as done, unless there is a hot file with its key. Then its object was found missing and the hot copy counts again (step 7 of a move), so the answer is failed, and the caller looks again. When the write has an unknown outcome, the answer is unclear, and the files count again once the list is settled. It asks neither the cold store nor the license.

The background looks twice a second whether an object is in `drop`, or a `removing` entry in a list, and begins step 2 then. After a try that failed it waits 30 seconds, and up to 15 minutes when that goes on, for local copies and for objects separately. The deletion of a database deletes the local copies itself, right after the entries are `removing`, so that they are gone with its answer; the background then finds none. So a removed file does not wait for the next round. `cold_files.to_remove` in `status` and the metric `arc_tiering_cold_objects_to_remove` say how many objects are still to be deleted.

While this server needs the cold store and does not have it, `status` has `cold_store` with `"writable":false` and the `reason`: another server has it, it has data that this server does not know, it does not answer, or the 15 minutes after a start are not over. When a claim settles it, `claim` says what to check first and names the request; without a license it is absent, because `reconcile` needs one. The field is absent when all is well, before the first answer of the store, and when this server has no reason to change it. It is as old as the last renewal: up to 5 minutes after one that succeeded, and 30 seconds after one that failed, plus the time that the store takes to answer. For the 15 minutes after a claim it is absent too: files move then, and only the deletion of objects waits.

| Who | Cold files |
|---|---|
| Query | reads them; a missing object is an error, never skipped. While DuckDB has it in memory its rows are still there: [query.md](query.md) |
| `SHOW DATABASES`, `SHOW TABLES`, database routes | names, numbers and sizes from both, each file once. The names are known also when a list cannot be read, from the name of its file |
| DELETE | done. It fixes its files as a query does. A file whose rows all match is removed. One with some matching rows stays: 207 with `cold_files` and `cold_rows_not_deleted`, and the text says that a retry does not help. Cold store unreachable: the hot rows are deleted, and 207 with `cold_not_examined`. Unclear: 207, repeat the DELETE. `max_rows_per_delete` counts cold rows too, so everything is counted before the first change. A dry run gives the same numbers; that some rows of a file stay is no failure there. Whether all rows match is decided by the footer of the file, and the list must not say another number: what goes cannot come back |
| Retention | done. Also tables that are only in cold; takes out a file whose newest row, as the list recorded it at the move, is older than the cutoff. A move records it unless the end of the file does not say it for certain, as with a part that has only null times. A file without it stays for good, is counted in `cold_files_skipped`, and the run ends as `completed_with_errors`: the store is never asked |
| Deleting a database | done. Exists also when it is only in cold. All its entries leave `cold` first, table by table, also when the cold store cannot be reached; the objects go later. If an entry cannot be changed, the answer says so and the database stays. `cold_files_deleted` counts them. The lists stay until the objects are gone, and a new database of the same name goes on with them |
| Compaction | hot files that count. Late rows of a moved day become a new hot file |
| Column types (`_schema`) | an anchor is complete only when the cold files were read too |

## 4. Without a license, or turned off

- **Moves and routes** need the license. It is checked at the start and before each round. The routes answer as Go Arc's do.
- **Reading does not.** While there are cold rows and `tiered_storage.cold.*` names the store, queries read them, whatever the license or `tiered_storage.enabled` says.
- Cold rows, but no usable cold store in the settings: queries of these tables answer 503 and name the setting. Other tables work.
- **The store never decides whether the server starts.** `tiered_storage.cold.enabled` opens it, for a local hot store. One that does not answer is a warning in the log, from a look that the start does not wait for, and the first query after it is back works. Without keys from their source after 5 seconds it starts too; queries of cold files fail until the keys come, which Arc asks for after 30 seconds and then at least every minute, and the log says both.
- Settings of the store that cannot work stop the start while `tiered_storage.enabled` is on. While it is off, where Go Arc does not look at them, they are a warning, and the server starts without the store.
- Without `httpfs`, or with a proxy in the environment that only DuckDB would use, it is the same: no start with tiering on, no cold store with it off.
- Reading needs `s3:GetObject`. With `s3:ListBucket` as well, the store can say that a file is missing instead of refusing. Give a bucket that others use too a prefix: without one, DuckDB may open all of it, and only the check of the SQL keeps clients from the rest.
- `s3_ca_cert_file` is for this store alone, and an error together with plain HTTP **[diff]**. `/health` and `/ready` tell about the hot store only. `status` has `enabled` of the cold tier as true when the store is open.
- A move that was switched is finished in any case, and so is a removal.
- **Retention, DELETE and the deletion of a database** reach moved files as well, by section 3, with or without a license. None reports success while cold rows remain that it should have removed: DELETE answers 207 with `cold_not_examined` when it cannot read them, and retention ends its run with an error.
- **At the start** the server warns when tiering is on without a license: no more files are moved, and how many are in cold.

**Moving files back: not built, and not planned for now.** `migrate` takes only hot to cold, as in Go Arc, and `hot_only` leaves moved files where they are. So whoever turns tiering off keeps the settings of the cold store for as long as files are there. The rest of this section is a design that nothing in the server does.

`POST /api/v1/tiering/migrate` with `"from_tier":"cold"` and `"to_tier":"hot"` would do it, for all, one database or one measurement, by admins and without a license. It would be done when `GET /api/v1/tiering/status` shows no cold files, no open moves and no leftovers.

- **Room first.** The sizes of all files of the request, and what the disk gate keeps free, must fit on the disk. Otherwise nothing is moved, and the answer is 507 with the bytes needed, free and missing (not the gate's 503, since waiting does not help). This is checked also while `wal.disk_pressure_enabled` is off. The gate is asked again before each file, since others write too; if it refuses then, the answer says how many files were moved and how many bytes are missing.
- **They stay.** The request writes a row to `tier_stays` for what it named: everything, the database or the measurement. Automatic rounds move nothing of that any more, new files included. A mark on single files would not do: compaction makes new files of them. It is written before the first file is moved.
- The nearest mark wins: `tier_stays` can also say *moves* for a database or measurement inside a wider mark.
- **It ends** when an admin moves that database or measurement, or something that contains it, to cold by hand (`migrate` from hot to cold), or sets or deletes the policy of the database. `status` and the effective policy show it.

One file, in the slot:

1. Download to a file that no listing shows, check its size, sync it.
2. Hold the day. If the entry is still `cold`, put the file in place and sync the directory. It does not count yet. Otherwise throw it away.
3. Still under the hold, with one write: the entry away and the object into `drop`. Then change `Cold`, and release the hold. With an unknown outcome the file is undecided.
4. Wait for the queries, then delete the object.

A crash before 3: the object counts, and the hot copy is deleted later. After 3: the hot file counts. The mark in `tier_stays` is written after the check for room and before the first file; if that fails, nothing is moved.

## 5. Restores, copies and clones

**An older data directory**, put back as a whole, counts each row once without any check, because its lists are as old as its files. (One from before the first start with a cold store has no `state.json`, see below.)

| Then | Since then | Now |
|---|---|---|
| hot | moved | the hot file is back and counts. No list names the object |
| hot | compacted, and the output moved | the old files count, the output does not |
| `cold` | still there | counts |
| `cold` | deleted, or moved back | the object is missing. A query whose object is gone starts again with new views, twice at most, since the file can have been taken out meanwhile. If it stays missing: 503 for this table; the log names the one that a query met first. Retention takes the file out once it is old enough, and so does the deletion of the database. `POST /api/v1/tiering/reconcile` names such files, and the operator can give them up there: see "Lost files" in section 5 |

An older or lost **`arc.db`** changes nothing about the files. Policies are then the old ones; the routes' copy is written anew.

**While the operator has to decide**, for one table or for all, it is as with a list that cannot be read: queries answer 503, and compaction, retention, DELETE, the deletion of a database, moves and backup leave the files alone. Writes go on.

**Who may change the store** (`pkg/tiering/owner.blood`; built, and used once files can move). Two servers must not change one store, because each would delete objects that the other one still counts. The owner has a random token in `_arc_tiering/owner.json`, and **renews** it every 5 minutes, from beginning to beginning, also when it has nothing to do, 30 seconds after a failure, and before each batch of deletes:

1. It writes the new token to `next` in `_arc_tiering/state.json` in the hot store, and syncs that.
2. It writes the token to `owner.json` in the cold store, on the condition that this is still the version that it has read.
3. It writes the token as `token` to `state.json`, and `next` is empty again.

A server may do that when the token in the store is its `token` or one of `next`. From this follow three rules:

- **Deletes.** A renewal gives a permission to delete what the lists allowed when it began: hot copies of files that were `cold` in a durable list, and objects that were in `drop`. So each data directory that can still take the store has that list. No clock is needed for this.
- **The permission ends** 5 minutes after the renewal began, by whichever clock went further: one can stand still while the machine sleeps, the other one can be set. In a VM that was paused both can stand still, until its time is set again. It is asked before each single delete. A delete is given up after 190 seconds at most, with its three tries (not so one of many objects at once, which is not used here), so about 8 minutes after the renewal began. What a store does still later with a request that was given up is not limited.
- **A start with its own token in the store watches** it for 15 minutes, by whichever clock went less far, and goes on only if nobody has renewed the token. The time begins again when the store does not answer: nobody could renew it then, and a clone must not win because of an outage. Queries, writes and the start itself do not wait, only the first move and the first delete. An empty store is taken at once.

| Then | |
|---|---|
| killed at any step, or an answer was lost | the next start knows the token, also one that arrives late. What was given up before names an older version, so it comes to nothing once the token is renewed |
| **a clone while the original runs** | the clone sees a new token within its 15 minutes, and is refused: it neither uploads nor deletes, hot copies in step 7 included, and does not move back, until an operator claims the store. It still reads its cold files |
| a clone, or an old copy that was put back, and nobody else runs | it takes the store if its token is the last one, and goes on from there. If not, it is refused |
| the original and its clone start at about the same time, or the original is started again while the clone watches | the first one that has watched for 15 minutes gets the store, and the other one is refused: nothing tells them apart |
| the original is off, paused, cut off from the store, or cannot write to its own data directory, for 15 minutes while its clone runs; or a VM was copied with its memory | **one of the two gets the store without an operator, and the other one is refused.** What the winner deletes or moves back is missing in the cold files of the other one, which then answers 503 for these tables |
| the store has no owner, but this server had it | another bucket or prefix, or somebody has emptied it: the operator decides |
| the store ignores conditions on a write | nothing is moved. It is tried out once in each process, before the first 1, with small objects under `_arc_tiering/probe/`; those that a kill has left are deleted after an hour. A store that looks first and writes later is not found out |
| `owner.json` is damaged, or of a newer Arc | refused. A claim replaces a damaged one, never a newer one |

**A claim** is the operator's word that the store belongs to this server and that the other one is **off**, not only paused: a paused one can still send a delete when it goes on. It takes a new token, fails if the owner changes at the same moment, and gives no permission to delete for 15 minutes, in which the other one finds out. One that had no answer can still take effect later, also when the operator has given up. If its answer was lost, that time begins with the next renewal. An old copy can count objects that are gone: the route reports them, and their tables answer 503.

A second server on the same data directory waits until the first one has ended ([storage.md](storage.md#one-server-for-each-directory)). A store that had data at the first look counts as full until the server is started again. A damaged `state.json` cannot be claimed: move it away, and the store is one with data and an owner. The hardware is not asked: it changes with a container and stays the same in a copied VM. `owner.json` is never deleted. In a bucket that keeps old versions it leaves about 300 a day, so a rule that removes old versions helps. When the renewal fails again and again, the log says so as an error. The steps were tried out in every order with a model of one file, each time within limits: two directories with two starts and two faults, or three starts and one fault; three directories with three starts; one directory with four starts and three faults; four to six renewals. No row was lost without a claim, except in the cases that the table names. Without the rule for deletes, or without the watch, it finds the loss. The times are not part of the model.

**An object that no list names is never deleted by itself.** It can be one that was moved after the lists were saved. Nothing reports such objects yet.

**Restores.** A restore of data is refused while this server has any list. Today `_arc_tiering/` is in no backup, and no restore writes there, so the lists always fit their token. Whoever puts files back with other tools takes the whole data directory, or nothing of `_arc_tiering/`: older lists beside a newer `state.json` cannot be noticed, and rows that were moved since would be missing in answers. Nothing of them is deleted.

**Go Arc and this server must not both use one cold store**, not even one after the other without the steps below. Go Arc does not know `owner.json`, and each would take files of the other one for its own. It does not trip over it: it leaves out folders that begin with `_`, and everything that is no `.parquet`.

**The data directory is lost** and the bucket is not. The first start with a cold store in the settings notes the time in `state.json`, whether the store answers or not. An empty store is taken. One with an owner or with data waits for the operator. Today there is only the claim (`reconcile` with `claim_cold_store`), which **ignores** what is there: its rows are in no answer, and the server writes its own lists over the copies. So copy `_arc_tiering/files/` of the bucket before. **Not built:** to **take over** the lists in the cold store instead. That would come before the claim, which fills both: taking over is possible while `token` and `next` are empty and all hot files are newer than that time: a server that has had the store has lists of its own, and so has one whose lists came from a backup: there, taking over would be refused. Afterwards each table with objects that no list names waits for a decision of its own.

**Taking over from Go Arc: not built.** The start refuses a data directory whose files Go Arc has moved. This is the plan: Go Arc's tiering makes the index `idx_tier_migrations_started_normalized` on an expression, and Blood's SQLite does not write to a database with one. The start stops and names the command that removes it; Go Arc makes it again. Then, at each start, before the routes' copy is written, `tier_files` is compared with the lists, because Go Arc can have run in between.

| Found | Then |
|---|---|
| a `cold` row, no entry, no hot file; or a `cold` row and a hot file, no entry | when `token` and `next` in `state.json` are empty, so before this server had the store for the first time: a `cold` entry, if the listing has the object. Never for a name in `drop`: such a row only means that `arc.db` is older than the list, and it is removed. Otherwise the operator decides |
| a `hot` row and only the object | the operator decides |
| an object without a row or entry, seen before this server had the store; or Go Arc's marker `arc.db.cold-metadata-unverified` | the operator decides |

A newer `arc.db` beside an older data directory can ask for a decision that is not needed.

A store that Go Arc has used is never empty, so the operator claims it, after the comparison above.

**Changing to Go Arc:** Go Arc can take over the directory after a clean stop, when `status` showed no open moves, no leftovers and no table that waits for a decision; the copy in `arc.db` is then up to date, with the object's name as the path of a `cold` row. After a kill, start this server once more and stop it cleanly. Tried once by hand: Go Arc read all rows, and moved files of its own. After that this server refuses the directory.

**Backup and restore.** A backup asks under its hold of everything, without the network, whether a table is undecided (`blocked`), and fails then: it would have neither copy. The look every 5 seconds ends that, so the next try can succeed. Then it takes `not_hot` and the number of `files` from the view of each table, and links the data files without the former. It does not contain the cold files nor, today, the lists, and says so: `cold_files_excluded` counts them, also those with a hot copy left. Moves and removals can go on afterwards. An object that is deleted later is missing for that backup.

A restore is refused in every mode when there is any list, also one that only has hot files left to delete, and asks that once more while it has the hold of everything, right before the exchange. It needs no pause of this unit: a move writes its entry under the lock of the day before it does anything else, so under that hold none begins, and one that had begun has a list. Hot files are deleted without a lock, but only those that a list names.

**Objects that no list names** come from an older data directory or a clone, and can belong to another server. **Not built yet:** `status` counts them after a `scan`, and `reconcile` deletes them only when the operator asks for that.

**Lists in a backup** (`pkg/tiering/list_copies.blood`; the backup and the restore do not use it yet). They close the gap below for a server that has lost its data directory.

- The backup takes each list under the same hold of everything under which it chooses the hot files, and `arc.db` after them. So the entries and the hot files tell of one moment; the rows in `arc.db` can lag and nothing decides by them. An empty list is taken along and comes back too: `arc.db` can still have cold rows of its table, and with such rows but no list the server does not start. Entries that are `copying` stay out, because their hot files count and are in the backup. `removing` entries and `drop` stay in, or nothing would name these objects again. The cold files themselves are in no backup: protect the bucket.
- Lists, hot files and `arc.db` come back from the same backup. The copies of the lists in the cold store are newer and not used: with files that were compacted since, rows would count twice. After the claim the server writes its own lists over them, and empty ones for tables that it does not know. So whoever still needs them copies them before the claim.
- Only into a data directory without any list and without a token (`refuse_lists`): beside them, an old `drop` could be worked off at once. And only when no table of these lists has a hot file left that is neither in the backup nor removed by the restore (`hot_files_of`): its rows could count twice. The databases of all lists are closed meanwhile, also those without a hot file. Afterwards the server reads the cold files and changes nothing in the store until the operator claims it.
- Before anything is changed, each file of the lists is looked for in the cold store, by listing its tables (`missing_files`), which needs `s3:ListBucket`. A store that does not answer, or a file that is not there with its size, refuses the restore. The operator can give the missing files up; then their entries are left out, and nothing in the bucket is deleted for it, also not an object that may have the same rows under another name.
- **Missing need not mean lost.** An object that is found missing or damaged right before its hot copy is deleted makes the hot copy count again, and the next move stores it under another name. So the refusal names objects that have the same key with another tag, and giving up the file would leave those rows out.
- What has changed in the store since the backup: a file that was moved since is in the backup as a hot file and counts once, and its object is named by no list. A file that was deleted since is missing, and looks like a lost one.

**Lost files** (`pkg/tiering/lost.blood`). A file whose object is gone from the cold store, or has another size, makes each query that needs it a 503. Queries that have its parts in memory still answer until the server starts again ([query.md](query.md), section 8.1); `find_lost_files` asks the store and names it at once. Nothing takes it out of its list by itself, but retention and the deletion of its database. Two requests to `POST /api/v1/tiering/reconcile` are for it. Both need admin and the license, and wait for no round.

1. `{"find_lost_files":true}`, also with `"table":"db/m"` and `"after":"<file>"`, lists each table in the cold store, compares, and changes nothing. The answer has bucket and prefix (`cold_store`), and for each table with losses how many files it has there, how many are lost, with how many rows, and up to 1,000 of them in all: `file`, `object`, `size`, `rows`, `newest`, `why`, and `beside`, objects of the same file under other names. One with `same_size` has the rows: copied in the bucket to the name in `object`, it ends the loss. A table that cannot be looked at has an `error`, and the status is then `completed_with_errors`. After 5 minutes it begins with no other table, and names those that it did not get to.
2. `{"give_up_files":["db/m/2025/01/02/x_daily.parquet"],"cold_store":"s3://bucket/prefix/"}`, at most 1,000 by their exact names, takes them out of their lists. `cold_store` has to be as the first answer shows it, or it is a 400: with the wrong bucket every file looks lost, and with an older copy of the bucket many do. Then the queries answer without their rows. What is not given up is in `kept`, with the reason.

A file is given up only when all of this holds:

- The store is this server's, asked just now, and not claimed less than 15 minutes ago. After a start the server first watches the store for 15 minutes, and answers 503 until then.
- Nobody has an open upload to the name of its object: it can be the operator who brings it back. This is asked first. A plain copy cannot be seen before it is done.
- HEAD finds no object of the right size. When it finds none at all, a GET fails with the store's own `NoSuchKey`: a proxy can answer 404 as well. Any other failure keeps the file.
- There is no hot file with this name, and that is durable. One of the right size counts again after the next clean-up.

It asks for 20 files at a time and then changes the list, so that little time passes in between. Afterwards it looks once more, and names objects that came back at the last moment in `came_back`. An object in an archive class is there for HEAD, and queries fail all the same: that is not a lost file, and no rule of the bucket may do that.

First a record goes to `_arc_tiering/given_up/<table>/` in the data directory: a list with the entries of these files and their columns. Then one write changes the list. A record therefore tells what was asked for, and says so; the list tells what holds. After a change with an unknown outcome there can be two records of a file. Nothing reads the records, and nothing removes them. No object is deleted for it, also not one of another size, and the names of other objects of the file leave `drop`. An object that is brought back afterwards is named by no list, and its rows stay out.

**An object in `drop` can be the last copy of a lost file:** when an upload was given up or an object was found damaged, the next move uses another name. So while the object of a `cold` entry is missing, has another size or another ETag than the list says, or cannot be asked for, step 2 of a removal leaves the other objects of this file alone. `status` counts them in `cold_files.kept_for_lost_files`, and they are also in `to_remove`, which stays above 0 until the file is given up, or until the next round or `reconcile` after it is back. With another ETag and the right size the file is not lost: `find_lost_files` does not name it and `give_up_files` refuses it. Then the other objects stay until the file itself leaves cold storage, and only their space is wasted. They do not delay other deletions.

**Known gap: no restore on a server that has moved files.** Go Arc can do that. Until this port can, there is one way: restore into a new, empty data directory without a cold store in the settings, and copy from there what is needed with `/api/v1/query` and the write routes. The rows of the cold files are not in it. Backups do not contain cold files: protect the bucket itself, with versioning or a copy.

**Known limits:** single files or directories put back by hand; a copy of the data directory that was made while the server ran.

**A removal while the cold store is down** is not in the store's own copy of the list until the store answers again. When the data directory is lost before that, this copy still names the files as `cold`, and whoever takes the lists over from the store gets their rows back.

## 6. Settings and routes

All keys of `tiered_storage.*` with Go Arc's defaults: a move at 02:00 UTC every day, files older than 30 days, 4 at once, 100 in a batch, `scan_timeout` and `migration_timeout` 2 h, history for 90 days. `azure` and `gcs` as `tiered_storage.cold.backend` stop the start until they are ported.

All routes need admin and the license. `status` works without one once files move; until then it answers 403 as well. Route ids 1200-1299.

| Route | |
|---|---|
| `GET /api/v1/tiering/status`, `/files`, `/stats` | state, files (at most 100 without `limit`), numbers and the last 10 moves |
| `POST /api/v1/tiering/migrate` | moves now; `database`, `measurement`, `dry_run`; 409 while a round runs |
| `POST /api/v1/tiering/scan`, `/reconcile` | updates the hot rows; finishes open moves |
| `GET /api/v1/tiering/policies`, `GET`, `PUT`, `DELETE .../{database}`, `GET .../{database}/effective` | age or `hot_only` for one database |

`migrate` answers `kept_hot_copies` as Go Arc does. Here they are still read once.

### Policies (built)

Table `tiering_policies` in `arc.db`, with Go Arc's columns. The routes answer as Go Arc's do: status codes, texts, the body as JSON or as a form.

- `PUT` replaces the whole policy: without `hot_only` it is false, without `hot_max_age_days` the default of the settings holds. The database must exist. Any whole number of days is stored, also a negative one, as in Go Arc.
- The routes exist only when `tiered_storage.enabled` is on and the license covers tiering at the start. When the license ends later, they answer 403.
- A stored policy that cannot be read is an error 500 for that database, and for the list. Only its dates do not matter: a damaged one is shown as `0001-01-01T00:00:00Z`. The other databases are not affected.
- **Difference:** the list is in the order of the databases; Go Arc's has no fixed order.
- **In the log:** a change of a policy is one line; Go Arc writes two. A failed check of the database is logged as `Failed to check database`, and there are no lines about the tables.
- `cold_files.recorded_before_update` is 0 until files can move.
- A policy stays when its database is deleted.

### `status`, `files`, `stats` and `scan` (built)

Tables `tier_files`, `tier_migrations` and `tier_state` in `arc.db`, with Go Arc's columns and its text for times. Until files can move, the table only shows what is in the hot store. No query and no deletion reads it.

A scan lists the hot store and brings the hot rows in line with it:

- A new file gets a row, a changed size is written. Its `created_at` is the time of the file. Files that queries leave out have no row: those that an unfinished compaction holds twice, and those that are about to be deleted. A table whose files cannot be told apart at the moment counts as one error, and its files keep their rows.
- The row of a file that is gone is deleted when the row is older than 5 minutes and a second look finds no file either. A scan that cannot list the store, or finds no storage directory at all, deletes nothing.
- Cold rows, and rows put aside (`quarantined_at`), are never changed.
- Database, measurement and hour come from the key. Go Arc's rules hold: a key with four parts in front of the year, or with an impossible hour, is counted under `errors` and has no row.

It runs at the start, by `migration_schedule` (UTC, or the zone of a `TZ=` in front), and on `POST .../scan`. One at a time: a second request gets 409. `scan_timeout`, or a stop of the server, ends it between two tables or two batches of rows, with 503 and what was done until then. It goes on when the client leaves. An unreadable schedule is logged as an error, then no scan runs by itself, and `status` says `"running":false`.

Without a license at the start the routes do not exist, and when it ends later they answer 403, `status` too. It answers without a license once files can move.

**Differences:**

- Go Arc also writes a row when it writes a file. Here rows come from scans alone, so `files` shows a new file after the next one. Whatever moves or reads cold files must therefore take a file without a row as hot, never as missing.
- Files with the same hour, and with `database` the same measurement, are in the order of their ids.
- `files` answers 500 when the rows need more than 128 MiB of memory: well over 100,000 files, asked for with such a `limit`.
- When many rows fail to be written together, `errors` counts all of them.
- A clock that is set back does not delay the next scan.
- Right after the start, a scan waits until compaction has looked at its unfinished jobs. `POST .../scan` answers 500 until then.
- `tier_migrations` lacks Go Arc's index `idx_tier_migrations_started_normalized`, because SQLite as Blood has it cannot write to a database with that one. Go Arc makes it when it opens the file. To come back from Go Arc, see the message of the start check.

### The moves, `migrate` and `reconcile` (built, switched off)

The server has them, and `MOVES` in `app/main.blood` says no: then nothing is written to the cold store, and the routes answer as without one. They are switched on when files can also leave cold storage: by retention, a DELETE and the deletion of a database. `scripts/build_moves_test.py` builds a server with moves on, and `scripts/cold_moves.py` kills, stops and confuses it while it moves files. `cold.enabled` in `status` says whether the server has a cold store open. Then `status` also answers without a license and with tiering off, and its `enabled` is false when nothing moves.

**The round** runs after each scheduled scan. It ends what earlier rounds have left, then moves what is old enough, oldest first. Before each batch (`migration_batch_size`, at most 1,000) it reads the policies again and asks for the license. `migration_max_concurrent` files, at most 64, are uploaded at once. Zero and less mean 100 and 4, as in Go Arc.

- **Old enough** is a file whose hour lies before now minus the days of the database's policy, or of the settings. Databases with `hot_only` are left out. Only daily files of compaction move, and none of a spoke (`spoke/database/table`). A file that a flush has written would also have to wait for the write-ahead log, which looks for it only in the hot store.
- **A policy that cannot be read** leaves out its database, with an error in the log. The others go on.
- **`migration_timeout`** ends the round: no upload begins after it, and those that are under way are given up. What is complete then is still counted as moved, for 3 seconds at most; the rest of it is uploaded anew another time. The rest waits for the next round. A round or request takes 100,000 files at most, the oldest ones.
- **The license ends during a round:** the batch under way is finished, no other one begins. What was begun is ended also without a license: hot copies of moved files go, objects that count no more go, and the token is renewed as long as any table has a list.
- **What a process, a round or a request has left** is ended soon, as soon as this server has the store: at once, again after 30 seconds, and then less and less often, up to every quarter of an hour, until nothing is left. One try takes half an hour at most. It also runs when the schedule cannot be read, without tiering and without a license.
- **A table that cannot be cleaned up** (its list cannot be used, or cannot be copied to the cold store) keeps its hot copies and does not stop the others. It is an error in the log, and `arc_tiering_tables_not_cleaned_up` counts these tables. The metric is absent when there are none.

**The rows in `arc.db`** of moved files are written from the lists, when those are read after the start and after each round or request, never the other way round. **A list that is lost** shows there: when rows name files of a table in cold storage and the data directory has no list of it, the server does not start, and says which list is missing. So these rows stay, and a list with nothing in it is removed only after its rows. Two losses at once do not show: that of a list, and that of `arc.db` or of rows that were not written yet. The path of a `cold` row is the name of the object. The hot row goes in the same transaction, and each newly written file gets a line in the history, with the time of its entry. So the history has only files that have moved: a move that failed is in the log and in the answer. It is kept for `migration_history_retention_days`; 0 means 90, and a negative number for ever, as in Go Arc. `created_at` of a `cold` row is that of the hot one. Rows of files that have left the cold store go, also when their table has no list any more.

**`migrate`** takes `from_tier`, `to_tier`, `database`, `measurement` and `dry_run`, all optional, and answers when it is through.

| | |
|---|---|
| no cold store | 500 `Failed to trigger migration`; 409 with `dry_run` |
| a round or another request moves files | 409 |
| `from_tier` `cold`, `to_tier` `hot`, or another name | 400 |
| the license ends meanwhile, or another server has the store, and nothing has moved | 503, files stay hot; 403 when the license had ended before |
| some files were not tried | 200 with `"status":"incomplete"`, `not_attempted`, and `timed_out` or `error` |

**`reconcile`** ends what moves have left, for all tables. `orphans_found` counts what the lists still named when it began: hot copies of moved files, and objects in `drop`. Local copies of removed files go by themselves and are not in these numbers; a table where that fails is one of `errors`. `orphans_deleted` are those that are gone now, and `errors` the others, so also all of them right after a claim. It takes half an hour at most. `window_hours` is checked as Go Arc does, but means nothing here: objects are deleted by what the lists say, not by their age. `cold_synced` and `manifest_entries_removed` are always 0. With `claim_cold_store` the operator gives the store to this server first (section 5). Objects that no list names are not reported yet.

**While the lists are read after a start** nothing is cleaned up, no copy of a list is written and no row in `arc.db` changes; `reconcile` answers 503.

**A scan beside a move** can write the hot row of a file once more that has just moved. `files` and `stats` then show the file twice, until the next scan.

**Differences:** a policy with fewer days than `default_hot_max_age_days` holds; in Go Arc files then still wait for the default. `migrate` answers 200 with `kept_hot_copies`, where Go Arc answers 500, because here they do not count twice. `dry_run` answers 500 when the files cannot be listed, Go Arc 409. Text after the JSON object is refused by `reconcile`. A field that is twice in the body is refused, also in other letters, and so is a body of more than 64 KiB, for `reconcile` more than 1 MiB (413). `migrate` names a table by `measurement` only together with what `database` says, and without `database` takes it from all. The answer has `error` and `not_attempted` in more cases than Go Arc's.

## 7. What others have to add

| Unit | Needed |
|---|---|
| storage | the S3 layer for `.Cold` with `OutcomeUnknown` and `settle`; for `owner.json` a write on the condition of a version: both are there |
| compaction | `wait_for_queries`. The service `Elsewhere`, its uses and the refusal of a job by hand are there |
| query | the cold view in `fixed_files` is there. Before the lockdown DuckDB gets `httpfs`, a secret, and the prefix as an allowed directory; no key of the store is in an answer or a log line, and no error of a query names the bucket or the endpoint (`scripts/cold_store.py`). Without partition pruning, each query of a moved table reads the footer of every cold file |
| lifecycle | done: retention, a DELETE that removes whole files and the deletion of a database call `before_delete` right before they delete; a DELETE of the hot rows of a table with cold files. The deletion of a database follows section 3. Retention, DELETE and the lists of databases and measurements do too. On a disk that folds case, the spelling of a name is known by its directory, and nothing but the deletion of the database removes that: not a move, compaction or retention. Who copies the data by hand has to copy empty directories too |
| ingest | done: writes know the types of columns in cold files (`types_view`, `FlushStore.AndCold`). A file is in the answer before its hot copy goes, and on the way back the hot copy is there before the entry goes. The entries of a deleted database are out of `cold` before it takes writes again |
| backup | done: a backup leaves out what does not count as hot and says how many files it lacks; one with an undecided or unreadable table in it fails |

## 8. Order of work

Each step is a PR that changes nothing for a server without cold storage.

1. Policies and their routes, then `status`, `files`, `stats`, `scan`. With `tiered_storage.enabled` alone, as in Go Arc, nothing can move: `migrate` answers 409. `tiered_storage.cold.enabled` stops the start until step 7.
2. The lists, `Cold`, its use in queries and in `hidden`, and 503 for tables that cannot be read. Tested with a second local store as `.Cold`.
3. Section 5: owner, clones, taking over.
4. Moves, with a process that is killed after each write.
5. Taking out of cold: retention, DELETE, databases. Backup and restore.
6. Moving back: not planned for now.
7. S3 in the server, then `tiered_storage.cold.enabled` no longer stops the start.

Moves (4) wait until the S3 store runs in the server. `dry_run` needs a cold store too, and comes with step 2.

Tests that decide: each line of the tables in sections 1, 2 and 5; a crash model where everything that was not synced is lost; queries that count rows without a pause while files move; compaction, DELETE, retention and the deletion of a database against a move of the same day; an S3 that loses answers of uploads and deletes; a full disk and a locked `arc.db`.
