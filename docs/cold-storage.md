# Cold storage: before you switch it on

With tiering, Arc moves old files from the local disk to a bucket on S3 and keeps reading them there. It needs an Enterprise license with the feature `tiering`. This page says what that means for somebody who runs a server. How it works inside is in [spec/tiering.md](spec/tiering.md).

## In short

- **Once files have moved, the bucket is part of your database.** A backup does not contain those files. Lose the bucket and their rows are gone.
- **There is no way back to the local disk.** Arc moves files from hot to cold only. Go Arc does the same.
- **One bucket (or prefix) belongs to one server.** Never let two servers, or Go Arc and this one, use the same. The same holds for the data directory: stop a container before its successor starts (in Kubernetes the strategy `Recreate`).
- **Single rows cannot be deleted in cold storage,** only whole files, whole databases, and what is older than a retention policy allows.
- **Switching tiering off brings nothing back.** Keep the settings of the cold store for as long as files are there.
- **No older version of this server after the first move.** One from before the lists of cold files would answer without those rows, and no error.
- **Look before you move:** [Try it with one table](#try-it-with-one-table) first.

## What you need

- Data on a local disk (`storage.backend = "local"`). With data on S3 already, there is nothing to move.
- A bucket on S3 or a compatible store that supports conditional writes (`If-Match`, `If-None-Match`). Arc tries that out first and moves nothing when the store ignores them. Azure and Google Cloud are [on hold](on-hold.md).
- A prefix of its own if anything else uses the bucket. Without one, the database engine may open everything in the bucket, and only the check of the SQL keeps clients away from the rest.
- These rights: `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket`, `s3:ListBucketMultipartUploads`, `s3:AbortMultipartUpload`.
- Protection of the bucket that does not depend on Arc: versioning, or a copy elsewhere. If you keep old versions, add a rule that removes them after a while: Arc renews a small file there every five minutes, which leaves about 300 versions a day.
- No rule of the bucket that deletes objects, moves them to an archive class such as Glacier, or writes them again, for example to encrypt them with another key. Queries read these files at any time. Arc keeps the local copy of a file when its object was written again before that copy is deleted, and then pauses the table for a day.

```toml
[tiered_storage]
enabled = true
default_hot_max_age_days = 30
migration_schedule = "0 2 * * *"

[tiered_storage.cold]
enabled = true
backend = "s3"
s3_bucket = "my-bucket"
s3_prefix = "arc-prod/"
s3_region = "us-east-1"
```

The schedule is in UTC. Each database can have an age of its own, or stay on the local disk altogether (`hot_only`): `PUT /api/v1/tiering/policies/{database}`. Set that before the first round, because what has moved stays moved.

## What moves, and what does not

Once a day, compaction merges the small files of a finished day into one: the *daily file*. Only daily files move, and only when they are older than the age. So compaction has to be on. These stay on the local disk:

- files that were not compacted into a daily file, such as those of a day with fewer files than `compaction.daily_min_files` (12 by default);
- tables that the Iceberg export publishes, because its versions name the local files;
- databases with `hot_only`;
- a file whose footer cannot be read;
- more than about 15,000 files of one table. That is the room in its list: 40 years with one daily file a day. What has moved stays readable, and new files stay on the local disk until retention or a delete has taken old ones out.

The first round after switching this on moves **everything** that is old enough, in all databases without a policy. The log says at the start how many files that is, in how many tables, and when the round begins.

## Try it with one table

Policies are for whole databases. To begin with a single table, let the schedule rest and move by hand:

1. Start the server with a schedule that is far away. This one is due on 29 February only:

   ```toml
   migration_schedule = "0 2 29 2 *"
   ```

2. Wait for `File scan completed` in the log, or send `POST /api/v1/tiering/scan`. Before that the next answer is too small or 0. Then ask what would move. Nothing is changed by that:

   ```
   curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" -H "Content-Type: application/json" \
     -d '{"dry_run":true,"database":"telemetry","measurement":"cpu"}' http://localhost:8000/api/v1/tiering/migrate
   ```

   `would_migrate` is the number of files, `total_bytes` their size. Without `database` and `measurement` it counts everything that a round would move.

3. Count the rows that are old enough, with a fixed time, so that new rows don't change the number: `SELECT count(*) FROM telemetry.cpu WHERE time < '2026-12-01'`. Write it down.

4. Send the request again without `dry_run`. It answers when the files have moved. After a start of the server the answer can be a 503 for up to 15 minutes, because it watches the bucket first. Wait, and send it again. That does no harm at any time.

5. Count again with the same time. The number has to be the same. `GET /api/v1/tiering/status` shows what is in cold storage.

   **If it is not the same:** stop here. Set `hot_only` for the database, leave bucket and data directory as they are, and report it.

6. Set `hot_only` for the databases that are to stay, then put back the schedule that you want and start the server again. Don't forget this step: with the schedule from above nothing moves by itself until 29 February. `scheduler.next_run` in the status shows when the next round is.

## The first start, and the claim

An empty bucket or prefix is taken by the server by itself. In every other case Arc refuses to change the store until you say that it belongs to this server.

**First copy `_arc_tiering/files/` of the bucket to another place**, outside this bucket and prefix. It holds the lists of the cold files, and after the loss of a data directory nothing else says which objects count. A claim writes over them. Then:

```
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{"claim_cold_store":true}' http://localhost:8000/api/v1/tiering/reconcile
```

Claim only when the other server is **off**, not just paused or cut off. You need this after a restore into a new data directory, or when a copy of the server used the store. For 15 minutes after a claim Arc deletes nothing there. A server that is refused still reads its cold files.

After an ordinary restart the server waits up to 15 minutes before it moves or deletes anything. Queries and writes do not wait.

## What changes in daily use

| | |
|---|---|
| Queries | read both stores. If the cold store cannot be reached, a query that needs it gets a 503. Arc never answers without those rows. Queries whose time range needs only local files go on |
| Cost of queries | the first query of a cold file sends one `HEAD` and the reads. Repeated queries read from memory what still has room there. After a start of the server it begins anew. Give queries a time range, so that they don't read files for nothing |
| Cost of a move | about five requests for a file: three for the upload, more when it is large, and two or three looks at the result |
| Local disk | gets its room back after the move, not during it. The local copy goes only when the object has been looked at once more. A disk that is completely full cannot be emptied this way, because a move first has to write down what it does: delete something, or let retention do it. So switch moves on before the disk is full |
| DELETE | deletes the local rows that match, and cold files in which every row matches. When other matching rows can be in cold storage, the answer is a 207 that says so, and those rows stay |
| Retention | takes out cold files whose newest row is too old. It needs neither the store nor the license |
| Deleting a database | takes its cold files along, also while the store is down. The objects go later |
| Late rows of an old day | go into a new local file, which moves another day |

**When are deleted rows really gone?** At once for every query. The objects are deleted in the background. Deletion is complete when `cold_files.to_remove` in `GET /api/v1/tiering/status` is 0; the metric is `arc_tiering_cold_objects_to_remove`. A bucket with versioning keeps the old versions after that.

## Backups

A backup contains the local files, and says in `cold_files_excluded` how many it lacks. It does **not** contain the cold files. So you need both: the backup and the protected bucket.

### Restore a server that has moved files

This is not possible yet: a restore is refused on a server with files in cold storage, and a backup does not have the lists of these files.

Do not put back single files or an older `_arc_tiering/` by hand. Put back the whole data directory, from a copy that was made while the server was off.

## When something is wrong

| You see | It means | Do |
|---|---|---|
| a 503 on queries of some tables | the store does not answer, a right is missing, or a cold file is gone. The log says which | bring the store or the object back, with its old name and content. Arc needs no restart |
| a cold file is gone for good | its table answers 503 for every query that needs it. Arc does not skip it | see [A cold file is lost](#a-cold-file-is-lost) |
| `cold_files.paused_tables` in the status names a table | somebody writes the objects in the bucket again. The local copies stay and count | find the rule or the program that does it, then `POST /api/v1/tiering/reconcile`. Otherwise the table goes on after a day |
| `The cold store cannot be changed by this server now` in the log | another server has the store, it was not empty at the first start, or it cannot be reached | read the reason in the same line. [Claim](#the-first-start-and-the-claim) only if the other server is off |
| the server does not start and names a missing list | `arc.db` knows of cold files whose list is not in the data directory | put the data directory and `arc.db` back from the same moment |
| `arc_tiering_tables_not_cleaned_up` is above 0 | the list of a table cannot be used or copied. Nothing is lost, the local copies stay | the log names the table and the reason |

### A cold file is lost

1. `POST /api/v1/tiering/reconcile` with `{"find_lost_files":true}` names the files that are missing in the bucket, and how many rows they have. It changes nothing.
2. Bring the objects back if you can, with the name that `object` shows. The queries then work again. `beside` names objects that may be copies.
3. Only if they are gone for good: `{"give_up_files":["telemetry/cpu/2025/01/02/x_daily.parquet"],"cold_store":"s3://my-bucket/arc-prod/"}`. From then on queries answer **without** these rows. Arc asks the store once more and keeps every file that is there after all. A record of what was given up stays in `_arc_tiering/given_up/` in the data directory.

Both need an admin token and the license. Retention of that age and the deletion of the database take a lost file out too, and need neither store nor license.

## Stop using it

1. Set `tiered_storage.enabled = false`. No more files move. `hot_only` is for some databases: a new database has no policy, and its files would move.
2. **Leave `tiered_storage.cold.*` as it is.** Without it, queries of tables with cold files answer 503.
3. Reading goes on without a license too. So do retention and the deletion of databases.
4. The bucket is free when retention has taken out the last file. To get rid of it earlier, read the rows with `/api/v1/query`, write them to another database that is `hot_only`, compare the numbers, and delete the old database.

If the license ends, the same holds: no more files move, and everything stays readable.

A policy outlives its database: a new database of the same name gets the old one's age or `hot_only`.

## Changing between Go Arc and this server

- **From Go Arc:** a data directory whose files Go Arc has moved is refused at the start, because this server cannot read them as its own yet. Nothing is changed by that.
- **To an older version of this server:** not after the first move. Older ones refuse the lists of cold files with a 503, and very old ones do not know them and would leave out the rows.
- **To Go Arc:** it can read the files that this server has moved. Stop this server cleanly first. If Go Arc moves files of its own afterwards, this server refuses the directory from then on.
- Never let both use one bucket at the same time.
