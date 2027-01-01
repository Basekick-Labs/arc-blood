# One run of cold storage against AWS S3

Status: a plan. Nothing has been created, and nothing runs before the owner of the repository has agreed.

## What it has to answer

Until now everything ran against SeaweedFS. On AWS these points are only assumed:

1. Requests are signed and addressed so that S3 accepts them (TLS, bucket in the host name, temporary keys with a token).
2. `If-Match` and `If-None-Match` on a write hold when two servers write at once. The ownership of the store rests on that.
3. After an upload without an answer, `settle` (list the open uploads, abort them) makes the next look at the object the last word.
4. A listing right after a write or a delete is complete.
5. The six rights in the page for operators are enough, and none is missing.
6. Queries of cold files read them through DuckDB's httpfs, and a missing object is an error.
7. The ETag in the answer to an upload is the one that a look shows afterwards, also for objects that are encrypted with a KMS key. The hot copy goes only then (#408). AWS says that these ETags are no MD5, but not that the two answers agree.

## What it creates

- **One bucket** in us-east-2 with a random name, tagged with the run's id. Public access blocked, no versioning. A rule deletes all objects and open uploads after one day, in case the clean-up does not happen.
- **No server, no network, no user and no role.** The Arc server runs on this Mac. It gets temporary keys for at most 12 hours, whose policy allows the six rights on this bucket alone. They live in the environment of the test, never in a file or a log. If the account's own keys cannot make such temporary keys, I stop and ask: then one role would be needed.
- **For step 6, one thing outside the bucket, and it can stay:** the key `aws/s3`, which AWS keeps for S3. AWS makes it by itself, once for each account and region, when the first object is encrypted with it. If the account has it in us-east-2 already, nothing is added. If not, it is there afterwards and cannot be deleted. It has no monthly price. Before step 6 I look whether it exists (`kms list-aliases`, which reads names only). If it doesn't, I do step 6 only if the owner has agreed to that as well.
- Only made-up test data: a few hundred small files, a few MB in all.

## Steps

| | What | How |
|---|---|---|
| 1 | Server and S3 directly | `cold_store.py` and a move of 18 files, then counts, a claim from a copied data directory, retention, the deletion of a database |
| 2 | Kills without a proxy | the server is killed at random moments of a move, 30 times. Counts all the time, and at the end no object is missing or unnamed |
| 3 | Kills and lost answers at exact requests | `cold_moves.py kill,lose,stop` through its proxy. AWS checks the host name in the signature, so the proxy has to sign each request anew. So this step says nothing about our own signatures; that is step 1 |
| 4 | Two writers at once on one key | `keeps_conditions`, and 50 rounds of two writes with the same condition: exactly one may win each time |
| 5 | Rights | step 1 again, each time with one right less: a clear error, and never a short answer |
| 6 | Encryption with `aws/s3` | see below |

### Step 6: encryption with a KMS key

The bucket's default encryption is set to SSE-KMS with `aws/s3`. The server sends no header for it, as with a user's bucket.

1. Keys: the temporary ones get two more rights for this step, `kms:GenerateDataKey` and `kms:Decrypt`. They hold only through S3 in this region (`kms:ViaService`) and only for this bucket (the encryption context `aws:s3:arn`). AWS asks for both for uploads in parts, and for `Decrypt` to read. Temporary keys have only what their policy names, so the six rights of the other steps should not be enough. The step is also run without the two: a clear error is expected, and the hot copies stay.
2. Uploads in one part and in several: the ETag of the upload, of the list and of a `HEAD` are the same. `HEAD` needs no rights for the key as far as I know, but AWS's pages do not say so; the run shows it.
3. Move 18 files, count, delete the hot copies, count again, with queries that read the encrypted objects.
4. An object from before the change is copied onto itself and so encrypted anew, between the upload and the deletion of the hot copy. When its ETag changes, the hot copy has to stay and count, and the table has to pause. When it doesn't change, the object is the same and the hot copy may go. In both cases every count is right.

The bucket's setting and the copy are made with the account's own keys, not with the server's. Expected result for the page for operators: with SSE-KMS the server needs eight rights instead of six. It is written there only after the run has shown it.

To be written before: the address and keys of a real store for both scripts, and the signing in the proxy. That is tried against SeaweedFS first, so nothing is developed on AWS.

## Time and cost

- **Cost: below 1 dollar.** The largest part is requests. Even 500,000 reads (0.20 dollars) and 50,000 writes and listings (0.25 dollars) stay below half a dollar; storage and traffic are cents. Requests to the key are 0.03 dollars for 10,000, and step 6 makes a few thousand. I stop at 1 million requests; the proxy and the scripts count them.
- **Time:** the three parts of `cold_moves.py` take about 4 minutes against a store on the same machine. AWS answers more slowly, and I have not measured by how much. So each step has a limit of 30 minutes, and the bucket exists for 3 hours at most.

## Removal

1. Abort all open uploads, delete all objects, delete the bucket. By its exact name, and only after its tag has been read and is that of this run.
2. Check: the bucket answers 404, and no bucket with the run's tag is left.
3. The temporary keys end by themselves. Without the bucket they allow nothing.
4. The key `aws/s3` stays if step 6 made it: nobody can delete it. The report says whether it was there before.
5. The report names the bucket, the number of requests, and the result of the check.

Nothing else in the account is read, changed or listed, apart from the tags of buckets in step 2 and the names of the KMS keys before step 6. The output and the PR name no account number, no key and no bucket.
