# Storage

Reference: Go Arc `047188b2`, `internal/storage`, `cmd/arc/startup_write_check.go`. Paths without a folder are in `internal/storage`.

**[run]** = observed by running Go Arc or Blood 0.0.28 on macOS arm64. Everything else was only read. S3 results are from SeaweedFS 4.53, not AWS. Azure results are from the emulator Azurite 3.38, except those marked **[Azure]** (section 4a). GCS was read only.

This unit has no HTTP routes. It gives `/health` and `/metrics` their storage values.

## 1. Interface

The code is in `pkg/storage`; `storage.blood` holds the service with its rules. It is one `Storage` service with the store as an argument, because hot, cold, backup and relay stores are used in the same call and Blood allows one layer per service in scope.

```blood
provide { Storage.Local([LocalStore { id: .Hot, path: "/var/lib/arc/data" }]) } {
    Storage.write(.Hot, key, bytes)?
    upload(.Hot, key, WriteOpts {}) { mut w => try { Storage.push(mut w, chunk)? } }?
}
```

- **Tests of other units:** use the same layer on memory: `provide { std.sys.MemFs, std.sys.Clock.Fixed, std.sys.Random.Live } { provide { Storage.Local(..) } { .. } }`. There is no separate in-memory store that could behave differently.
- Layers for S3, Azure and GCS will wrap this one: each answers for its own stores and passes the rest on. The layer for S3 will be in `pkg/arc_s3`, so that only the app needs the rights to use the network. `Writer.remote` and `Reader.remote` make the values that such a layer returns; it keeps its own state under their number.
- A store that is not configured fails with `NotConfigured`. Go has a nil pointer there.
- `StoreInfo.own` and `own_dirs()` say which directories belong to the Iceberg export. The layer `Storage.WithOwn` sets them for the hot store, of any kind, and makes `admit_names` refuse them with `InvalidPath`. Without it nothing is the export's. It goes around all stores, also those of S3 and Azure: inside of one of them the names are lost, and nothing is refused.
- `admit_names` before the first write to a measurement; `check_names` before a query or delete, with `.None` for the measurement when there is only a database. `storage_glob` and every listing check by themselves.
- `NameTime.after(now)` stamps new file names. Provide `NameTime.Live` once for the whole process.
- Still to come, with the slice: `write_if_absent`, resume and the other staging calls, `move_object`, `remove_all` (4); `health` (3); `copy`, `object_sha` (6).
- `open` and `next` stream; an empty chunk means the end. `upload` is the way to stream a write: nothing is visible at the key until `commit`.
- An upload callback returns `Result`, because Blood cannot catch the open failure set of a callback **[run]**.
- An `Unsupported` error replaces Go's failed type assertion. Section 6 lists which kind supports what. Callers that branch on support in Go should branch on `configured(on).kind`.
- Functions: `validate_key`, `validate_list_prefix`, `validate_key_segment`, `validate_glob_safe`, `validate_object_prefix`, `storage_glob`, `object_uri`, `is_object_url`, `is_reserved_root_dir`, `is_under`, `ingest_file_time`, `strip_rewrite_suffix`.
- `storage_glob` (`util.go:178`) returns `<root><db>/<measurement>/**/*.parquet`. It refuses a database that starts with `_`: `database: a name starting with _ is reserved`.

## 2. Key contract

`local.go:1195-1440`. Every backend applies it to every key. All errors start with `storage: invalid path: `; local operations on a key put `invalid path: ` before that and listings `invalid prefix: `; S3 adds nothing **[run]**. `check_names` and `admit_names` add nothing either.

| Key | Rest of the message |
|---|---|
| empty | `key is empty` |
| ends in `/` | `key ends in a separator, which names the same object as the key without it` |
| ends in `.part` | `key ends in .part, which is reserved for write staging` |
| starts with `/` | `path must be relative to the backend root` |
| backslash | `path contains a backslash, which Azure treats as a separator` |
| NUL | `contains a NUL byte` |
| `a//b`, `a/./b`, `a/../b` | `contains an empty segment`, `contains a single-dot segment`, `contains a double-dot segment` |
| over 1019 bytes | `key is N bytes, over the 1019-byte limit` |
| segment over 250 bytes | `has a N-byte segment, over the 250-byte limit` |

All of these were seen **[run]** except the 1019-byte one. `..foo` and `a..b` are valid **[run]**. The limits are 1024 and 255 less `len(".part")`.

A list prefix may be empty, may end in one `/`, and may end in `.part`. `/` alone is refused. A configured object prefix is trimmed, limited to `[A-Za-z0-9/_.-]`, and gets a trailing `/` (`objectprefix.go`).

## 3. Local backend

The root is made absolute and created with mode 0700. Directories are 0700 and files 0600 **[run]**.

**Write** (`local.go:99`): validate; create the directory; create `.arc-*.tmp` beside the target; write; fsync; close; rename; fsync the directory. An error before the rename removes the temp file. If the directory fsync fails, the file stays and the call still returns an error.

**Streamed write** (`local.go:272`): the same through `<key>.part`, truncated at the start. A failed copy leaves the `.part` for a resume; a failed fsync removes it. If the directory fsync fails, the file is removed only when the key did not exist before. **The declared size is not checked**: 3 bytes declared as 10 are stored with no error **[run]**.

**Resume** (`local.go:665`): appends to an existing `.part` and publishes only when exactly the declared count was appended.

**Write if absent** (`local.go:194`): temp file, fsync, hard link. An existing key returns false and no error **[run]**.

**Adopt** (`local.go:399`): takes a regular file by rename after setting mode 0600 and fsyncing it. If the chmod or rename fails, the error is `Unsupported`, the contents of the file are intact (its mode can be 0600 now) and the caller copies instead. A failed fsync is a hard error. If the directory fsync fails, a new object is removed again, so the source is gone too.

**Sync**, not in Go: makes an object durable that another process wrote, with the file and every directory up to the root. Compaction recovery calls it before it deletes the inputs of a job that was cut off: the output can have its name without that name being on the disk. It fails when the object is gone or replaced at the end. An object store only checks that the object exists. After a failed sync the object must be made again: on Linux a second sync can succeed although the bytes were lost. At the start, the names of the root and of the directories above it are synced too; Go does not do that.

**Directories** (`local_durable.go`): created from the top down, with each parent fsynced, one task per directory at a time, cached (8192 entries). A directory removed by a concurrent delete is created again and the write retried. ENOENT means the directory is gone, and so does EINVAL on macOS. A file system that cannot fsync directories (EINVAL, ENOTSUP, ENOSYS) gets one warning and is accepted.

**Delete** (`local.go:848`): also deletes `<key>.part`. A missing key is success **[run]**. The removal is not durable by itself: after a power loss the object can be back. `sync_removed(keys)`, not in Go, syncs every directory above these keys up to the root, each once. A caller that keeps a record of the objects deletes them, calls this, and only then deletes the record. An object store does nothing here. `remove_dir` removes an empty directory, and, as in Go, a file at that path.

**Leftovers of uploads** (`local.go:1623`, `1501`): `list_staged` returns the files that end in `.part` by the key they belong to; `delete_staged` accepts each of these keys, also one that itself ends in `.part` (file `x.part.part`) **[run]**. A partial whose key can never be valid is not in it.

**Files no listing returns** (`local.go:1520`): `list_unusable` returns them with the reason. It leaves out `.arc-*.tmp` and the partials of valid keys, except when a directory has the name of the key: no upload can be for it **[run]**. So `x.part.part` and `dir.part` are in both lists.

**Links** to directories below the root: writes follow them, listings do not, and DuckDB refuses the files behind them. So queries, compaction and the Iceberg export do not see such rows; a backup follows the link of a database and refuses that of a measurement. **[diff]** At the start the server names each database or measurement that is a link, ten at most and then how many more. The root itself can be a link.

**Name spelling** (`name_spelling.go`): at start, probe files show whether the file system folds case or Unicode forms. If it does, or the probe fails, a database or measurement whose spelling differs from the one on disk is refused by `check_names`, `admit_names`, `storage_glob` and every listing. As in Go, reads, writes and deletes of a single key do not check it: callers admit the names first. The error kind says which of the two names conflicts.

**Differences from Go**, all deliberate:

| Case | Go | Here |
|---|---|---|
| Name on disk that is not UTF-8 | listed as a key | cannot be a key: left out of listings. `list_strict` fails, and so does `has_objects` when it finds nothing else. `list_unusable` returns it. It cannot look into a directory with such a name, where Go lists the files, and marks it `unchecked_dir`: a backup has to count that as incomplete |
| `push` fails and the caller goes on | not possible: the copy ends | `commit` fails |
| `check_names` with a name that can never be valid | callers check first | `InvalidPath` |
| `admit_names` for a directory that was removed behind the server's back | the next write does not sync the new directory's name | it does |
| One read of a stream | 32 KiB | at most 16 MiB; 0 bytes is an error |
| Cancelling a listing | stops at the next entry | runs to the end |
| The same store configured twice | not possible | refused at start |
| Volume that folds names, or whose probe failed | a warning at start | silent until this unit has a logger (slice 3); `configured(on)` tells |
| Text of rare system errors, and escapes of unusual characters in name errors | Go's | `errno N`; JSON escapes |
| `adopt` of a file that its owner cannot read | the chmod makes it readable | fails, and the file is unchanged |
| `adopt` when the file vanishes between two attempts on macOS | "copy instead" | a hard error |
| Two tasks create the same directory | one waits for the other | both create and sync it; the result is the same |
| File system that cannot sync directories | one warning | accepted silently until this unit has a logger (slice 3) |
| Relative `storage.local_path` | made absolute here | refused; the core unit makes it absolute |
| `ingest_file_time` for a year outside 1677 to 2262 | a time | `None` |
| Configured object prefix with a Unicode space at an end | trimmed | refused |

## 4. Object stores

Common rules:

- A missing bucket is never a missing object. After a 404 on a HEAD, Go asks for the bucket, and caches the answer for 60 s (5 s if missing).
- Errors are classified by status and code, never by text, because text contains the URL.
- Content type is `application/vnd.apache.parquet` for `.parquet`, otherwise `application/octet-stream`. A copied object carries its hash in the metadata key `arcsha256`.
- Error text has credentials removed (`credential_text.go`).

| | S3 (`s3.go`) | Azure (`azure.go`) | GCS (`gcs.go`) |
|---|---|---|---|
| Large upload | multipart from 100 MiB, 16 MiB parts, 5 at once; **here every `upload`** | block upload | resumable, 16 MiB chunks |
| If absent | `If-None-Match: *`; 412 is false, 409 an error | 409 `BlobAlreadyExists` or 412 is false | not implemented |
| Batch delete | 1000 a request, quiet | 256 a request | 16 at once |
| Server-side copy | up to 5 GiB, then 512 MiB parts | up to 5000 MiB, then 256 MiB blocks | rewrite call, repeated until done (`gcs_copy.go:52`) |
| Authentication | keys, then `AWS_*` variables, then the SDK chain | connection string, SAS, shared key, managed identity | key file or default credentials |
| Retries | SDK default, 3 attempts **[run]** | SDK default | 6 (100 ms to 2 s); 429 gets 10 (1 to 16 s); uploads 12 |
| Refused at start | nothing: a failed bucket check only warns **[run]** | | hierarchical namespace, requester-pays |

**Deliberate difference:** a streamed S3 object below 100 MiB is one PUT in Go and a multipart upload here. The `http` package needs a request body in memory, and see below for the other reason. As with one PUT, the object appears only when it is complete. A failed upload is aborted, so normally no parts stay behind.

**A write that failed must not appear later.** Compaction and recovery decide by what they find in the store, so on S3:

- `upload` is always a multipart upload, also for small objects: nothing appears before its last request. The upload gets a random mark in the object's metadata when it begins. When the last request gets no clear answer, the upload is aborted, and whatever the store answers to that, the object is looked up. With this mark, it is stored. Without it, or when it is missing, the caller decides what that means: if nobody else can have written or deleted the key meanwhile (`alone`) and the abort hit an open upload, the object was not stored and cannot appear any more. In all other cases, also when the abort or the look fails, the error is `OutcomeUnknown`: it could have been stored, read by a compaction and deleted. An older object at the same key is not mistaken for the new one.
- When the first request gets no answer, an upload without a known id can stay. Nobody completes it, so nothing appears; `settle` removes it.
- `write` is one request. It ends with `OutcomeUnknown` when the connection breaks or times out after the body was sent, and it can still take effect after that. The same is true of an earlier try when a later one succeeded. So it is only for objects that do no harm when they appear late.
- `copy(on, from, to)` makes an object from another one without its bytes passing through the server: an upload whose parts are ranges of the source, 1 GiB each, all of the same version of it (`x-amz-copy-source-if-match`). It returns the size. It is made of an upload so that an abort can end it, as above. A local store refuses it: there a link does the same. So does Azure, which is only a cold store here.
- `settle(on, key)` aborts all open uploads to a key. After it, no `upload` of an earlier process can appear at that key. It says nothing about `write`, and it would also abort an upload that is still running, so the caller must hold whatever keeps others from writing the key. It does nothing on a local store.

The requests for this are in `pkg/arc_s3` (`begin`, `push`, `complete`, `settle`), with the mark in `x-amz-meta-arc-upload`; `S3Storage` turns their `unsure` into `OutcomeUnknown`. On SeaweedFS, 60 last requests ran against an abort: whenever the abort succeeded and the object was missing, it stayed missing, and in 8 cases the abort succeeded although the object had been stored, which the look showed **[run]**. This needs a store where an abort and a last request exclude each other: SeaweedFS from 4.52 on. MinIO was not tried. AWS was not tried. Go sends one PUT up to 100 MiB. **[diff]**

**Keys that are not in the settings** (`choose_source` and `Source.fetch` in `pkg/arc_s3`; how the server uses them is in section 9a). The first of these that is set up is taken, in the order of the AWS library after the keys in the environment, and nothing else is tried when it fails:

| Source | Set up by | Request |
|---|---|---|
| Web identity (EKS) | `AWS_WEB_IDENTITY_TOKEN_FILE` with `AWS_ROLE_ARN`, optional `AWS_ROLE_SESSION_NAME` | `AssumeRoleWithWebIdentity` to the STS of the store's region, or to `AWS_ENDPOINT_URL_STS` or `AWS_ENDPOINT_URL`. The file is read each time, also behind a link, as Kubernetes mounts it |
| Profile | `~/.aws/credentials` and `~/.aws/config`, or `AWS_SHARED_CREDENTIALS_FILE` and `AWS_CONFIG_FILE`; `AWS_PROFILE` | none |
| Container (ECS, EKS Pod Identity) | `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` or `_FULL_URI`, with `AWS_CONTAINER_AUTHORIZATION_TOKEN` or `_TOKEN_FILE` | GET to that address |
| Machine (EC2) | nothing; off with `AWS_EC2_METADATA_DISABLED=true` | metadata service, version 2 |

- **Version 2 of the metadata service only.** Go falls back to version 1, which gives the keys to anybody who can make the machine send a request. **[diff]**
- **A profile gives fixed keys only.** One with a role, SSO or `credential_process` is an error that names the setting. **[diff]**
- **Where secrets go**: over https anywhere, over http only to `localhost`, 127.0.0.0/8, `::1` and the fixed addresses of ECS, EKS and the metadata service. Go also takes a name that resolves to this machine. **[diff]** No request follows a redirect. An answer has at most 64 KiB and 10 s.
- **Error texts** name the source, the status and the code of the error, never a message, a key or a token. When no source is set up, the text says for each why not.
- **Files of a profile** are read as the AWS library reads them. A file that cannot be opened counts as none. The key, the secret and the token always come from the same file; Go can add the token of `config` to the keys of `credentials` **[diff]**. A profile named by `AWS_PROFILE` has to exist, but is not looked for when web identity is set up; Go then refuses the start **[diff]**. Without `HOME` only the files named by a variable are read; Go looks up the home of the user **[diff]**.
- This was tested with made-up answers. AWS was not tried.

**A write with a condition** is for a small object that several may change, such as a note of who owns a table. `read_version` gives the content and its version, and `write_if` stores new content only while the object still has that version, or while there is none.

- On S3 the version is the `ETag`, and the conditions are `If-Match` and `If-None-Match: *`. 412, and 404 to `If-Match`, mean that somebody else was faster, unless the object has exactly the bytes that were sent: a proxy can send a request twice and give the answer to the second. So the object is read then, too. 409 `ConditionalRequestConflict` is tried again.
- When an answer was lost, the object is read. If it has exactly the bytes that were sent, they are stored. Otherwise it is `OutcomeUnknown`: a late request can still take effect while the version it names is there.
- Each content must have random bytes in it, new ones for each call. An `ETag` can come from the content alone: an object that gets back an older content has its old version again, and a late request would hit it. And two writers with equal bytes, such as the same next count, would both be told that theirs is stored.
- Such an object must never be deleted: an older request to create it can still arrive and would succeed. A content that says "nobody" takes the place of a deletion.
- A store that does not know these conditions refuses them with 501 (`Unsupported`), or ignores them and always writes. `keeps_conditions` tries it out with five writes, one after another, to an object of its own. It cannot find a store that looks first and writes later.
- A local store answers `Unsupported`.

On SeaweedFS, three tasks added five times each to one counter while others were faster six times, and none was lost; when two, three or eight wrote at once, exactly one succeeded in each of 12 rounds with `If-Match` and 15 with `If-None-Match` **[run]**. The refused ones waited up to 2 s. AWS was not tried.

**The layer** (`S3Storage` in `pkg/arc_s3`) answers for the stores it was given and passes calls for all others on. The server uses it for the hot store, see section 9a.

- The keys are asked for at the start of every operation and for each part and block (`Keys`), so they can change while the server runs. The tries of one request use the same.
- An upload sends parts of 16 MiB and holds what is left over, up to one part, besides the piece it was just given; the parts are larger when the declared size needs more than 10,000 of them. A size that is not the declared one is an error before the object appears. After a part that failed, the upload is over. When it ends early its parts are deleted, also when the task was cancelled. If that request fails, they stay and cost money until `settle` for this key; a rule of the bucket for incomplete uploads removes them, too.
- An object is read in blocks of 8 MiB, each a request of its own that is tried again as a whole. All blocks must be of the same version (`If-Match`), and the version and size in each answer are compared, too. When the object is replaced or deleted meanwhile, the read ends with an error, and the caller must start from the beginning. Go reads all in one request **[diff]**. An object of more than one block is refused when the store sends no `ETag`. A negative offset is refused, as on a local store; Go reads from the start **[diff]**. From the end on there is nothing to read, as on a local store; Go fails with `InvalidRange` **[diff]**.
- After a 404 to `HEAD` the bucket is asked for, unless it answered in the last 60 s. If it is missing too, `size`, `exists` and `sync` fail with `StoreNotFound`. If that question gets no answer, the object counts as missing, as in Go, and the next look asks again.
- `commit_versioned` and `upload_versioned` give the `ETag` of the object that they have made, and `stat` gives size and `ETag` from one `HEAD`. On S3 both are in one form, without quotes and without `W/`, so they can be compared. They are not for conditions. When the answer to the last request of an upload is lost, the `ETag` comes from a `HEAD`, and only when the object has the mark of this upload. "" means that the store did not say it, so two of these are not the same version. A local store always gives "". Azure and GCS refuse `commit_versioned`, and nothing is stored then.
- Listings give the `ETag` of each object as `ObjectInfo.version`, and "" when the store leaves it out. A local store always gives "".
- Listings leave out objects whose name is not a valid key, such as `dir/`, and everything outside the configured prefix. `list_unusable` reports the former, but not empty objects that end in `/`. A level leaves out directories that begin with a dot, and is an error when the store does not list by directory.
- `sync` only checks that the object is there; `sync_removed`, `remove_dir`, `check_names` and `admit_names` do nothing: an object store makes a change durable before it answers, has no directories, and keeps every spelling apart. `list_staged` returns the keys with an open upload, without size and time, and `delete_staged` ends the uploads to one key. A database is deleted only after the open uploads below it and below its column types have been ended, so none can appear afterwards **[run]**; if that fails, nothing is deleted. Go leaves them in the bucket **[diff]**. `adopt` is refused with `Unsupported`.
- Kinds of errors: `NoSuchKey` is `ObjectNotFound`, `NoSuchBucket` is `StoreNotFound`, 401 and 403 are `Denied`, 507 is `NoSpace`, a cancelled request is `Caller` unless it can have changed something (then `OutcomeUnknown`), and what may work later is `Transient`.

**Deletes**: a missing object counts as deleted, a missing bucket is an error. Many are deleted with 1,000 names per request. Each name that the store refuses, or does not mention, is reported; Go asks in quiet mode and cannot notice the latter **[diff]**. After a request that failed as a whole, no other is sent. An empty key is refused by every request, because its address is the bucket. A name with a control character goes alone, because XML cannot hold it.

**Addresses** (`locate` in `pkg/arc_s3`): as the AWS library builds them, compared for nine groups of regions and with an endpoint **[run]**. `aws-global`, and on AWS a region with `_`, are refused. Host names are in lower case. The usual port of the scheme is left out. An endpoint with a user, a query or a fragment is refused, and the text does not repeat it. Directory buckets (`--x-s3`) and ARNs are refused. A store's answer never goes into an error text beyond its code and message, because a refused signature is answered with everything that was signed.

**Requests** (`pkg/arc_s3`): each is signed again for every try, at most three tries, with pauses of 200 ms and 1 s. A store can ask for a longer pause with `Retry-After`, up to 5 s. Tried again are 408, 429, 500, 502, 503, 504, `SlowDown`, `RequestTimeout`, and connections that fail or break; not certificates that are refused. Limits: 5 s to connect and 15 s to the answer when request and answer are small (looking, listing, deleting one object, beginning or ending an upload), so a store that is silent holds a caller for less than a minute; 10 s and 10 minutes for a request with data, the last one of an upload, and a delete of many; 8 MiB for an answer. For an object: 2 minutes to the beginning, 60 s without a byte, no limit in total. Reading an object is tried again only up to its first byte.

- **Connections are kept** (`pkg/arc_s3/connections.blood`): up to 64 wait for a next request, and none is used again after 2 s. Without requests nobody closes the old ones; the next request does. S3 closes them after a few seconds; no document of AWS says when. Before each use the client asks the socket whether it is still open. A store can still close one just as a request goes out: a `GET` or `HEAD` is then sent once more by the client library, and everything else counts as a failed try that can have happened.
  - Each further try has a new connection, with the address that the name has then, and so has a request with only one try (ending an upload after a cancelled write).
  - A body of more than 1 MiB, also of a part of an object that is read, has a connection of its own: what keeps connections does all its encryption and decryption one after the other.
  - One set of connections serves one store. Each request is signed by itself, so new keys need no new connection. A connection in use all the time stays with its address until the store closes it. The file in `s3_ca_cert_file` is read once, by the first request over TLS.
  - What the store says in an answer that was cut off does not count, its status neither.
  - In the kill, compaction, backup and delete tests on S3 the store loses requests and answers over used connections too, by an end and by a reset (`scripts/lossy_store.py`) **[run]**.
- A failed change says whether it can have happened. It cannot when no connection came about, after a refusal with 3xx or 4xx that has a code of S3 (but 408), and after a 503 with the code `SlowDown` or `ServiceUnavailable`. In all other cases it can: a broken connection, a timeout, any error of TLS, any other 5xx. A later refusal does not take that back.
- An object that ends before the size in `Content-Length` is an error, never a shorter object, and an answer without that size is refused. A part must come as 206 and start at the byte that was asked for. To read on after a break, a caller can ask for the same version (`If-Match`).
- A listing with an object without name, size or time, with an `IsTruncated` other than `true` or `false`, or without a way on when it goes on, is an error, never a shorter listing. So is one that goes round in circles, or has names that do not begin with what was asked for. The order of the names is not promised. Names are asked for in URL encoding, so every character comes back.
- 404 to `HEAD` means that the object or the bucket is missing. 403 is an error for an object; for the bucket it means that it exists.
- Key id, secret and token are taken out of every text that comes from the store or the client, also in URL encoding.
- Seen on SeaweedFS **[run]**: names with spaces, `%`, `+`, `?`, `#`, quotes and non-ASCII letters, an empty object, 12 MB in one request, 1,005 names in two pages. SeaweedFS creates a missing bucket on the first write when the identity may do that.

S3 details: region defaults to `us-east-1`. A scheme written in the endpoint wins over `s3_use_ssl`. Path style is forced for IP hosts and for buckets that are not a valid host label. `s3_ca_cert_file` replaces the system roots. Bodies of unknown size are accepted; an unseekable body of the wrong size fails with `s3: body length does not match the declared size: body ended after 3 of 10 bytes` or `...: body continues past the declared 10 bytes` **[run]**.

## 4a. Azure Blob storage

`pkg/arc_azure`. So far it has addresses, logins, signatures, the requests for small objects, reads, deletes and listings, and uploads in blocks; the server does not use it yet. What is marked **[run]** about answers comes from the emulator Azurite 3.38, not from Azure. **[Azure]** = answered by the service itself on 2027-01-01 (UTC), when `scripts/azure_probe.py` ran once against a real account: StorageV2, Standard_LRS, no hierarchical namespace, East US, HTTPS, a login with the account key. No answer differed from what the port expects. The script sends its requests itself, so everything else has run on the emulator only: the client of the port, a SAS, uploads over a bad line, the queries of DuckDB, load, and a server that is killed.

**Logins** (`find`). The first that is set counts, as in Go: connection string, SAS token, account key, managed identity. The last one is refused, because it is not supported yet **[diff]**.

- A connection string is read as the Azure library for Go does it. 13 of 15 texts give the same **[run]**; the other two are a `?` before the SAS token (next point) and the wording for a key that is not base64. So names are case-sensitive, of a name that is there twice the last one counts, `BlobEndpoint` wins over `DefaultEndpointsProtocol` and `EndpointSuffix`, an account key over a SAS (but with an empty `AccountName=` the key is not used, where Go would **[diff]**), and `UseDevelopmentStorage` is refused. `azure_endpoint` is not used with it.
- A `?` before a SAS token is dropped; Go does so only for `azure_sas_token` **[diff]**.
- `find` refuses more than Go **[diff]**. Most of it would fail at the first request: a container name that does not follow the rule of Azure for ordinary containers, so `$root` and `$web` too; an account name with other characters than letters and digits; an empty account key, which Go sends without a signature; a SAS without `sig`, or with a character that a SAS never has; an endpoint without `http://` or `https://`, with a user, a query, a fragment or a `%`, or with a port that is not 1 to 65535. A host can have `_`, as in Docker Compose, but cannot be an IPv6 address, because the HTTP client of Blood does not connect to those. No text repeats the value.

**Signatures** (`sign`): Shared Key, with the results of `azblob` 1.8.0 for twelve requests **[run]**. The `x-ms-` headers are sorted without their hyphens, and `_` comes before digits and letters. The date is only in `x-ms-date`. A signed request is good for 15 minutes, so each try has to be signed again. A SAS goes into the query as it is, so such a URL is a secret.

**Requests** (`object.blood`; the parts that S3 has too are in `pkg/store_http`):

- Three tries with pauses, time-outs, and failures that say whether something can have happened, as for S3. Azure's library for Go makes four **[diff]**. Tried again: 408, 429, 500, 502, 503, 504 and a broken connection. A change counts as unknown after a broken connection, a 408, any answer from 500 on, and any answer without a code of Azure.
- Only the one status that Azure documents for a request counts as success, and only with `x-ms-request-id`. Another good answer can be the page of something in between: it is an error, and a change counts as unknown.
- An error is told by the code of Azure, never by the status alone: 404 `ContainerNotFound`, or a 404 without a code, is an error and not "no object". Go takes a missing container for "nothing to delete" **[diff]**.
- The account key, the whole SAS and its signature are taken out of every message, as they are and percent-encoded in any way, once or several times.
- An object with the metadata `arcvoid` counts as missing in every call, also in one with an offset or a version; a write with the condition "no object" replaces it, and is an error when after ten attempts such objects still come and go. A listing counts such objects apart. A listing of one level can show a name with `/` below which there are only such objects. Go Arc does not know the mark: on a container that it shares with the port it would list such an object while one is there.
- A small object is replaced or created with a condition (`put_if`), and looked up when the answer is lost or a refusal can be the second of two.
- A read must bring a version and, from an offset on, reach the end of the object that the answer names. A name in a listing that cannot be decoded is an error, not left out.
- When Azure gives no length for an object, Go looks for it in a listing; here it is an error **[diff]**.
- A range from the end of the object on is refused with 416 by Azure **[Azure]**; Azurite answers 206 with nothing **[run]**. Both are errors here, so a caller must not ask.
- Not yet: deletes in one request for many objects, which Go has (256 at a time).

`scripts/azure_uploads.py` sends uploads, `settle` and deletes through a line that delivers requests late or twice and loses answers, more often than not for the last request, and compares every key with what it must hold **[run, in CI]**. `scripts/azure_steps.py` runs the calls on Azurite in CI, with names of other characters and a listing of more than one page. Broken connections, refusals and strange answers are in the unit tests.

- When "no object" is refused although nothing is there, `put_if` makes a mark object as `settle` does, which ends all uploads to the key, and replaces it. On the emulator an open block of an upload that never ended takes the key **[run]**; it would otherwise stay taken for up to a week. Azure takes the write there, for a Put Blob without content **[Azure]**.

**The shared layer** (`pkg/remote_storage`). `RemoteStorage` is `storage.Storage` for every kind of object store: keys and prefixes, parts of an upload, reads that stay with one version, listings and the kinds of errors. What differs is behind the service `Objects`; `arc_azure.AzureObjects` is the one for Azure. S3 has its own layer until it moves here, and Google Cloud will use this one. Rules that Azure needs and the others keep too:

- `write` is an upload with a mark, like every other write without a condition. When somebody else writes the key at the same time, it begins again over the new object, up to ten times, so the last one stays, as on S3: with 8 processes on one key every write succeeds **[run, in CI]**. Once a round has sent its last request, every later failure counts as unknown, because the bytes can have been there for a moment. A streamed upload cannot do that: it fails. For certain when that shows before its last request; after that the outcome counts as unknown unless the caller said that it is alone.
- Azure hears of an upload only with its first block. So `begin` stores a small block of its own, which is not a part of the object, and the end of the upload looks whether it is still open. `settle` makes Azure drop it. So an upload of another process cannot go on after `settle`, also when it had sent nothing else yet **[run, in CI]**. The end of an empty upload makes its mark object of that same block, so `settle` cannot slip in between.
- The layer also keeps a list of the uploads of its own process, for `list_staged`: Azure's has no key where an object is. Two stores with one container and overlapping prefixes do not see each other's in it.
- To give an upload up ends all others to the key on Azure, where nothing is there yet. The layer leaves that out while another upload of its process to the key runs, and nothing is done when the upload was ended already. One that begins at that very moment can still be ended. Another process's upload to the same key can fail by it, with `ObjectChanged`.
- `delete_batch` stops asking after the first key without an answer, and reports the rest as failed for the same reason.
- No answer of Azure is known that means "full", so `NoSpace` does not occur there.
- `list_staged` on Azure has the names with only open blocks, and the mark objects that an interrupted `settle` has left. Azure documents no sign for the first; they have no size **[run]**, an ordinary listing does not have them, and HEAD does not find them **[run] [Azure]**.
- An upload that is given up at a key with an object leaves its blocks, which Azure drops after a week: to end them would give the object a new version. Blocks stay also when an upload that somebody has ended sends more, and when one is given up and a request of that fails. Nothing can appear from them, but `list_staged` can name the key.
- From the end of an object on, Azurite sends an empty part; it is taken as status 416 only when HEAD says that the object is no longer than that.

**How an upload that failed is kept from appearing later** (`upload.blood`). Azure has no id of an upload and no request that ends one: whoever commits a list of blocks makes the object. The rules:

- Every try of a block has a new id. A commit names only blocks that the store has acknowledged, as `Uncommitted`, and always has a condition: that there is no object, or that it has the version that was seen when the upload began. So a commit that is still under way can only work while its blocks are open. This holds also when a caller sends a block once more after a failure.
- An empty object has no block, because Azure refuses one without content with 400 `InvalidHeaderValue` **[Azure]**; Azurite takes it **[run]**. Where nothing is there, a mark object is made first, and the empty list replaces exactly that version, so it too can work only once **[run] [Azure]**.
- When the last request of an upload was sent and did not succeed, `settle` runs, whatever the answer was. (`write` does not do so after a clear conflict, or its next try would disturb other writers. Its next round drops the blocks of the one before. If none gets that far, the failure counts as unknown, and something in between that repeats an answered request could still store it once the object of the other is deleted.) A second copy of a refused request could still work later: after a delete by somebody else, or once a lease has ended (the same request gives 412 `LeaseIdMissing` and after the release 201 **[run] [Azure]**). Then the object at the key is looked up by the mark of the upload in its metadata. Success is "stored". Not there means failed for certain only when nobody else writes the key; otherwise it stays unknown. A caller that gets "unknown" must call `settle` before it writes the key again. If `settle` cannot do its work, the outcome is unknown. `put_if` does not go this far: after a refusal for another reason than its condition, a second copy of its request could still work.
- When somebody else wrote or deleted the object since the upload began, the upload fails with `ObjectChanged` and the object of the other stays. A mark object that somebody ended meanwhile gives the same. When others may write the key too, this failure counts as unknown once the last request was sent: the upload can have been stored for a moment.
- `settle` stores a block of its own and commits only that one; Azure then drops all others **[run] [Azure]**. The object that this makes has a mark, counts as missing everywhere, and is deleted. At a key that ends in `.parquet` it is a Parquet file without rows and with only the column `time`: DuckDB lists the container itself, and with one it gives the same answers, while it cannot read a file of one byte **[run]**. Where there is an object already, its own blocks are committed again with its properties, metadata and tier, which also drops the open ones. The object gets a new version, and loses its tags, its encryption scope and its policies; names of metadata come in small letters. One without a list of blocks, as another program can have made it, gets one from its own content. An append or page blob is an error.
- It does so also when no open block is listed. After a DELETE, Azurite lists none and still takes a late commit of them, but no longer after the fence **[run]**. Azure refuses it after the DELETE already, and after the fence too **[Azure]**; the port does not rely on the first, which is not documented.
- A block is refused when its id has another length than the open ones **[run] [Azure]**; the committed ones do not count **[Azure]**. So the block of `settle` takes the length of those that are listed. After a DELETE none are listed; Azurite then takes any length, and the fence still works **[run]**. For Azure only a fence of the same length was asked there. If it is refused all the same, the outcome is unknown and is reported so.
- A mark object can stay: when a server is killed between the two last requests of `settle`, or between the mark object and the content of an empty object or of `put_if`; when the second of these is refused; when an upload is given up and one request of that fails; and when the request for a mark object arrives late. It counts as missing. The next `settle` of that key removes it, and a write replaces it; until a start of the server looks for them, others stay. One that arrives late can end an upload that began since, which then fails with `ObjectChanged`.
- `settle` fails each time for an object in the archive or with a lease, and when the login may not delete or a policy forbids it. In the last two cases the mark object stays: the key counts as missing, and `put_if` or an upload can still replace it if the policy lets them.
- Open blocks of another program, with ids of another length, keep every block of ours away **[run] [Azure]**. `write` and `begin` then look whether they are still there, call `settle` once and begin again. That ends the other program's upload too, also when it is still running, and gives an object at the key a new version with what `settle` loses.
- A small block has the time limits of a small request. When an upload is given up, each request has one try of at most 5 s, because nobody can cancel that.
- An upload has at most 50,000 blocks, the limit of Azure for an object; the small one from its beginning is not one of them.
- A block that arrives twice, long after it was acknowledged, can defeat this. Only something between Arc and Azure that repeats requests can do that. The client of Blood (`http.ClientFetch`) sends a PUT once, also when the connection ends without an answer **[run, without TLS]**. By its source it repeats only a GET or HEAD, once, when nothing of an answer came.

## 5. Differences between backends to keep

Each needs a pinning test.

| Case | Local | S3 |
|---|---|---|
| List prefix `db/a` with `db/a.txt`, `db/a-b/y`, `db/a/x` | a directory: only `db/a/x` **[run]** | a string prefix: all three **[run]** |
| Order of a listing | depth-first by directory: `db/a/x` before `db/a-b/y` **[run]** | by bytes: the reverse **[run]** |
| File name that starts with `.` | hidden from list and level **[run]** | returned **[run]** |
| Level of a key that is a file | error `not a directory` **[run]** | empty **[run]** |
| Read from past the end | empty, no error **[run]** | error, status 416 **[run]** |
| Read from offset -1 | `negative offset: -1` **[run]** | Go: the whole object **[run]**; here refused |
| Size and exists on a directory | directory size and true **[run]** | none and false **[run]** |
| Missing object | `file not found: <key>` **[run]** | `failed to read from S3: ...` **[run]** |
| `.part` names in `list_unusable` | left out | reported |

GCS also refuses negative offsets.

On Azure a listing of uploads that have not ended has only keys without an object. Where one is there, open blocks are not reported. An upload that began before that object can still end after the object is deleted, so whoever ends old uploads must also call `settle` for keys that it deletes and that may have had an upload.

**One check for all of them**: `storage.broken_promises` in `pkg/storage/promises.blood` uses a store as the server does and returns what is wrong, in words. It covers whole objects or none, `settle`, reads that never mix two objects, listings, deletes, names and secrets in error texts. The local store and `S3Storage` pass it in memory, the local store also on disk, `S3Storage` on SeaweedFS and the layer for Azure on Azurite in CI (`scripts/store_promises.py`) **[run]**. A new store has to pass it too. It does not check `write_if` (the program for real stores asks `keeps_conditions`), `adopt`, a wrong size or listings of many pages, and it cannot see what a lost answer, a kill or another process does; the tests of each store do that.

## 6. Support by kind

| | Local | S3, Azure, GCS |
|---|---|---|
| resume, staging calls, adopt, `remove_dir`, `move_object`, `remove_all` | yes | no |
| `copy`, `object_sha`, `sha` in `WriteOpts` | no | yes |
| `write_if_absent` | yes | S3 and Azure only |
| `list_strict` | fails if an entry vanishes during the walk | same as `list` |
| everything else | yes | yes |

## 7. Startup write check

`write_check.go:196`. On by default (`storage.startup_write_check`). It runs before anything writes: write, read back, compare, delete `_arc_write_check/<unix nanoseconds>-<16 hex>.probe`. The body is `arc startup write check <RFC3339 nanoseconds> node=<id> host=<host>\n`.

- 5 attempts, 10 s for each step, waiting 1 s more each time. Only transient failures are retried: of a local disk every error of the system but a full disk, missing rights and a read-only volume. A read that finds nothing counts as transient. The whole check has 2 minutes.
- A failed delete is only reported. Old probes (over 10 minutes) are swept, at most 100 in 15 s.
- Classes: `permission denied`, `bucket or container does not exist`, `transient`, `no space left`, `error`.
- Error: `storage write check: write failed (permission denied): <cause>` **[run]**.
- In the port, `check_writes` finds these things and decides nothing; the app does. It leaves the 10 s for a step to the store: the local one has no limit, as a system call on a local disk cannot be given up.
- A full local disk is tolerated. Any other failure stops the server with `Startup write check failed on the primary store. ` and a hint.
- A stop signal during the check ends the process at once, also while a call into the store hangs. The line `Checking that the primary store takes writes` in the log says where the start is; Go Arc has no such line.

## 8. Health, metrics and the unused circuit breaker

`/health` has, in `storage.<tier>`: `last_write` (`ok` or `failed`), `consecutive_write_failures`, `last_write_ok_at`, `last_write_failed_at` (`internal/api/server.go:535`). They are absent until a write is recorded. A cancelled write, or one whose source body failed, is not counted. In the port `WriteOutcomes` keeps them. The tier also has `backend`, `credentials` and `state`; these are `local`, `none` and `ok` for the local store. The write of the startup check counts, writes of compaction jobs do not on a local disk, where they run in a process of their own. On S3 the server uploads for them, so they count. Failed writes never change `status` or an answer of `/ready`.

Metrics: `arc_storage_writes_total`, `arc_storage_write_bytes_total`, `arc_storage_reads_total`, `arc_storage_read_bytes_total`, `arc_storage_errors_total`, `arc_storage_write_consecutive_failures{tier}`. In the port the layer `Storage.Watched` counts for every store below it, so that no backend counts by itself.

**The port's rule: every write that the store failed is an error in the metrics.** Go's local backend counts a `Write` that fails only from its sync on, so a full disk, the most common case, leaves `arc_storage_errors_total` at 0. As in Go, an upload that its caller gives up is an error there but not in `/health`, and `/health` leaves out files that are moved in (`adopt`). Not counted, as in Go: a name that is refused, and any listing, size or deletion except `delete_staged`. A failed read counts, also of a file that is not there. In the port a reader that is closed early counts as a read, because the store cannot tell why.

**`internal/circuitbreaker` is left out.** Nothing in Go Arc imports it (`git grep` finds only the package itself).

## 9. Configuration

`internal/config/config.go:2901-2929`; validation at 2192-2240. Environment form: `ARC_STORAGE_<KEY>`. The core unit parses these; this unit takes a struct.

Two settings are stricter here, for `storage.*` and `tiered_storage.cold.*`: `s3_ca_cert_file` together with plain HTTP is an error, since nothing would check a certificate, where Go Arc loads the file and sends everything in the clear **[diff]**. And what only DuckDB refuses, such as a control character in a key, is an error that names the section, before anything is opened.

| Key | Default | Key | Default |
|---|---|---|---|
| `storage.backend` | `local` | `storage.azure_connection_string` | empty |
| `storage.local_path` | `./data/arc` | `storage.azure_account_name`, `_account_key` | empty |
| `storage.startup_write_check` | true | `storage.azure_sas_token` | empty |
| `storage.s3_bucket`, `s3_endpoint`, `s3_prefix` | empty | `storage.azure_container`, `_prefix`, `_endpoint` | empty |
| `storage.s3_region` | `us-east-1` | `storage.azure_use_managed_identity` | false |
| `storage.s3_access_key`, `s3_secret_key` | empty | `storage.gcs_bucket`, `gcs_prefix` | empty |
| `storage.s3_use_ssl` / `s3_path_style` | true / false | `storage.gcs_credentials_file` | empty |
| `storage.s3_ca_cert_file` | empty | `storage.gcs_endpoint` | empty |

`minio` means S3 and `azblob` means Azure. An unknown backend: `storage.backend "x" is invalid; must be "local", "s3", "minio", "azure", "azblob", or "gcs"`. When hot and cold are both S3 they must name the same CA file, because DuckDB keeps one.

## 9a. The server with its data on S3

`storage.backend = "s3"` (or `"minio"`). The write-ahead log, the SQLite database, and the locks and copies of compaction stay on the local disk.

- **One server for each bucket and prefix.** Two servers that use the same one are not supported: nothing keeps them apart, and each would delete, replay or finish what the other is working on.
- **Compaction** works as on a local disk; what differs is in section 5.2 of `compaction.md`. Each job copies its files to `compaction.temp_directory`, which needs room for the old files and the new one, for as many jobs as `compaction.max_concurrent`. A job looks for that room before it begins, but not at what the others still need; one that finds too little fails and is tried in a later cycle. Jobs that an earlier server left unfinished, Go Arc too, are ended after the start.
- **Backups** of data on S3 go to `backup.local_path` ([backup.md](backup.md), "Data on S3"). Restoring to S3 is not there yet.
- **At the start** the server writes and reads a small object (`storage.startup_write_check`), and begins an upload and ends it, always. It does not start when one of these fails, when the certificate is not trusted, or when the bucket cannot be reached: later it would acknowledge rows that it cannot store. When the object of the check cannot be deleted, it only warns. Go does not try uploads **[diff]**.
- **Rights** that the keys need: `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket`, `s3:ListBucketMultipartUploads` and `s3:AbortMultipartUpload`. Only SeaweedFS was tried, from 4.52 on; AWS and MinIO were not.
- **Unfinished uploads**: set a rule for the bucket that ends incomplete multipart uploads after some days (on AWS `AbortIncompleteMultipartUpload` with `DaysAfterInitiation`). When the server is killed or the store goes away in the middle of an upload, the upload can stay open there.
  - No object comes from it, so queries never see it. But parts that were sent take up space and can cost money, and a list of objects does not show them.
  - With the write-ahead log on, recovery ends the open uploads to the files that it looks for. With the log off nobody looks for the files of a flush, so their uploads stay until the database is deleted or the rule ends them.
  - The rule must only end incomplete uploads. One that lets objects expire would delete data. Give it a few days, so that it never ends a large upload that is still running.
- **Keys** come from `s3_access_key` and `s3_secret_key`, else from `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`. They are never mixed: one key without the other stops the start, and a token from the environment is not used with keys from the settings. Fixed keys that expire are not renewed: from then on flushes and queries fail with the store's answer, and rows stay in the log until a start with new keys. Without fixed keys they come from a source of the environment (section 4):
  - **At the start** the server asks for up to 60 s, before it opens DuckDB, and then stops with a message that names each source and why it gave nothing. A fault that another try cannot mend stops it at once. Go does not wait: without `storage.startup_write_check` it starts, and lets DuckDB look for keys **[diff]**.
  - **While it runs** it asks for new keys ten minutes before the end, or after half of what is left when that is less, and every 50 minutes at least. In the last ten minutes it asks every minute at least when the source has nothing new. Go asks once a minute at most **[diff]**. DuckDB gets new keys first, then the writes.
  - **A query keeps the keys it began with** **[run]**, so it fails with 503 when they end before it does, and works when it is sent again. How long they last by then depends on the source: ten minutes if it makes new keys early enough, less if it makes them shortly before the end.
  - **When that fails** the old keys are used until they end. Tries follow after 30 s, then after twice as long each time up to five minutes, but always once more before the end. Once the keys have ended, writes and queries fail as when the store is away (below), tries follow every minute at least, and all goes on by itself with the first new keys **[run]**. The log has one line for each change of the state; Go has one for each error **[diff]**.
  - **`/health`** has for the hot store `credentials` (`static_keys`, or `sdk_managed` for these sources), `state` (`ok`, `degraded`, `expired`), `source`, `expires_at`, `last_refresh` and `consecutive_errors`. It stays 200. Keys from the environment are `static_keys`; Go calls them `sdk_managed` **[diff]**. With `server.storage_credentials_fail_ready = true` the three `/ready` routes answer 503 with the reason `storage_credentials_expired` while the state is `expired`; the default is `false`.
  - `scripts/s3_keys.py` tests this with keys that live for seconds. It was not tried on AWS.
- **What the store says** about a refused request can repeat the key. Clients and the log get the status and the code from DuckDB's errors, without the store's message. **[diff]**
- **Proxies.** Writes never use one. curl, which queries use, does: `https_proxy`, `HTTPS_PROXY`, `all_proxy` and `ALL_PROXY` for HTTPS, `http_proxy` and the last two for HTTP. The server does not start while one of these is set. Go starts **[diff]**.
- **`s3_use_ssl`** must be clearly on or off, since text that reads as "off" by mistake would send data in the clear. A scheme in the endpoint wins. An endpoint with a path is refused, because DuckDB cannot use it. **[diff]**
- **Certificates** are always checked, for writes and for queries. `s3_ca_cert_file` names the only ones to trust instead of the system's; a relative path is taken from the working directory. The file must hold certificates in PEM form and nothing else.
- **`httpfs`**: see [query.md](query.md). The server does not download it, and does not start without it, except for a cold store while tiering is off.
- **While the store is away** writes are answered with 204 when the log is on, because the rows are in it; `flush` answers 500 and queries 503. The maintenance of the log stores the rows once the store is back, by default within five minutes. Each row is there once, also when the store did what was asked and its answer was lost **[run]**: `scripts/kill_server.py` with `S3=1` kills the server under writes while one answer in ten is lost. Without the log those rows are lost.
- **Open**: names in the bucket that no key can have are only reported when their database is deleted.

## 10. What Blood 0.0.28 gives us

**Local: nothing is missing [run].** Exclusive create with a mode, full fsync, directory fsync, rename, hard link that fails with `Exists`, append, file ids for the case probe. Traps:

- `Fs.write_durable` creates 0644 files and does not say whether the rename happened. We compose the steps ourselves.
- `.Append` creates a missing file **[run]**, so a resume must check the `.part` first.
- `Fs.list` leaves out names that are not UTF-8. Use `list_lossless`, so `list_unusable` can report them.

**S3: possible with `http`, `tls`, `xml` and `std` only [run].** A probe signed its own requests (SigV4 on `std.crypto.hmac_sha256`) and did bucket create and check, put, put if absent, get, range, head, list, level, copy, batch delete, delete, multipart (4 parts of 16 MiB) and abort, all with the right answers. A 63 MiB ranged read streamed in chunks of at most 16 KiB. HTTPS with a private CA works through our own `std.sys.TlsRoots` layer, and without that CA it fails as `UnknownCa`.

| Gap | Effect | Answer |
|---|---|---|
| **`s3.sigv4` is not in 0.0.28.** It exists only in newer Blood source | the package cannot be added | `pkg/arc_s3` signs. Its tests expect what `aws-sdk-go-v2` gives for the same requests **[run]** |
| A request body must be in memory | one PUT cannot stream | hold up to 16 MiB for each part of a multipart upload |
| TLS 1.3 only | a store or proxy that offers only TLS 1.2 cannot be used over HTTPS | recorded difference; Go Arc accepts 1.2 |
| `tls.Unaudited` is marked not for production | the app must choose another TLS layer | `tls.awslc`, provided by `app`. It links and works in one binary with the static DuckDB, accepts a private CA and refuses an unknown one, on macOS arm64 and Linux arm64 **[run]**. x86-64 was not run. |
| No credential chain | only explicit keys and `AWS_*` variables in the server | web identity, fixed keys of a profile, containers and IMDSv2 (sections 4 and 9a). No SSO, no roles in profiles, no `credential_process` |
| No RS256 (RSA PKCS#1 v1.5) signing, in `crypto.awslc` either | a GCS service-account key file cannot sign its token request | GCS starts with metadata-server credentials. A configured key file stops the server at startup with a clear message |

The `http` client defaults to an 8 MiB response limit and 60 s in total; both must be set for each request. It refuses private addresses and plain HTTP unless `allow_private_ips` and `allow_http` are set, which self-hosted S3 endpoints need.

SeaweedFS traps for tests **[run]**: with the default volume count it answers 500 to uploads after a few objects, so set `-volume.max=60`, and the first uploads can still fail while it creates volumes. After a write attempt to a missing bucket, that bucket stopped being reported as missing, so missing-bucket tests must not write to it first.

## 11. Needed from other units

- **core**: the parsed storage configuration, for hot, cold and backup stores; a logger; counters and the consecutive-failures gauge; the node id for the probe body.
- **app**: `http.Client` with the two `allow_` flags, `tls.awslc`, and a call to the write check before any writer starts.
- **query**: owns the DuckDB secret and `httpfs` settings. It reads `StoreInfo.root` and calls `storage_glob`.
- **ingest, compaction, lifecycle, wal**: confirm that section 1 covers their calls. Listings return keys relative to the configured prefix.

## 12. Slices

1. Key contract, prefixes, `storage_glob`, file names. Pure, with the tables above as tests.
2. The service and the local layer: write, streamed write, read, size, exists, listings, delete, batch delete, name spelling, directory cache and races. **Slices 1 and 2 are done.**
3. Startup write check, write health, metrics. **Done**, also in the server. Go Arc checks the destination of its backups too when it starts, which adds a write and a read to the metrics; here that comes with the backup unit.
4. Local: if absent, resume and the other staging calls, move. (`adopt`, `remove_dir`, `sync`, `list_staged`, `delete_staged` and `list_unusable` are done.)
5. S3, in small steps: signing and addresses (`pkg/arc_s3`, **done**); client, errors, retries, single put, reads, listings, deletes and multipart (**done**); the layer in `pkg/arc_s3`; private CA; DuckDB; the server (**done**). Open: roles of machines and pods.
6. S3: server-side copy, if absent.
7. Azure (section 4a): logins, addresses, signatures, the client, uploads that cannot appear later (`pkg/arc_azure`) and the layer (`pkg/remote_storage`), **done**. The rest is on hold: [on-hold.md](../on-hold.md).
8. GCS: metadata-server credentials. A key file fails at startup (section 10). On hold: [on-hold.md](../on-hold.md).
9. Overlap check and the retired-file delete journal, when backup and compaction need them.

Slice 7 is tested with the emulator Azurite; only the answers marked **[Azure]** come from a real account; slice 8 needs a fake of its own. S3 runs in CI against SeaweedFS, as in Go Arc.

## One server for each directory

`app/one_server.blood`. A server locks `.arc-server.lock` in `storage.local_path`, and in `wal.directory` when the log is on and lies elsewhere. With data on S3 it is `compaction.temp_directory` instead of the first one. It does so before it reads or changes files there, and keeps both until its process ends. Only `auth.db_path`, which can lie there too, is looked at before, and again after. **[diff]**

- **Why.** A second server would replay the log that the first one still writes, so rows would be stored twice. It would also go by lists of files in cold storage from before the first one changed them: rows missing in answers, or twice.
- **A server that finds the directory taken waits**, when it has another port or address, as in a container of its own. With the same one it ends at once. It waits because that is the usual case when a container is replaced. It says so in the log at once. The limit is what a stop takes at most while disk and stores answer ([server.md](server.md), section 10): 1.5 x `server.shutdown_timeout` + 40 s, which is 85 s by default, and 15 s more with the Iceberg export. It goes by its own setting, not by that of the other server. Then it ends with exit code 1 and says what to do. SIGTERM ends the wait. While it waits its port is not open, so a probe that may kill it has to allow for that time.
- **Stop the old server first, then start the new one.** A system that stops the old one only when the new one is ready never gets there: in Kubernetes use the strategy `Recreate`.
- **The system frees the lock** when the process ends, also after a kill. The file stays and means nothing. There is no process id in it.
- **Processes that the server starts do not inherit it.** A compaction job that outlives its server has locks of its own, which keep the files for it ([compaction.md](compaction.md), section 5.1): the next server starts and takes writes, and a query gets a right answer, or a 503 as long as that job leaves it open which files count. A process that reads a Parquet import writes only to a directory of its own.
- **`arc compact` by hand** refuses while a server has the lock. It does not keep it: a server that starts during the job takes writes, and its queries wait, as before.
- **File systems.** The lock is `flock`. Where the system refuses it, the server does not start, and says why. Some network drives accept it and keep it only within one machine, such as NFS mounted with `nolock` or `local_lock`. Nothing can tell that from a lock that works, so there only the order above protects the data. Network drives have not been tried.
- **Not covered:** two servers with different directories and the same `auth.db_path`, and two servers on one bucket and prefix.

## Before another server uses this directory

Start this server once and stop it cleanly. Then check two things:

- `_compaction_state/` has no file that ends in `.json`. Such a file is an open job, which can leave rows in storage twice. The server finishes open jobs while it runs, not when it stops, and waits for running queries first. If one is left, let the server run longer. When it stays, the log says why.
- The directory of the write-ahead log has no file that ends in `.wal`. Such a file has rows that are not in storage yet. The server stores them while it runs and when it stops. If one is left, start and stop the server again; when it stays, the log says why. A file that ends in `.failed` was set aside because part of it cannot be read; rows can be only there.
