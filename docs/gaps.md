# What Go Arc has and this port does not

Go Arc at `047188b2` against this port at `16ebfe31`. The first list is written by hand, in the order of what a user would miss most. The tables behind it come from both sources and from both running servers:

```
python3 scripts/gaps.py --go-repo GO_ARC_CHECKOUT --go GO_BINARY --bin target/arc --license LICENSE_FILE
```

It rewrites the parts between the markers, and puts the full lists into `target/gaps/`. Each route is asked for without a token and with tokens that may only read, write or delete; the port is started once for each setting, with another value than the default. Without a license the routes that need one cannot be told apart. It starts what was built, so build `target/arc` from the same commit. Settings are tried one at a time, with one value and without a license, so what only a combination does is not seen. What the script cannot see either is whether a route does all that Go Arc's does: that is what the [conformance cases](spec/conformance.md) are for, and the differences that are meant are marked **[diff]** in the specs.

**Left out on purpose**, and so not listed: clustering with its re-homing and reconciliation, Flight SQL, edge sync, telemetry, the FIPS build, and ready-made binaries.

**Coming from Go Arc:** a data directory that lists files in cold storage, or whose `arc.db` has the index of Go Arc's tiering, stops the start with a text that says what to do. Work: tiering, with [#260](https://github.com/Basekick-Labs/arc-blood/pull/260).

**On hold:** RBAC ([#108](https://github.com/Basekick-Labs/arc-blood/pull/108)).

## In the order of what a user would miss

"Work" names a pull request or the unit that is at it. "Nobody" means that no unit has it as its task.

| # | What | What happens today | Work |
|---|---|---|---|
| 1 | **Restoring `arc.db` and the configuration** from a backup | `POST /api/v1/backup/restore` restores the data. It answers 501 when the backup has one of these and the request does not turn it off; Go Arc can restore them. An `arc.db` that Go Arc has staged is applied at the start. 4 entries of the conformance table below wait for it | backup, next |
| 2 | **Prometheus remote write**, `POST /api/v1/write/prometheus` | 404. 7 cases are recorded, and the four metrics for it stay 0 | [on hold](on-hold.md#prometheus-remote-write) |
| 4 | **Azure Blob Storage and Google Cloud Storage** for the data | the start is refused | [on hold](on-hold.md#azure-blob-storage). Azure: the storage layer is there and tested, but not in the server |
| 5 | **Moving files to cold storage**: `/api/v1/tiering/migrate` and `/reconcile`, also by the schedule | the code is there and switched off ([#305](https://github.com/Basekick-Labs/arc-blood/pull/305)): nothing is moved. Queries read files that are in cold storage on S3 | tiering, with lifecycle: retention and deletes for these files, and their lists in backups. Azure and GCS as cold store: [on hold](on-hold.md#azure-blob-storage) |
| 6 | **Iceberg**: export, REST catalog, AWS Glue | `iceberg.enabled` stops the start. The export and the catalog are in the server, and only its build for tests can turn them on | iceberg: publishing before files are deleted, then the server. Tables on S3 and Glue after that |
| 7 | **`license.key`**: activation with the license server, and the renewals | a warning at the start; only `license.file_path` gives a license | not planned |
| 9 | **Rows twice after a replay of the write-ahead log** | Mostly closed: each file of a replay counts on its own, and no replay before the store has said whether the file is there. Open are a kill before the log could note a file, which needs a log disk that is full or stuck, and columnar entries without times ([spec](spec/ingest.md#4a-write-ahead-log)) | nobody |
| 10 | **Backups to S3, Azure or GCS**, and named targets | settings for it stop the start. Data on S3 can be backed up to a local directory | [on hold](on-hold.md#backups-to-object-stores-and-named-targets) |
| 14 | **Only TLS 1.3**: for clients of the server, for S3 and for MQTT brokers | a client or store that has only TLS 1.2 cannot connect. Go Arc takes 1.2 | nobody: Blood has no 1.2 |
| 15 | **MQTT** over `ws://` and `wss://`, with client certificates, or without a check of the broker's | such a subscription is refused, with the reason | nobody: the last two need Blood's TLS client |
| 16 | **DuckDB extensions**, `database.extensions` | stops the start | nobody |
| 19 | **Cache for files on S3**, `query.enable_s3_cache` | no effect, and the start says so: DuckDB's own cache, which both have, does this work. What is missing is a cache with a limit of its own in size and time ([spec](spec/query.md)) | not planned |
| 20 | **Looking into the process**: `/api/v1/debug/memstats`, `/free-os-memory`, and pprof with `ARC_DEBUG_PPROF` | 404. What DuckDB uses is in `/api/v1/debug/duckdb-memory`, and how much the process holds in `/metrics`. Missing is what DuckDB has freed and its allocator keeps (Linux), and resident memory by kind; the rest is about Go's runtime ([spec](spec/core.md)) | nobody |
| 22 | **Parquet**: pages of version 2, page index, no statistics | version 1 is written, and the start says so when one of them is set. Readers do not notice | nobody: needs Blood's `parquet` |
| 23 | **Imports at the same time**: `ingest.import_write_concurrency` = 0, the default | one import at a time. Go Arc takes the number from memory and cores. The start says so. Large uploads that have no room beside the others wait before they are read, which Go Arc doesn't do: over slow lines, with a raised `server.read_timeout`, they may come in one after the other, and some get a 503 | imports: memory of one import first, then the default |
| 25 | **Memory for queries** when `database.memory_limit` isn't set | as Go Arc from 7.5 GiB of memory up. Below that less than the four fifths of Go Arc, to leave room for imports and writes, which ended the server at 4 GB beside heavy queries: 2.5 GiB of 4, 0.8 GiB of 2. At 2 GB, imports of Parquet files of 300 MB beside heavy queries still end the server, as before. The start says how much | on purpose |

Smaller ones. Nobody is at them:

- `query.cancel_on_client_disconnect = false`: a query always ends with its client. The start says so.
- `delete.time_pruning`, `ingest.shard_count`: the start says that they have no effect when they are set. That a delete reads the files that a query with the same WHERE reads is meant.
- `query.empty_range_anchor_scan`, experimental in Go Arc. The start says so when it is set.
- Deleting single rows from a file in cold storage: neither Go Arc nor this port can; the file has to match whole.
- A data directory whose files Go Arc has moved to cold storage cannot be opened: the start refuses and says so. The other direction works.
- Once `arc.db` can be restored (number 1 above): `merge` and `replace` have one more check, for the windows of continuous queries ([spec](spec/backup.md), section 6). `append` does without it.
- Backups do not contain the lists of files in cold storage yet, so after a total loss a backup cannot be restored on a server that has moved files.
- A proxy variable such as `https_proxy` stops the start with data on S3, and MQTT does not use `all_proxy`.
- `database.max_connections` is at most 64. The start says so.
- The warning that Arc started without a configuration file, so that backups have none.
- The warning for Arrow dictionaries of more than 65,536 words.
- Deleting many objects with one request on Azure.
- A cast to a type with an ENUM inside, such as `x::ENUM('a', 'b')[]` or `x::STRUCT(e ENUM('a', 'b'))`: 400, because DuckDB cannot hand over the parsed statement. A cast to the ENUM itself, and columns of such types, work.
- Object stores: no SSO, `credential_process` or roles in AWS profiles.

## What is set without an effect

Each setting was given another value, one at a time. "Reads it" says that code of the port looks at the value, not that everything it should do is done. Keys of what is left out on purpose are not here.

<!-- begin settings: written by scripts/gaps.py -->

| What happens when it is set | Keys |
|---|---|
| **No effect, and nothing says so** | none |
| No effect or a part of it, and the start says so | `continuous_query.enabled`, `delete.time_pruning`, `ingest.data_page_version`, `ingest.shard_count`, `ingest.write_page_index`, `ingest.write_statistics`, `license.key`, `query.cancel_on_client_disconnect`, `query.empty_range_anchor_scan`, `query.enable_s3_cache`, `query.file_time_pruning_margin_seconds`, `tiered_storage.enabled` |
| The start is refused | `backup.default_target`, `backup.target_names`, `database.extensions`, `iceberg.enabled`, `iceberg.glue.enabled`, `iceberg.rest_catalog_enabled`, `storage.backend` |
| Only checked or shown, by itself without an effect | `tiered_storage.default_hot_max_age_days`, `tiered_storage.migration_timeout` |
| No effect, belongs to `iceberg.enabled` | `iceberg.catalog_db_path`, `iceberg.cold_rescan_interval`, `iceberg.export_lag_table_series`, `iceberg.glue.catalog_id`, `iceberg.glue.region`, `iceberg.glue.sync_interval`, `iceberg.ingest_append_enabled`, `iceberg.ingest_export_concurrency`, `iceberg.ingest_export_interval`, `iceberg.layout`, `iceberg.load_export_min_interval`, `iceberg.min_version_age`, `iceberg.namespace_migration_dry_run`, `iceberg.namespace_prefix`, `iceberg.orphan_sweep_enabled`, `iceberg.reconcile_concurrency`, `iceberg.reconcile_interval`, `iceberg.retain_snapshots`, `iceberg.warehouse` |
| No effect, belongs to `query.enable_s3_cache` | `query.s3_cache_size`, `query.s3_cache_ttl_seconds` |
| No effect, belongs to `storage.backend` | `storage.azure_account_key`, `storage.azure_account_name`, `storage.azure_connection_string`, `storage.azure_container`, `storage.azure_endpoint`, `storage.azure_prefix`, `storage.azure_sas_token`, `storage.azure_use_managed_identity`, `storage.gcs_bucket`, `storage.gcs_credentials_file`, `storage.gcs_endpoint`, `storage.gcs_prefix` |
| No effect, belongs to `tiered_storage.cold.enabled` | `tiered_storage.cold.azure_account_key`, `tiered_storage.cold.azure_account_name`, `tiered_storage.cold.azure_connection_string`, `tiered_storage.cold.azure_container`, `tiered_storage.cold.azure_endpoint`, `tiered_storage.cold.azure_prefix`, `tiered_storage.cold.azure_sas_token`, `tiered_storage.cold.azure_use_managed_identity`, `tiered_storage.cold.gcs_bucket`, `tiered_storage.cold.gcs_credentials_file`, `tiered_storage.cold.gcs_endpoint`, `tiered_storage.cold.gcs_prefix` |
| No effect in Go Arc either, or only in a cluster | `cache.default_ttl`, `cache.enabled`, `cache.max_size_mb`, `compaction.completion_dir`, `compaction.completion_orphan_timeout_ms`, `compaction.completion_watcher_interval_ms`, `database.enable_wal` |
| The port reads it | the other 148 |

<!-- end settings -->

## Headers

<!-- begin headers: written by scripts/gaps.py -->

Names of headers in Go Arc's source and nowhere in the port's: `x-prometheus-remote-write-version`.

No request with such a header is answered differently.

<!-- end headers -->

## Metrics

Both servers show the same names. So a dashboard loads, but an alert on a metric that nothing changes stays silent. Apart from the features above, these matter for alerts: `arc_compaction_manifests_parked_unparseable_total` (the port does set such files aside, and logs it), `arc_ingest_flush_failure_latch_age_seconds`, `arc_storage_unaddressable_files`, `arc_backup_skipped_files`. Work: compaction, ingest, storage and backup, in this order. `arc_goroutines` and `arc_gc_cycles_total` are about Go's runtime.

The port adds some that Go Arc does not have, each absent while it is 0. One is for writes: `arc_ingest_late_answers_total` counts answers that were held back because storage had too much to take ([ingest.md](spec/ingest.md)). When it rises, storage is the bottleneck.

<!-- begin metrics: written by scripts/gaps.py -->

Shown by both, and moved by the jobs only in Go Arc (Iceberg, which is on only there, is left out): `arc_gc_cycles_total`, `arc_goroutines`. Fields of `/api/v1/metrics` that only Go Arc has: none.

Shown by the port, but nothing in its source ever changes them, without those that are only for a cluster, edge sync or Flight SQL: `arc_backup_skipped_files`, `arc_compaction_copy_fallback_total`, `arc_iceberg_export_backlog_files_total`, `arc_iceberg_export_lag_seconds`, `arc_iceberg_export_pending_seconds`, `arc_iceberg_ingest_append_fallbacks_total`, `arc_iceberg_ingest_append_files_total`, `arc_iceberg_ingest_appends_total`, `arc_iceberg_load_fresh_total`, `arc_iceberg_vanished_passes_total`, `arc_ingest_ambiguous_writes_abandoned_total`, `arc_ingest_ambiguous_writes_recorded_total`, `arc_ingest_ambiguous_writes_removed_total`, `arc_ingest_future_stamped_rows_total`, `arc_ingest_wait_visible_over_resolved_total`, `arc_prometheus_remote_write_bytes_total`, `arc_prometheus_remote_write_errors_total`, `arc_prometheus_remote_write_records_total`, `arc_prometheus_remote_write_requests_total`, `arc_query_file_time_pruning_anomalous_kept_total`, `arc_query_file_time_pruning_cap_fallback_total`, `arc_query_file_time_pruning_expanded_total`, `arc_query_file_time_pruning_files_dropped_total`, `arc_query_file_time_pruning_files_listed_total`, `arc_query_file_time_pruning_nothing_dropped_total`, `arc_query_file_time_pruning_passes_total`, `arc_query_file_time_pruning_zero_survivors_total`, `arc_storage_invalid_path_quarantined_total`, `arc_storage_unaddressable_files`, `arc_tiering_cold_rows_missing_objects`, `arc_tiering_cold_rows_missing_objects_hot_copy`.

<!-- end metrics -->

## Log lines

The lines are JSON with the same fields, but **mostly other words**: an alert on a text of Go Arc has to be rewritten.

<!-- begin log: written by scripts/gaps.py -->

Go Arc's source has 1177 messages of the levels warn, error and fatal; 123 of them are in the port word for word. From the jobs, Go Arc logs 145 different messages of level info or above, the port 47, and 34 are the same.

<!-- end log -->

| Go Arc | The port |
|---|---|
| `Flush failed; rows remain in the WAL and are replayed by …`, `Flush failed; rows without a WAL copy were lost` | `A flush failed: rows are not stored` |
| `Arrow JSON query failed`, `Arrow query execution failed` and others, one for each route | `Request error` or `HTTP request error` |
| `Compaction job failed` | `Compaction failed`; before a try with fewer files `A compaction job failed. A smaller one may succeed` |
| `Arc started without a config file: …` | none |
| `Authentication is DISABLED - all endpoints are public` | the same |

## Conformance cases that wait

Cases that are recorded from Go Arc and do not run against the port. `delete/time-in-the-path` stays so on purpose. Those with `+live` also need the Go server in the same run.

<!-- begin cases: written by scripts/gaps.py -->

| Case | About |
|---|---|
| `backup/restore-tokens` | arc.db is replaced at the next start: a revoked token works again, a later one does not |
| `backup/restore-config` | the configuration file, with a copy of the one before |
| `backup/staged-by-the-other` | one engine stages arc.db, the other applies it |
| `backup/staged-by-the-other+live` | one engine stages arc.db, the other applies it |
| `delete/time-in-the-path` | what Go Arc does: it reads only files whose path is in the time range of the clause. Stays todo: the port reads the files that a query reads, see time-in-the-path-off |
| `prometheus/write` | series, labels, special values, staleness markers and times |
| `prometheus/dropped-series` | a series that cannot be stored is named, and the others are written |
| `prometheus/refusals` | headers, Snappy blocks and protobuf that are refused |
| `prometheus/access-and-counters` | who may write, and what the metrics count |
| `prometheus/type-conflict` | a measurement that line protocol wrote with other types |
| `prometheus/limits` | the decoded size, and labels repeated in every sample, count against server.max_payload_size |
| `prometheus/log` | rows that only the write-ahead log holds when the server is killed |

<!-- end cases -->

What no case covers yet is listed in [conformance.md](spec/conformance.md).

## Routes

<!-- begin routes: written by scripts/gaps.py -->

| Method | Route | Who may use it | In the port |
|---|---|---|---|
| GET | `/api/v1/audit/logs` | admin | yes |
| GET | `/api/v1/audit/stats` | admin | yes |
| POST | `/api/v1/auth/cache/invalidate` | admin | yes |
| GET | `/api/v1/auth/cache/stats` | admin | yes |
| GET | `/api/v1/auth/tokens` | admin | yes |
| POST | `/api/v1/auth/tokens` | admin | yes |
| DELETE | `/api/v1/auth/tokens/:id` | admin | yes |
| GET | `/api/v1/auth/tokens/:id` | admin | yes |
| PATCH | `/api/v1/auth/tokens/:id` | admin | yes |
| POST | `/api/v1/auth/tokens/:id/revoke` | admin | yes |
| POST | `/api/v1/auth/tokens/:id/rotate` | admin | yes |
| GET | `/api/v1/auth/verify` | any token | yes |
| GET | `/api/v1/backup` | admin | yes |
| POST | `/api/v1/backup` | admin | yes |
| DELETE | `/api/v1/backup/:id` | admin | yes |
| GET | `/api/v1/backup/:id` | admin | yes |
| POST | `/api/v1/backup/restore` | admin | the data; **501** for `arc.db` and the configuration |
| GET | `/api/v1/backup/status` | admin | yes |
| GET | `/api/v1/backup/targets` | admin | yes |
| POST | `/api/v1/backup/targets/check` | admin | yes |
| GET | `/api/v1/compaction/candidates` | admin | yes |
| GET | `/api/v1/compaction/cycles` | admin | yes |
| GET | `/api/v1/compaction/cycles/:id` | admin | yes |
| GET | `/api/v1/compaction/history` | admin | yes |
| GET | `/api/v1/compaction/jobs` | admin | yes |
| DELETE | `/api/v1/compaction/misfiled` | admin | yes |
| GET | `/api/v1/compaction/misfiled` | admin | yes |
| GET | `/api/v1/compaction/stats` | admin | yes |
| GET | `/api/v1/compaction/status` | admin | yes |
| DELETE | `/api/v1/compaction/too-wide` | admin | yes |
| GET | `/api/v1/compaction/too-wide` | admin | yes |
| POST | `/api/v1/compaction/trigger` | admin | yes |
| GET | `/api/v1/continuous_queries` | admin | yes |
| POST | `/api/v1/continuous_queries` | admin | yes |
| DELETE | `/api/v1/continuous_queries/:id` | admin | yes |
| GET | `/api/v1/continuous_queries/:id` | admin | yes |
| PUT | `/api/v1/continuous_queries/:id` | admin | yes |
| POST | `/api/v1/continuous_queries/:id/execute` | admin | yes |
| GET | `/api/v1/continuous_queries/:id/executions` | admin | yes |
| GET | `/api/v1/databases` | read | yes |
| POST | `/api/v1/databases` | admin | yes |
| GET | `/api/v1/databases/:database/measurements/:measurement/schema` | read | yes |
| POST | `/api/v1/databases/:database/measurements/:measurement/schema/rebuild` | admin | yes |
| DELETE | `/api/v1/databases/:name` | admin | yes |
| GET | `/api/v1/databases/:name` | read | yes |
| GET | `/api/v1/databases/:name/measurements` | read | yes |
| GET | `/api/v1/debug/duckdb-memory` | admin | yes |
| POST | `/api/v1/debug/free-os-memory` | admin | **no** |
| GET | `/api/v1/debug/memstats` | admin | **no** |
| POST | `/api/v1/delete` | admin | yes |
| GET | `/api/v1/delete/config` | admin | yes |
| GET | `/api/v1/governance/policies` | admin | yes |
| POST | `/api/v1/governance/policies` | admin | yes |
| DELETE | `/api/v1/governance/policies/:token_id` | admin | yes |
| GET | `/api/v1/governance/policies/:token_id` | admin | yes |
| PUT | `/api/v1/governance/policies/:token_id` | admin | yes |
| GET | `/api/v1/governance/usage/:token_id` | admin | yes |
| POST | `/api/v1/import/csv` | admin | yes |
| POST | `/api/v1/import/lp` | admin | yes |
| POST | `/api/v1/import/parquet` | admin | yes |
| GET | `/api/v1/import/stats` | any token | yes |
| POST | `/api/v1/import/tle` | admin | yes |
| GET | `/api/v1/logs` | admin | yes |
| GET | `/api/v1/measurements` | read | yes |
| GET | `/api/v1/metrics` | any token | yes |
| GET | `/api/v1/metrics/endpoints` | any token | yes |
| GET | `/api/v1/metrics/memory` | any token | yes |
| GET | `/api/v1/metrics/query-pool` | any token | yes |
| GET | `/api/v1/metrics/timeseries/:type` | any token | yes |
| GET | `/api/v1/mqtt/health` | admin | yes |
| GET | `/api/v1/mqtt/stats` | admin | yes |
| GET | `/api/v1/mqtt/subscriptions` | admin | yes |
| POST | `/api/v1/mqtt/subscriptions` | admin | yes |
| DELETE | `/api/v1/mqtt/subscriptions/:id` | admin | yes |
| GET | `/api/v1/mqtt/subscriptions/:id` | admin | yes |
| PUT | `/api/v1/mqtt/subscriptions/:id` | admin | yes |
| POST | `/api/v1/mqtt/subscriptions/:id/pause` | admin | yes |
| POST | `/api/v1/mqtt/subscriptions/:id/restart` | admin | yes |
| POST | `/api/v1/mqtt/subscriptions/:id/start` | admin | yes |
| GET | `/api/v1/mqtt/subscriptions/:id/stats` | admin | yes |
| POST | `/api/v1/mqtt/subscriptions/:id/stop` | admin | yes |
| DELETE | `/api/v1/queries/:id` | admin | yes |
| GET | `/api/v1/queries/:id` | admin | yes |
| GET | `/api/v1/queries/active` | admin | yes |
| GET | `/api/v1/queries/history` | admin | yes |
| POST | `/api/v1/query` | read | yes |
| GET | `/api/v1/query/:measurement` | read | yes |
| POST | `/api/v1/query/arrow` | read | yes |
| POST | `/api/v1/query/estimate` | read | yes |
| POST | `/api/v1/query/msgpack` | read | yes |
| GET | `/api/v1/retention` | admin | yes |
| POST | `/api/v1/retention` | admin | yes |
| DELETE | `/api/v1/retention/:id` | admin | yes |
| GET | `/api/v1/retention/:id` | admin | yes |
| PUT | `/api/v1/retention/:id` | admin | yes |
| POST | `/api/v1/retention/:id/execute` | admin | yes |
| GET | `/api/v1/retention/:id/executions` | admin | yes |
| GET | `/api/v1/schedulers` | any token | yes |
| POST | `/api/v1/schedulers/cq/reload` | admin | yes |
| POST | `/api/v1/schedulers/retention/trigger` | admin | yes |
| GET | `/api/v1/tiering/files` | admin | yes |
| POST | `/api/v1/tiering/migrate` | admin | yes |
| GET | `/api/v1/tiering/policies` | admin | yes |
| DELETE | `/api/v1/tiering/policies/:database` | admin | yes |
| GET | `/api/v1/tiering/policies/:database` | admin | yes |
| PUT | `/api/v1/tiering/policies/:database` | admin | yes |
| GET | `/api/v1/tiering/policies/:database/effective` | admin | yes |
| POST | `/api/v1/tiering/reconcile` | admin | yes |
| POST | `/api/v1/tiering/scan` | admin | yes |
| GET | `/api/v1/tiering/stats` | admin | yes |
| GET | `/api/v1/tiering/status` | admin | yes |
| POST | `/api/v1/write/line-protocol` | write | yes |
| POST | `/api/v1/write/line-protocol/flush` | admin | yes |
| GET | `/api/v1/write/line-protocol/health` | any token | yes |
| GET | `/api/v1/write/line-protocol/stats` | any token | yes |
| POST | `/api/v1/write/msgpack` | write | yes |
| GET | `/api/v1/write/msgpack/spec` | any token | yes |
| GET | `/api/v1/write/msgpack/stats` | any token | yes |
| POST | `/api/v1/write/prometheus` | write | **no** |
| POST | `/api/v1/write/tle` | write | yes |
| GET | `/api/v1/write/tle/stats` | any token | yes |
| POST | `/api/v2/write` | write | yes |
| GET | `/health` | anyone | yes |
| ALL | `/iceberg/*` | read | **no** |
| GET | `/iceberg/v1/config` | read | **no**: written, but the server does not have it |
| GET | `/iceberg/v1/namespaces` | read | **no**: written, but the server does not have it |
| GET | `/iceberg/v1/namespaces/:namespace` | read | **no**: written, but the server does not have it |
| GET | `/iceberg/v1/namespaces/:namespace/tables` | read | **no**: written, but the server does not have it |
| GET | `/iceberg/v1/namespaces/:namespace/tables/:table` | read | **no**: written, but the server does not have it |
| GET | `/iceberg/v1/namespaces/:namespace/views` | read | **no**: written, but the server does not have it |
| GET | `/iceberg/v1/namespaces/:namespace/views/:view` | read | **no**: written, but the server does not have it |
| GET | `/metrics` | any token | yes |
| GET | `/ready` | anyone | yes |
| GET | `/ready/read` | anyone | yes |
| GET | `/ready/write` | anyone | yes |
| POST | `/write` | write | yes |

<!-- end routes -->
