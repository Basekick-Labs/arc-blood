# Configuration keys

Generated from Go Arc `047188b2` by running `setDefaults` (`internal/config/config.go:2844-3380`) and printing every key.
The loader and its rules are in [core.md](core.md). "Line" is in `config.go`; `helper` means a helper function sets the default.
Keys of `backup.targets.*` are built per target and are not listed. Every variable is `ARC_` plus the key in upper case with `.` as `_`.


## audit_log (audit)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `audit_log.enabled` | `ARC_AUDIT_LOG_ENABLED` | bool | `false` | 3343 |
| `audit_log.include_reads` | `ARC_AUDIT_LOG_INCLUDE_READS` | bool | `false` | 3345 |
| `audit_log.retention_days` | `ARC_AUDIT_LOG_RETENTION_DAYS` | int | `90` | 3344 |

## auth (auth)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `auth.bootstrap_token` | `ARC_AUTH_BOOTSTRAP_TOKEN` | string | `""` | 2996 |
| `auth.cache_ttl` | `ARC_AUTH_CACHE_TTL` | int | `300` | 2993 |
| `auth.db_path` | `ARC_AUTH_DB_PATH` | string | `"./data/arc.db"` | 2992 |
| `auth.enabled` | `ARC_AUTH_ENABLED` | bool | `true` | 2991 |
| `auth.force_bootstrap` | `ARC_AUTH_FORCE_BOOTSTRAP` | bool | `false` | 2997 |
| `auth.max_cache_size` | `ARC_AUTH_MAX_CACHE_SIZE` | int | `1000` | 2994 |
| `auth.metrics_public` | `ARC_AUTH_METRICS_PUBLIC` | bool | `false` | 2995 |
| `auth.platform_token` | `ARC_AUTH_PLATFORM_TOKEN` | string | `""` | 2998 |

## backup (not assigned yet)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `backup.default_target` | `ARC_BACKUP_DEFAULT_TARGET` | string | `""` | 3369 |
| `backup.enabled` | `ARC_BACKUP_ENABLED` | bool | `true` | 3360 |
| `backup.local_path` | `ARC_BACKUP_LOCAL_PATH` | string | `"./data/backups"` | 3361 |
| `backup.operation_timeout` | `ARC_BACKUP_OPERATION_TIMEOUT` | string | `"2h"` | 3373 |
| `backup.target_names` | `ARC_BACKUP_TARGET_NAMES` | string | `""` | 3370 |

## cache (not assigned yet)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `cache.default_ttl` | `ARC_CACHE_DEFAULT_TTL` | int | `300` | 2934 |
| `cache.enabled` | `ARC_CACHE_ENABLED` | bool | `true` | 2932 |
| `cache.max_size_mb` | `ARC_CACHE_MAX_SIZE_MB` | int | `1024` | 2933 |

## cluster (not part of this port)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `cluster.advertise_addr` | `ARC_CLUSTER_ADVERTISE_ADDR` | string | `""` | 3226 |
| `cluster.cluster_name` | `ARC_CLUSTER_CLUSTER_NAME` | string | `"arc-cluster"` | 3223 |
| `cluster.coordinator_addr` | `ARC_CLUSTER_COORDINATOR_ADDR` | string | `":9100"` | 3225 |
| `cluster.enabled` | `ARC_CLUSTER_ENABLED` | bool | `false` | 3220 |
| `cluster.failover_cooldown` | `ARC_CLUSTER_FAILOVER_COOLDOWN` | int | `60` | 3275 |
| `cluster.failover_enabled` | `ARC_CLUSTER_FAILOVER_ENABLED` | bool | `false` | 3273 |
| `cluster.failover_timeout` | `ARC_CLUSTER_FAILOVER_TIMEOUT` | int | `30` | 3274 |
| `cluster.health_check_interval` | `ARC_CLUSTER_HEALTH_CHECK_INTERVAL` | int | `5` | 3227 |
| `cluster.health_check_timeout` | `ARC_CLUSTER_HEALTH_CHECK_TIMEOUT` | int | `3` | 3228 |
| `cluster.heartbeat_interval` | `ARC_CLUSTER_HEARTBEAT_INTERVAL` | int | `1` | 3230 |
| `cluster.heartbeat_timeout` | `ARC_CLUSTER_HEARTBEAT_TIMEOUT` | int | `5` | 3231 |
| `cluster.import_forward_timeout_ms` | `ARC_CLUSTER_IMPORT_FORWARD_TIMEOUT_MS` | int | `3600000` | 3247 |
| `cluster.ingest_fence_after_ms` | `ARC_CLUSTER_INGEST_FENCE_AFTER_MS` | int | `0` | 3276 |
| `cluster.node_id` | `ARC_CLUSTER_NODE_ID` | string | `""` | 3221 |
| `cluster.origin_stream_queue_bytes` | `ARC_CLUSTER_ORIGIN_STREAM_QUEUE_BYTES` | int64 | `67108864` | 3282 |
| `cluster.query_gate_on_catchup` | `ARC_CLUSTER_QUERY_GATE_ON_CATCHUP` | bool | `false` | 3263 |
| `cluster.raft_advertise_addr` | `ARC_CLUSTER_RAFT_ADVERTISE_ADDR` | string | `""` | 3236 |
| `cluster.raft_bind_addr` | `ARC_CLUSTER_RAFT_BIND_ADDR` | string | `":9200"` | 3235 |
| `cluster.raft_bootstrap` | `ARC_CLUSTER_RAFT_BOOTSTRAP` | bool | `false` | 3237 |
| `cluster.raft_data_dir` | `ARC_CLUSTER_RAFT_DATA_DIR` | string | `"./data/raft"` | 3234 |
| `cluster.raft_election_timeout` | `ARC_CLUSTER_RAFT_ELECTION_TIMEOUT` | int | `1000` | 3238 |
| `cluster.raft_heartbeat_timeout` | `ARC_CLUSTER_RAFT_HEARTBEAT_TIMEOUT` | int | `500` | 3239 |
| `cluster.raft_pre_vote` | `ARC_CLUSTER_RAFT_PRE_VOTE` | bool | `true` | 3242 |
| `cluster.raft_snapshot_interval` | `ARC_CLUSTER_RAFT_SNAPSHOT_INTERVAL` | int | `300` | 3240 |
| `cluster.raft_snapshot_threshold` | `ARC_CLUSTER_RAFT_SNAPSHOT_THRESHOLD` | int | `10000` | 3241 |
| `cluster.rbac.max_cascade_descendants` | `ARC_CLUSTER_RBAC_MAX_CASCADE_DESCENDANTS` | int | `50000` | 3297 |
| `cluster.replication_catchup_barrier_timeout_ms` | `ARC_CLUSTER_REPLICATION_CATCHUP_BARRIER_TIMEOUT_MS` | int | `30000` | 3260 |
| `cluster.replication_catchup_enabled` | `ARC_CLUSTER_REPLICATION_CATCHUP_ENABLED` | bool | `true` | 3259 |
| `cluster.replication_catchup_queue_high_water` | `ARC_CLUSTER_REPLICATION_CATCHUP_QUEUE_HIGH_WATER` | float64 | `0.8` | 3261 |
| `cluster.replication_enabled` | `ARC_CLUSTER_REPLICATION_ENABLED` | bool | `false` | 3250 |
| `cluster.replication_fetch_timeout_ms` | `ARC_CLUSTER_REPLICATION_FETCH_TIMEOUT_MS` | int | `60000` | 3255 |
| `cluster.replication_pull_bytes_per_second` | `ARC_CLUSTER_REPLICATION_PULL_BYTES_PER_SECOND` | int | `0` | 3253 |
| `cluster.replication_pull_workers` | `ARC_CLUSTER_REPLICATION_PULL_WORKERS` | int | `4` | 3252 |
| `cluster.replication_queue_size` | `ARC_CLUSTER_REPLICATION_QUEUE_SIZE` | int | `1024` | 3254 |
| `cluster.replication_reconciliation_interval_seconds` | `ARC_CLUSTER_REPLICATION_RECONCILIATION_INTERVAL_SECONDS` | int | `300` | 3262 |
| `cluster.replication_retry_max_attempts` | `ARC_CLUSTER_REPLICATION_RETRY_MAX_ATTEMPTS` | int | `3` | 3257 |
| `cluster.replication_serve_timeout_ms` | `ARC_CLUSTER_REPLICATION_SERVE_TIMEOUT_MS` | int | `120000` | 3256 |
| `cluster.role` | `ARC_CLUSTER_ROLE` | string | `"standalone"` | 3222 |
| `cluster.route_retries` | `ARC_CLUSTER_ROUTE_RETRIES` | int | `3` | 3248 |
| `cluster.route_timeout` | `ARC_CLUSTER_ROUTE_TIMEOUT` | int | `5000` | 3245 |
| `cluster.seeds` | `ARC_CLUSTER_SEEDS` | []string | `[]` | 3224 |
| `cluster.sharding_enabled` | `ARC_CLUSTER_SHARDING_ENABLED` | bool | `false` | 3266 |
| `cluster.sharding_num_shards` | `ARC_CLUSTER_SHARDING_NUM_SHARDS` | int | `3` | 3267 |
| `cluster.sharding_replication_factor` | `ARC_CLUSTER_SHARDING_REPLICATION_FACTOR` | int | `3` | 3269 |
| `cluster.sharding_route_timeout` | `ARC_CLUSTER_SHARDING_ROUTE_TIMEOUT` | int | `5000` | 3270 |
| `cluster.sharding_shard_key` | `ARC_CLUSTER_SHARDING_SHARD_KEY` | string | `"database"` | 3268 |
| `cluster.shared_secret` | `ARC_CLUSTER_SHARED_SECRET` | string | `""` | 3287 |
| `cluster.shared_storage_mode` | `ARC_CLUSTER_SHARED_STORAGE_MODE` | bool | `false` | 3303 |
| `cluster.stale_local_sweep` | `ARC_CLUSTER_STALE_LOCAL_SWEEP` | bool | `true` | 3283 |
| `cluster.stale_local_sweep_max_fraction` | `ARC_CLUSTER_STALE_LOCAL_SWEEP_MAX_FRACTION` | float64 | `0.5` | 3284 |
| `cluster.standby_store_max_bytes` | `ARC_CLUSTER_STANDBY_STORE_MAX_BYTES` | int64 | `0` | 3281 |
| `cluster.stream_takeover` | `ARC_CLUSTER_STREAM_TAKEOVER` | bool | `false` | 3280 |
| `cluster.stream_takeover_departed_ttl` | `ARC_CLUSTER_STREAM_TAKEOVER_DEPARTED_TTL` | string | `"24h"` | 3279 |
| `cluster.stream_takeover_grace` | `ARC_CLUSTER_STREAM_TAKEOVER_GRACE` | string | `"60s"` | 3278 |
| `cluster.tls_ca_file` | `ARC_CLUSTER_TLS_CA_FILE` | string | `""` | 3291 |
| `cluster.tls_cert_file` | `ARC_CLUSTER_TLS_CERT_FILE` | string | `""` | 3289 |
| `cluster.tls_enabled` | `ARC_CLUSTER_TLS_ENABLED` | bool | `false` | 3288 |
| `cluster.tls_key_file` | `ARC_CLUSTER_TLS_KEY_FILE` | string | `""` | 3290 |
| `cluster.unhealthy_threshold` | `ARC_CLUSTER_UNHEALTHY_THRESHOLD` | int | `3` | 3229 |
| `cluster.wal_coverage` | `ARC_CLUSTER_WAL_COVERAGE` | bool | `false` | 3277 |
| `cluster.write_forward_timeout_ms` | `ARC_CLUSTER_WRITE_FORWARD_TIMEOUT_MS` | int | `60000` | 3246 |

## compaction (compaction)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `compaction.completion_dir` | `ARC_COMPACTION_COMPLETION_DIR` | string | `""` | 3090 |
| `compaction.completion_orphan_timeout_ms` | `ARC_COMPACTION_COMPLETION_ORPHAN_TIMEOUT_MS` | int | `600000` | 3091 |
| `compaction.completion_watcher_interval_ms` | `ARC_COMPACTION_COMPLETION_WATCHER_INTERVAL_MS` | int | `1000` | 3089 |
| `compaction.cycle_timeout` | `ARC_COMPACTION_CYCLE_TIMEOUT` | string | `"30m"` | 3081 |
| `compaction.daily_enabled` | `ARC_COMPACTION_DAILY_ENABLED` | bool | `true` | 3074 |
| `compaction.daily_min_age_hours` | `ARC_COMPACTION_DAILY_MIN_AGE_HOURS` | int | `24` | 3077 |
| `compaction.daily_min_files` | `ARC_COMPACTION_DAILY_MIN_FILES` | int | `12` | 3078 |
| `compaction.daily_schedule` | `ARC_COMPACTION_DAILY_SCHEDULE` | string | `"0 3 * * *"` | 3072 |
| `compaction.daily_skip_file_age_check_days` | `ARC_COMPACTION_DAILY_SKIP_FILE_AGE_CHECK_DAYS` | int | `7` | 3079 |
| `compaction.enabled` | `ARC_COMPACTION_ENABLED` | bool | `true` | 3070 |
| `compaction.exclude_databases` | `ARC_COMPACTION_EXCLUDE_DATABASES` | []string | `[]` | 3082 |
| `compaction.hourly_enabled` | `ARC_COMPACTION_HOURLY_ENABLED` | bool | `true` | 3073 |
| `compaction.hourly_min_age_hours` | `ARC_COMPACTION_HOURLY_MIN_AGE_HOURS` | int | `0` | 3075 |
| `compaction.hourly_min_files` | `ARC_COMPACTION_HOURLY_MIN_FILES` | int | `10` | 3076 |
| `compaction.hourly_schedule` | `ARC_COMPACTION_HOURLY_SCHEDULE` | string | `"5 * * * *"` | 3071 |
| `compaction.max_concurrent` | `ARC_COMPACTION_MAX_CONCURRENT` | int | `2` | 3080 |
| `compaction.max_files_per_batch` | `ARC_COMPACTION_MAX_FILES_PER_BATCH` | int | `30` | 3084 |
| `compaction.memory_limit` | `ARC_COMPACTION_MEMORY_LIMIT` | string | `""` | 3086 |
| `compaction.refuse_misfiled_inputs` | `ARC_COMPACTION_REFUSE_MISFILED_INPUTS` | bool | `true` | 3083 |
| `compaction.temp_directory` | `ARC_COMPACTION_TEMP_DIRECTORY` | string | `"./data/compaction"` | 3085 |
| `compaction.threads` | `ARC_COMPACTION_THREADS` | int | `0` | 3087 |

## continuous_query (lifecycle)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `continuous_query.db_path` | `ARC_CONTINUOUS_QUERY_DB_PATH` | string | `"./data/arc.db"` | 3152 |
| `continuous_query.enabled` | `ARC_CONTINUOUS_QUERY_ENABLED` | bool | `true` | 3151 |

## database (query)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `database.allocator_background_threads` | `ARC_DATABASE_ALLOCATOR_BACKGROUND_THREADS` | bool | `true` | 2897 |
| `database.enable_wal` | `ARC_DATABASE_ENABLE_WAL` | bool | `true` | 2892 |
| `database.extensions` | `ARC_DATABASE_EXTENSIONS` | []string | `[]` | 2893 |
| `database.external_file_cache` | `ARC_DATABASE_EXTERNAL_FILE_CACHE` | string | `"auto"` | 2898 |
| `database.max_connections` | `ARC_DATABASE_MAX_CONNECTIONS` | int | 2 x CPUs, clamped to 4..64 | 2870 |
| `database.memory_limit` | `ARC_DATABASE_MEMORY_LIMIT` | string | `""` | 2880 |
| `database.preserve_insertion_order` | `ARC_DATABASE_PRESERVE_INSERTION_ORDER` | bool | `false` | 2896 |
| `database.temp_directory` | `ARC_DATABASE_TEMP_DIRECTORY` | string | `"./.tmp"` | 2894 |
| `database.thread_count` | `ARC_DATABASE_THREAD_COUNT` | int | `0` | 2891 |

## delete (lifecycle)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `delete.confirmation_threshold` | `ARC_DELETE_CONFIRMATION_THRESHOLD` | int | `10000` | 3118 |
| `delete.enabled` | `ARC_DELETE_ENABLED` | bool | `false` | 3117 |
| `delete.max_rows_per_delete` | `ARC_DELETE_MAX_ROWS_PER_DELETE` | int | `1000000` | 3119 |
| `delete.time_pruning` | `ARC_DELETE_TIME_PRUNING` | bool | `true` | 3120 |

## edge_sync (not part of this port)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `edge_sync.compact_received_namespaces` | `ARC_EDGE_SYNC_COMPACT_RECEIVED_NAMESPACES` | bool | `true` | 3015 |
| `edge_sync.enabled` | `ARC_EDGE_SYNC_ENABLED` | bool | `false` | 3005 |
| `edge_sync.hub_id` | `ARC_EDGE_SYNC_HUB_ID` | string | `""` | 3006 |
| `edge_sync.import.allowed_dirs` | `ARC_EDGE_SYNC_IMPORT_ALLOWED_DIRS` | []string | `[]` | 3051 |
| `edge_sync.import.enabled` | `ARC_EDGE_SYNC_IMPORT_ENABLED` | bool | `false` | 3050 |
| `edge_sync.import.max_files` | `ARC_EDGE_SYNC_IMPORT_MAX_FILES` | int | `10000` | 3052 |
| `edge_sync.import.relay.azure_account_key` | `ARC_EDGE_SYNC_IMPORT_RELAY_AZURE_ACCOUNT_KEY` | string | `""` | helper |
| `edge_sync.import.relay.azure_account_name` | `ARC_EDGE_SYNC_IMPORT_RELAY_AZURE_ACCOUNT_NAME` | string | `""` | helper |
| `edge_sync.import.relay.azure_connection_string` | `ARC_EDGE_SYNC_IMPORT_RELAY_AZURE_CONNECTION_STRING` | string | `""` | helper |
| `edge_sync.import.relay.azure_container` | `ARC_EDGE_SYNC_IMPORT_RELAY_AZURE_CONTAINER` | string | `""` | helper |
| `edge_sync.import.relay.azure_endpoint` | `ARC_EDGE_SYNC_IMPORT_RELAY_AZURE_ENDPOINT` | string | `""` | helper |
| `edge_sync.import.relay.azure_prefix` | `ARC_EDGE_SYNC_IMPORT_RELAY_AZURE_PREFIX` | string | `""` | helper |
| `edge_sync.import.relay.azure_sas_token` | `ARC_EDGE_SYNC_IMPORT_RELAY_AZURE_SAS_TOKEN` | string | `""` | helper |
| `edge_sync.import.relay.azure_use_managed_identity` | `ARC_EDGE_SYNC_IMPORT_RELAY_AZURE_USE_MANAGED_IDENTITY` | bool | `false` | helper |
| `edge_sync.import.relay.enabled` | `ARC_EDGE_SYNC_IMPORT_RELAY_ENABLED` | bool | `false` | 3065 |
| `edge_sync.import.relay.gcs_bucket` | `ARC_EDGE_SYNC_IMPORT_RELAY_GCS_BUCKET` | string | `""` | helper |
| `edge_sync.import.relay.gcs_credentials_file` | `ARC_EDGE_SYNC_IMPORT_RELAY_GCS_CREDENTIALS_FILE` | string | `""` | helper |
| `edge_sync.import.relay.gcs_endpoint` | `ARC_EDGE_SYNC_IMPORT_RELAY_GCS_ENDPOINT` | string | `""` | helper |
| `edge_sync.import.relay.gcs_prefix` | `ARC_EDGE_SYNC_IMPORT_RELAY_GCS_PREFIX` | string | `""` | helper |
| `edge_sync.import.relay.interval` | `ARC_EDGE_SYNC_IMPORT_RELAY_INTERVAL` | string | `"1m"` | 3066 |
| `edge_sync.import.relay.local_path` | `ARC_EDGE_SYNC_IMPORT_RELAY_LOCAL_PATH` | string | `""` | helper |
| `edge_sync.import.relay.s3_access_key` | `ARC_EDGE_SYNC_IMPORT_RELAY_S3_ACCESS_KEY` | string | `""` | helper |
| `edge_sync.import.relay.s3_bucket` | `ARC_EDGE_SYNC_IMPORT_RELAY_S3_BUCKET` | string | `""` | helper |
| `edge_sync.import.relay.s3_ca_cert_file` | `ARC_EDGE_SYNC_IMPORT_RELAY_S3_CA_CERT_FILE` | string | `""` | helper |
| `edge_sync.import.relay.s3_endpoint` | `ARC_EDGE_SYNC_IMPORT_RELAY_S3_ENDPOINT` | string | `""` | helper |
| `edge_sync.import.relay.s3_path_style` | `ARC_EDGE_SYNC_IMPORT_RELAY_S3_PATH_STYLE` | bool | `false` | helper |
| `edge_sync.import.relay.s3_prefix` | `ARC_EDGE_SYNC_IMPORT_RELAY_S3_PREFIX` | string | `""` | helper |
| `edge_sync.import.relay.s3_region` | `ARC_EDGE_SYNC_IMPORT_RELAY_S3_REGION` | string | `"us-east-1"` | helper |
| `edge_sync.import.relay.s3_secret_key` | `ARC_EDGE_SYNC_IMPORT_RELAY_S3_SECRET_KEY` | string | `""` | helper |
| `edge_sync.import.relay.s3_use_ssl` | `ARC_EDGE_SYNC_IMPORT_RELAY_S3_USE_SSL` | bool | `true` | helper |
| `edge_sync.import.relay.staging_dir` | `ARC_EDGE_SYNC_IMPORT_RELAY_STAGING_DIR` | string | `"./data/edge_sync_relay_staging"` | 3067 |
| `edge_sync.import.relay.startup_write_check` | `ARC_EDGE_SYNC_IMPORT_RELAY_STARTUP_WRITE_CHECK` | bool | `true` | helper |
| `edge_sync.import.relay.type` | `ARC_EDGE_SYNC_IMPORT_RELAY_TYPE` | string | `""` | helper |
| `edge_sync.import.timeout` | `ARC_EDGE_SYNC_IMPORT_TIMEOUT` | string | `"4h"` | 3053 |
| `edge_sync.max_file_bytes` | `ARC_EDGE_SYNC_MAX_FILE_BYTES` | int | `536870912` | 3007 |
| `edge_sync.max_reconcile_entries` | `ARC_EDGE_SYNC_MAX_RECONCILE_ENTRIES` | int | `10000` | 3008 |
| `edge_sync.spoke.batch_size` | `ARC_EDGE_SYNC_SPOKE_BATCH_SIZE` | int | `1000` | 3038 |
| `edge_sync.spoke.bundle.allowed_dirs` | `ARC_EDGE_SYNC_SPOKE_BUNDLE_ALLOWED_DIRS` | []string | `[]` | 3056 |
| `edge_sync.spoke.bundle.enabled` | `ARC_EDGE_SYNC_SPOKE_BUNDLE_ENABLED` | bool | `false` | 3055 |
| `edge_sync.spoke.bundle.max_bytes` | `ARC_EDGE_SYNC_SPOKE_BUNDLE_MAX_BYTES` | int64 | `68719476736` | 3058 |
| `edge_sync.spoke.bundle.max_files` | `ARC_EDGE_SYNC_SPOKE_BUNDLE_MAX_FILES` | int | `10000` | 3057 |
| `edge_sync.spoke.bundle.timeout` | `ARC_EDGE_SYNC_SPOKE_BUNDLE_TIMEOUT` | string | `"2h"` | 3059 |
| `edge_sync.spoke.defer_compaction_until_synced` | `ARC_EDGE_SYNC_SPOKE_DEFER_COMPACTION_UNTIL_SYNCED` | bool | `true` | 3043 |
| `edge_sync.spoke.delete_after_sync` | `ARC_EDGE_SYNC_SPOKE_DELETE_AFTER_SYNC` | bool | `false` | 3024 |
| `edge_sync.spoke.delete_after_sync_accept_compacted` | `ARC_EDGE_SYNC_SPOKE_DELETE_AFTER_SYNC_ACCEPT_COMPACTED` | bool | `false` | 3026 |
| `edge_sync.spoke.delete_after_sync_ack_max_age` | `ARC_EDGE_SYNC_SPOKE_DELETE_AFTER_SYNC_ACK_MAX_AGE` | string | `"168h"` | 3027 |
| `edge_sync.spoke.delete_after_sync_delay` | `ARC_EDGE_SYNC_SPOKE_DELETE_AFTER_SYNC_DELAY` | string | `"0s"` | 3025 |
| `edge_sync.spoke.enabled` | `ARC_EDGE_SYNC_SPOKE_ENABLED` | bool | `false` | 3020 |
| `edge_sync.spoke.hub_id` | `ARC_EDGE_SYNC_SPOKE_HUB_ID` | string | `""` | 3030 |
| `edge_sync.spoke.hub_url` | `ARC_EDGE_SYNC_SPOKE_HUB_URL` | string | `""` | 3028 |
| `edge_sync.spoke.ledger_retention_days` | `ARC_EDGE_SYNC_SPOKE_LEDGER_RETENTION_DAYS` | int | `90` | 3039 |
| `edge_sync.spoke.max_attempts` | `ARC_EDGE_SYNC_SPOKE_MAX_ATTEMPTS` | int | `5` | 3031 |
| `edge_sync.spoke.max_concurrent` | `ARC_EDGE_SYNC_SPOKE_MAX_CONCURRENT` | int | `2` | 3032 |
| `edge_sync.spoke.relay.ack_timeout` | `ARC_EDGE_SYNC_SPOKE_RELAY_ACK_TIMEOUT` | string | `"72h"` | 3063 |
| `edge_sync.spoke.relay.azure_account_key` | `ARC_EDGE_SYNC_SPOKE_RELAY_AZURE_ACCOUNT_KEY` | string | `""` | helper |
| `edge_sync.spoke.relay.azure_account_name` | `ARC_EDGE_SYNC_SPOKE_RELAY_AZURE_ACCOUNT_NAME` | string | `""` | helper |
| `edge_sync.spoke.relay.azure_connection_string` | `ARC_EDGE_SYNC_SPOKE_RELAY_AZURE_CONNECTION_STRING` | string | `""` | helper |
| `edge_sync.spoke.relay.azure_container` | `ARC_EDGE_SYNC_SPOKE_RELAY_AZURE_CONTAINER` | string | `""` | helper |
| `edge_sync.spoke.relay.azure_endpoint` | `ARC_EDGE_SYNC_SPOKE_RELAY_AZURE_ENDPOINT` | string | `""` | helper |
| `edge_sync.spoke.relay.azure_prefix` | `ARC_EDGE_SYNC_SPOKE_RELAY_AZURE_PREFIX` | string | `""` | helper |
| `edge_sync.spoke.relay.azure_sas_token` | `ARC_EDGE_SYNC_SPOKE_RELAY_AZURE_SAS_TOKEN` | string | `""` | helper |
| `edge_sync.spoke.relay.azure_use_managed_identity` | `ARC_EDGE_SYNC_SPOKE_RELAY_AZURE_USE_MANAGED_IDENTITY` | bool | `false` | helper |
| `edge_sync.spoke.relay.enabled` | `ARC_EDGE_SYNC_SPOKE_RELAY_ENABLED` | bool | `false` | 3061 |
| `edge_sync.spoke.relay.gcs_bucket` | `ARC_EDGE_SYNC_SPOKE_RELAY_GCS_BUCKET` | string | `""` | helper |
| `edge_sync.spoke.relay.gcs_credentials_file` | `ARC_EDGE_SYNC_SPOKE_RELAY_GCS_CREDENTIALS_FILE` | string | `""` | helper |
| `edge_sync.spoke.relay.gcs_endpoint` | `ARC_EDGE_SYNC_SPOKE_RELAY_GCS_ENDPOINT` | string | `""` | helper |
| `edge_sync.spoke.relay.gcs_prefix` | `ARC_EDGE_SYNC_SPOKE_RELAY_GCS_PREFIX` | string | `""` | helper |
| `edge_sync.spoke.relay.interval` | `ARC_EDGE_SYNC_SPOKE_RELAY_INTERVAL` | string | `"5m"` | 3062 |
| `edge_sync.spoke.relay.local_path` | `ARC_EDGE_SYNC_SPOKE_RELAY_LOCAL_PATH` | string | `""` | helper |
| `edge_sync.spoke.relay.s3_access_key` | `ARC_EDGE_SYNC_SPOKE_RELAY_S3_ACCESS_KEY` | string | `""` | helper |
| `edge_sync.spoke.relay.s3_bucket` | `ARC_EDGE_SYNC_SPOKE_RELAY_S3_BUCKET` | string | `""` | helper |
| `edge_sync.spoke.relay.s3_ca_cert_file` | `ARC_EDGE_SYNC_SPOKE_RELAY_S3_CA_CERT_FILE` | string | `""` | helper |
| `edge_sync.spoke.relay.s3_endpoint` | `ARC_EDGE_SYNC_SPOKE_RELAY_S3_ENDPOINT` | string | `""` | helper |
| `edge_sync.spoke.relay.s3_path_style` | `ARC_EDGE_SYNC_SPOKE_RELAY_S3_PATH_STYLE` | bool | `false` | helper |
| `edge_sync.spoke.relay.s3_prefix` | `ARC_EDGE_SYNC_SPOKE_RELAY_S3_PREFIX` | string | `""` | helper |
| `edge_sync.spoke.relay.s3_region` | `ARC_EDGE_SYNC_SPOKE_RELAY_S3_REGION` | string | `"us-east-1"` | helper |
| `edge_sync.spoke.relay.s3_secret_key` | `ARC_EDGE_SYNC_SPOKE_RELAY_S3_SECRET_KEY` | string | `""` | helper |
| `edge_sync.spoke.relay.s3_use_ssl` | `ARC_EDGE_SYNC_SPOKE_RELAY_S3_USE_SSL` | bool | `true` | helper |
| `edge_sync.spoke.relay.startup_write_check` | `ARC_EDGE_SYNC_SPOKE_RELAY_STARTUP_WRITE_CHECK` | bool | `true` | helper |
| `edge_sync.spoke.relay.type` | `ARC_EDGE_SYNC_SPOKE_RELAY_TYPE` | string | `""` | helper |
| `edge_sync.spoke.spoke_id` | `ARC_EDGE_SYNC_SPOKE_SPOKE_ID` | string | `""` | 3029 |
| `edge_sync.spoke.sync_interval` | `ARC_EDGE_SYNC_SPOKE_SYNC_INTERVAL` | string | `"5m"` | 3021 |
| `edge_sync.spoke.sync_retry_interval` | `ARC_EDGE_SYNC_SPOKE_SYNC_RETRY_INTERVAL` | string | `"30s"` | 3022 |
| `edge_sync.spoke.sync_timeout` | `ARC_EDGE_SYNC_SPOKE_SYNC_TIMEOUT` | string | `"2h"` | 3023 |
| `edge_sync.staging_sweep_max_age_hours` | `ARC_EDGE_SYNC_STAGING_SWEEP_MAX_AGE_HOURS` | int | `72` | 3012 |

## flight_sql (not part of this port)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `flight_sql.enabled` | `ARC_FLIGHT_SQL_ENABLED` | bool | `false` | 2866 |
| `flight_sql.port` | `ARC_FLIGHT_SQL_PORT` | int | `50051` | 2867 |

## governance (not assigned yet)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `governance.default_max_queries_per_day` | `ARC_GOVERNANCE_DEFAULT_MAX_QUERIES_PER_DAY` | int | `0` | 3352 |
| `governance.default_max_queries_per_hour` | `ARC_GOVERNANCE_DEFAULT_MAX_QUERIES_PER_HOUR` | int | `0` | 3351 |
| `governance.default_max_rows_per_query` | `ARC_GOVERNANCE_DEFAULT_MAX_ROWS_PER_QUERY` | int | `0` | 3353 |
| `governance.default_rate_limit_per_hour` | `ARC_GOVERNANCE_DEFAULT_RATE_LIMIT_PER_HOUR` | int | `0` | 3350 |
| `governance.default_rate_limit_per_min` | `ARC_GOVERNANCE_DEFAULT_RATE_LIMIT_PER_MIN` | int | `0` | 3349 |
| `governance.enabled` | `ARC_GOVERNANCE_ENABLED` | bool | `false` | 3348 |

## iceberg (not assigned yet)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `iceberg.catalog_db_path` | `ARC_ICEBERG_CATALOG_DB_PATH` | string | `"./data/arc.db"` | 3138 |
| `iceberg.cold_rescan_interval` | `ARC_ICEBERG_COLD_RESCAN_INTERVAL` | int | `3600` | 3141 |
| `iceberg.enabled` | `ARC_ICEBERG_ENABLED` | bool | `false` | 3127 |
| `iceberg.export_lag_table_series` | `ARC_ICEBERG_EXPORT_LAG_TABLE_SERIES` | int | `0` | 3136 |
| `iceberg.glue.catalog_id` | `ARC_ICEBERG_GLUE_CATALOG_ID` | string | `""` | 3146 |
| `iceberg.glue.enabled` | `ARC_ICEBERG_GLUE_ENABLED` | bool | `false` | 3144 |
| `iceberg.glue.region` | `ARC_ICEBERG_GLUE_REGION` | string | `""` | 3145 |
| `iceberg.glue.sync_interval` | `ARC_ICEBERG_GLUE_SYNC_INTERVAL` | int | `60` | 3147 |
| `iceberg.ingest_append_enabled` | `ARC_ICEBERG_INGEST_APPEND_ENABLED` | bool | `true` | 3134 |
| `iceberg.ingest_export_concurrency` | `ARC_ICEBERG_INGEST_EXPORT_CONCURRENCY` | int | `8` | 3135 |
| `iceberg.ingest_export_interval` | `ARC_ICEBERG_INGEST_EXPORT_INTERVAL` | int | `60` | 3131 |
| `iceberg.layout` | `ARC_ICEBERG_LAYOUT` | string | `"warehouse"` | 3142 |
| `iceberg.load_export_min_interval` | `ARC_ICEBERG_LOAD_EXPORT_MIN_INTERVAL` | int | `0` | 3132 |
| `iceberg.min_version_age` | `ARC_ICEBERG_MIN_VERSION_AGE` | int | `300` | 3133 |
| `iceberg.namespace_migration_dry_run` | `ARC_ICEBERG_NAMESPACE_MIGRATION_DRY_RUN` | bool | `true` | 3129 |
| `iceberg.namespace_prefix` | `ARC_ICEBERG_NAMESPACE_PREFIX` | string | `"arc"` | 3128 |
| `iceberg.orphan_sweep_enabled` | `ARC_ICEBERG_ORPHAN_SWEEP_ENABLED` | bool | `true` | 3140 |
| `iceberg.reconcile_concurrency` | `ARC_ICEBERG_RECONCILE_CONCURRENCY` | int | `0` | 3137 |
| `iceberg.reconcile_interval` | `ARC_ICEBERG_RECONCILE_INTERVAL` | int | `300` | 3130 |
| `iceberg.rest_catalog_enabled` | `ARC_ICEBERG_REST_CATALOG_ENABLED` | bool | `false` | 3143 |
| `iceberg.retain_snapshots` | `ARC_ICEBERG_RETAIN_SNAPSHOTS` | int | `10` | 3139 |
| `iceberg.warehouse` | `ARC_ICEBERG_WAREHOUSE` | string | `""` | 3148 |

## ingest (ingest)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `ingest.compression` | `ARC_INGEST_COMPRESSION` | string | `"snappy"` | 2939 |
| `ingest.data_page_version` | `ARC_INGEST_DATA_PAGE_VERSION` | string | `"2.0"` | 2950 |
| `ingest.decimal_columns` | `ARC_INGEST_DECIMAL_COLUMNS` | []string | `[]` | 2975 |
| `ingest.default_decimal_columns` | `ARC_INGEST_DEFAULT_DECIMAL_COLUMNS` | string | `""` | 2976 |
| `ingest.default_sort_keys` | `ARC_INGEST_DEFAULT_SORT_KEYS` | string | `"time"` | 2973 |
| `ingest.flush_queue_size` | `ARC_INGEST_FLUSH_QUEUE_SIZE` | int | 4 x `ingest.flush_workers`, at least 100 | 2970 |
| `ingest.flush_timeout_seconds` | `ARC_INGEST_FLUSH_TIMEOUT_SECONDS` | int | `30` | 2974 |
| `ingest.flush_workers` | `ARC_INGEST_FLUSH_WORKERS` | int | 2 x CPUs, clamped to 8..64 | 2969 |
| `ingest.import_queue_timeout_ms` | `ARC_INGEST_IMPORT_QUEUE_TIMEOUT_MS` | int | `30000` | 2978 |
| `ingest.import_write_concurrency` | `ARC_INGEST_IMPORT_WRITE_CONCURRENCY` | int | `0` | 2977 |
| `ingest.max_buffer_age_ms` | `ARC_INGEST_MAX_BUFFER_AGE_MS` | int | `5000` | 2938 |
| `ingest.max_buffer_size` | `ARC_INGEST_MAX_BUFFER_SIZE` | int | `50000` | 2937 |
| `ingest.max_buffered_bytes` | `ARC_INGEST_MAX_BUFFERED_BYTES` | string | `"0"` | 2980 |
| `ingest.max_import_size` | `ARC_INGEST_MAX_IMPORT_SIZE` | string | `"500MB"` | 2979 |
| `ingest.max_row_group_rows` | `ARC_INGEST_MAX_ROW_GROUP_ROWS` | int | `524288` | 2959 |
| `ingest.max_write_bytes_in_flight` | `ARC_INGEST_MAX_WRITE_BYTES_IN_FLIGHT` | string | `"0"` | 2981 |
| `ingest.numeric_dictionary` | `ARC_INGEST_NUMERIC_DICTIONARY` | bool | `false` | 2948 |
| `ingest.shard_count` | `ARC_INGEST_SHARD_COUNT` | int | `32` | 2971 |
| `ingest.sort_keys` | `ARC_INGEST_SORT_KEYS` | []string | `[]` | 2972 |
| `ingest.use_dictionary` | `ARC_INGEST_USE_DICTIONARY` | bool | `false` | 2947 |
| `ingest.wait_visible_enabled` | `ARC_INGEST_WAIT_VISIBLE_ENABLED` | bool | `false` | 2983 |
| `ingest.wait_visible_min_interval_ms` | `ARC_INGEST_WAIT_VISIBLE_MIN_INTERVAL_MS` | int | `5000` | 2984 |
| `ingest.write_admission_wait_ms` | `ARC_INGEST_WRITE_ADMISSION_WAIT_MS` | int | `1000` | 2982 |
| `ingest.write_page_index` | `ARC_INGEST_WRITE_PAGE_INDEX` | bool | `false` | 2968 |
| `ingest.write_statistics` | `ARC_INGEST_WRITE_STATISTICS` | bool | `true` | 2949 |

## license (auth)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `license.file_path` | `ARC_LICENSE_FILE_PATH` | string | `""` | 3186 |
| `license.key` | `ARC_LICENSE_KEY` | string | `""` | 3185 |

## log (core)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `log.format` | `ARC_LOG_FORMAT` | string | `"json"` | 2988 |
| `log.level` | `ARC_LOG_LEVEL` | string | `"info"` | 2987 |

## metrics (core)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `metrics.timeseries_interval_seconds` | `ARC_METRICS_TIMESERIES_INTERVAL_SECONDS` | int | `5` | 3156 |
| `metrics.timeseries_retention_minutes` | `ARC_METRICS_TIMESERIES_RETENTION_MINUTES` | int | `30` | 3155 |

## mqtt (not assigned yet)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `mqtt.enabled` | `ARC_MQTT_ENABLED` | bool | `false` | 3159 |
| `mqtt.max_decode_bytes` | `ARC_MQTT_MAX_DECODE_BYTES` | string | `"128MB"` | 3162 |
| `mqtt.max_message_bytes` | `ARC_MQTT_MAX_MESSAGE_BYTES` | string | `"1MB"` | 3160 |
| `mqtt.max_queued_bytes` | `ARC_MQTT_MAX_QUEUED_BYTES` | string | `"16MB"` | 3161 |

## query (query)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `query.cancel_on_client_disconnect` | `ARC_QUERY_CANCEL_ON_CLIENT_DISCONNECT` | bool | `true` | 3166 |
| `query.empty_range_anchor_scan` | `ARC_QUERY_EMPTY_RANGE_ANCHOR_SCAN` | bool | `false` | 3174 |
| `query.enable_s3_cache` | `ARC_QUERY_ENABLE_S3_CACHE` | bool | `false` | 3175 |
| `query.file_time_pruning` | `ARC_QUERY_FILE_TIME_PRUNING` | bool | `true` | 3168 |
| `query.file_time_pruning_margin_seconds` | `ARC_QUERY_FILE_TIME_PRUNING_MARGIN_SECONDS` | int | `300` | 3169 |
| `query.fresh_flush_enabled` | `ARC_QUERY_FRESH_FLUSH_ENABLED` | bool | `false` | 3179 |
| `query.fresh_flush_max_waiters` | `ARC_QUERY_FRESH_FLUSH_MAX_WAITERS` | int | `64` | 3181 |
| `query.fresh_flush_min_interval_ms` | `ARC_QUERY_FRESH_FLUSH_MIN_INTERVAL_MS` | int | `5000` | 3180 |
| `query.max_sql_length` | `ARC_QUERY_MAX_SQL_LENGTH` | int | `10000` | 3170 |
| `query.s3_cache_size` | `ARC_QUERY_S3_CACHE_SIZE` | string | `"128MB"` | 3176 |
| `query.s3_cache_ttl_seconds` | `ARC_QUERY_S3_CACHE_TTL_SECONDS` | int | `3600` | 3177 |
| `query.slow_query_threshold_ms` | `ARC_QUERY_SLOW_QUERY_THRESHOLD_MS` | int | `0` | 3167 |
| `query.stable_schema` | `ARC_QUERY_STABLE_SCHEMA` | bool | `true` | 3171 |
| `query.stable_schema_bootstrap` | `ARC_QUERY_STABLE_SCHEMA_BOOTSTRAP` | bool | `true` | 3172 |
| `query.stable_schema_bootstrap_max_files` | `ARC_QUERY_STABLE_SCHEMA_BOOTSTRAP_MAX_FILES` | int | `500` | 3173 |
| `query.timeout` | `ARC_QUERY_TIMEOUT` | int | `300` | 3165 |

## query_management (not assigned yet)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `query_management.enabled` | `ARC_QUERY_MANAGEMENT_ENABLED` | bool | `false` | 3356 |
| `query_management.history_size` | `ARC_QUERY_MANAGEMENT_HISTORY_SIZE` | int | `100` | 3357 |

## reconciliation (not assigned yet)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `reconciliation.batch_size` | `ARC_RECONCILIATION_BATCH_SIZE` | int | `1000` | 3202 |
| `reconciliation.clock_skew_allowance_seconds` | `ARC_RECONCILIATION_CLOCK_SKEW_ALLOWANCE_SECONDS` | int | `300` | 3197 |
| `reconciliation.delete_pre_manifest_orphans` | `ARC_RECONCILIATION_DELETE_PRE_MANIFEST_ORPHANS` | bool | `false` | 3207 |
| `reconciliation.enabled` | `ARC_RECONCILIATION_ENABLED` | bool | `false` | 3194 |
| `reconciliation.grace_window_seconds` | `ARC_RECONCILIATION_GRACE_WINDOW_SECONDS` | int | `86400` | 3196 |
| `reconciliation.manifest_only_dry_run` | `ARC_RECONCILIATION_MANIFEST_ONLY_DRY_RUN` | bool | `true` | 3214 |
| `reconciliation.max_deletes_per_run` | `ARC_RECONCILIATION_MAX_DELETES_PER_RUN` | int | `10000` | 3201 |
| `reconciliation.max_manifest_size` | `ARC_RECONCILIATION_MAX_MANIFEST_SIZE` | int | `200000` | 3200 |
| `reconciliation.max_root_walk_databases` | `ARC_RECONCILIATION_MAX_ROOT_WALK_DATABASES` | int | `1000` | 3216 |
| `reconciliation.max_run_duration_seconds` | `ARC_RECONCILIATION_MAX_RUN_DURATION_SECONDS` | int | `1800` | 3199 |
| `reconciliation.per_prefix_timeout_seconds` | `ARC_RECONCILIATION_PER_PREFIX_TIMEOUT_SECONDS` | int | `300` | 3198 |
| `reconciliation.recheck_concurrency` | `ARC_RECONCILIATION_RECHECK_CONCURRENCY` | int | `8` | 3217 |
| `reconciliation.sample_paths_cap` | `ARC_RECONCILIATION_SAMPLE_PATHS_CAP` | int | `10` | 3215 |
| `reconciliation.schedule` | `ARC_RECONCILIATION_SCHEDULE` | string | `"17 4 * * *"` | 3195 |

## retention (lifecycle)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `retention.db_path` | `ARC_RETENTION_DB_PATH` | string | `"./data/arc.db"` | 3124 |
| `retention.enabled` | `ARC_RETENTION_ENABLED` | bool | `true` | 3123 |

## scheduler (lifecycle)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `scheduler.retention_schedule` | `ARC_SCHEDULER_RETENTION_SCHEDULE` | string | `"0 3 * * *"` | 3190 |

## server (core)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `server.host` | `ARC_SERVER_HOST` | string | `""` | 2851 |
| `server.idle_timeout` | `ARC_SERVER_IDLE_TIMEOUT` | int | `120` | 2856 |
| `server.max_connections` | `ARC_SERVER_MAX_CONNECTIONS` | int | `0` | 2861 |
| `server.max_payload_size` | `ARC_SERVER_MAX_PAYLOAD_SIZE` | string | `"1GB"` | 2859 |
| `server.max_unauthenticated_payload_size` | `ARC_SERVER_MAX_UNAUTHENTICATED_PAYLOAD_SIZE` | string | `"0"` | 2860 |
| `server.port` | `ARC_SERVER_PORT` | int | `8000` | 2852 |
| `server.read_timeout` | `ARC_SERVER_READ_TIMEOUT` | int | `30` | 2853 |
| `server.shutdown_timeout` | `ARC_SERVER_SHUTDOWN_TIMEOUT` | int | `30` | 2857 |
| `server.storage_credentials_fail_ready` | `ARC_SERVER_STORAGE_CREDENTIALS_FAIL_READY` | bool | `false` | 2854 |
| `server.tls_cert_file` | `ARC_SERVER_TLS_CERT_FILE` | string | `""` | 2864 |
| `server.tls_enabled` | `ARC_SERVER_TLS_ENABLED` | bool | `false` | 2863 |
| `server.tls_key_file` | `ARC_SERVER_TLS_KEY_FILE` | string | `""` | 2865 |
| `server.write_timeout` | `ARC_SERVER_WRITE_TIMEOUT` | int | `30` | 2855 |

## storage (storage)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `storage.azure_account_key` | `ARC_STORAGE_AZURE_ACCOUNT_KEY` | string | `""` | 2920 |
| `storage.azure_account_name` | `ARC_STORAGE_AZURE_ACCOUNT_NAME` | string | `""` | 2919 |
| `storage.azure_connection_string` | `ARC_STORAGE_AZURE_CONNECTION_STRING` | string | `""` | 2918 |
| `storage.azure_container` | `ARC_STORAGE_AZURE_CONTAINER` | string | `""` | 2922 |
| `storage.azure_endpoint` | `ARC_STORAGE_AZURE_ENDPOINT` | string | `""` | 2924 |
| `storage.azure_prefix` | `ARC_STORAGE_AZURE_PREFIX` | string | `""` | 2923 |
| `storage.azure_sas_token` | `ARC_STORAGE_AZURE_SAS_TOKEN` | string | `""` | 2921 |
| `storage.azure_use_managed_identity` | `ARC_STORAGE_AZURE_USE_MANAGED_IDENTITY` | bool | `false` | 2925 |
| `storage.backend` | `ARC_STORAGE_BACKEND` | string | `"local"` | 2901 |
| `storage.gcs_bucket` | `ARC_STORAGE_GCS_BUCKET` | string | `""` | 2926 |
| `storage.gcs_credentials_file` | `ARC_STORAGE_GCS_CREDENTIALS_FILE` | string | `""` | 2928 |
| `storage.gcs_endpoint` | `ARC_STORAGE_GCS_ENDPOINT` | string | `""` | 2929 |
| `storage.gcs_prefix` | `ARC_STORAGE_GCS_PREFIX` | string | `""` | 2927 |
| `storage.local_path` | `ARC_STORAGE_LOCAL_PATH` | string | `"./data/arc"` | 2902 |
| `storage.s3_access_key` | `ARC_STORAGE_S3_ACCESS_KEY` | string | `""` | 2906 |
| `storage.s3_bucket` | `ARC_STORAGE_S3_BUCKET` | string | `""` | 2903 |
| `storage.s3_ca_cert_file` | `ARC_STORAGE_S3_CA_CERT_FILE` | string | `""` | 2917 |
| `storage.s3_endpoint` | `ARC_STORAGE_S3_ENDPOINT` | string | `""` | 2905 |
| `storage.s3_path_style` | `ARC_STORAGE_S3_PATH_STYLE` | bool | `false` | 2915 |
| `storage.s3_prefix` | `ARC_STORAGE_S3_PREFIX` | string | `""` | 2916 |
| `storage.s3_region` | `ARC_STORAGE_S3_REGION` | string | `"us-east-1"` | 2904 |
| `storage.s3_secret_key` | `ARC_STORAGE_S3_SECRET_KEY` | string | `""` | 2907 |
| `storage.s3_use_ssl` | `ARC_STORAGE_S3_USE_SSL` | bool | `true` | 2908 |
| `storage.startup_write_check` | `ARC_STORAGE_STARTUP_WRITE_CHECK` | bool | `true` | 2914 |

## telemetry (core (never sends))

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `telemetry.data_dir` | `ARC_TELEMETRY_DATA_DIR` | string | `"./data"` | 3114 |
| `telemetry.enabled` | `ARC_TELEMETRY_ENABLED` | bool | `true` | 3110 |
| `telemetry.endpoint` | `ARC_TELEMETRY_ENDPOINT` | string | Go Arc's public endpoint; the port accepts the key and never contacts it | 3111 |
| `telemetry.instance_id` | `ARC_TELEMETRY_INSTANCE_ID` | string | `""` | 3113 |
| `telemetry.interval_seconds` | `ARC_TELEMETRY_INTERVAL_SECONDS` | int | `86400` | 3112 |

## tiered_storage (not assigned yet)

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `tiered_storage.cold.azure_account_key` | `ARC_TIERED_STORAGE_COLD_AZURE_ACCOUNT_KEY` | string | `""` | 3333 |
| `tiered_storage.cold.azure_account_name` | `ARC_TIERED_STORAGE_COLD_AZURE_ACCOUNT_NAME` | string | `""` | 3332 |
| `tiered_storage.cold.azure_connection_string` | `ARC_TIERED_STORAGE_COLD_AZURE_CONNECTION_STRING` | string | `""` | 3331 |
| `tiered_storage.cold.azure_container` | `ARC_TIERED_STORAGE_COLD_AZURE_CONTAINER` | string | `""` | 3329 |
| `tiered_storage.cold.azure_endpoint` | `ARC_TIERED_STORAGE_COLD_AZURE_ENDPOINT` | string | `""` | 3335 |
| `tiered_storage.cold.azure_prefix` | `ARC_TIERED_STORAGE_COLD_AZURE_PREFIX` | string | `""` | 3330 |
| `tiered_storage.cold.azure_sas_token` | `ARC_TIERED_STORAGE_COLD_AZURE_SAS_TOKEN` | string | `""` | 3334 |
| `tiered_storage.cold.azure_use_managed_identity` | `ARC_TIERED_STORAGE_COLD_AZURE_USE_MANAGED_IDENTITY` | bool | `false` | 3336 |
| `tiered_storage.cold.backend` | `ARC_TIERED_STORAGE_COLD_BACKEND` | string | `"s3"` | 3319 |
| `tiered_storage.cold.enabled` | `ARC_TIERED_STORAGE_COLD_ENABLED` | bool | `false` | 3318 |
| `tiered_storage.cold.gcs_bucket` | `ARC_TIERED_STORAGE_COLD_GCS_BUCKET` | string | `""` | 3337 |
| `tiered_storage.cold.gcs_credentials_file` | `ARC_TIERED_STORAGE_COLD_GCS_CREDENTIALS_FILE` | string | `""` | 3339 |
| `tiered_storage.cold.gcs_endpoint` | `ARC_TIERED_STORAGE_COLD_GCS_ENDPOINT` | string | `""` | 3340 |
| `tiered_storage.cold.gcs_prefix` | `ARC_TIERED_STORAGE_COLD_GCS_PREFIX` | string | `""` | 3338 |
| `tiered_storage.cold.s3_access_key` | `ARC_TIERED_STORAGE_COLD_S3_ACCESS_KEY` | string | `""` | 3323 |
| `tiered_storage.cold.s3_bucket` | `ARC_TIERED_STORAGE_COLD_S3_BUCKET` | string | `""` | 3320 |
| `tiered_storage.cold.s3_ca_cert_file` | `ARC_TIERED_STORAGE_COLD_S3_CA_CERT_FILE` | string | `""` | 3328 |
| `tiered_storage.cold.s3_endpoint` | `ARC_TIERED_STORAGE_COLD_S3_ENDPOINT` | string | `""` | 3322 |
| `tiered_storage.cold.s3_path_style` | `ARC_TIERED_STORAGE_COLD_S3_PATH_STYLE` | bool | `false` | 3326 |
| `tiered_storage.cold.s3_prefix` | `ARC_TIERED_STORAGE_COLD_S3_PREFIX` | string | `""` | 3327 |
| `tiered_storage.cold.s3_region` | `ARC_TIERED_STORAGE_COLD_S3_REGION` | string | `"us-east-1"` | 3321 |
| `tiered_storage.cold.s3_secret_key` | `ARC_TIERED_STORAGE_COLD_S3_SECRET_KEY` | string | `""` | 3324 |
| `tiered_storage.cold.s3_use_ssl` | `ARC_TIERED_STORAGE_COLD_S3_USE_SSL` | bool | `true` | 3325 |
| `tiered_storage.default_hot_max_age_days` | `ARC_TIERED_STORAGE_DEFAULT_HOT_MAX_AGE_DAYS` | int | `30` | 3311 |
| `tiered_storage.enabled` | `ARC_TIERED_STORAGE_ENABLED` | bool | `false` | 3307 |
| `tiered_storage.migration_batch_size` | `ARC_TIERED_STORAGE_MIGRATION_BATCH_SIZE` | int | `100` | 3310 |
| `tiered_storage.migration_history_retention_days` | `ARC_TIERED_STORAGE_MIGRATION_HISTORY_RETENTION_DAYS` | int | `90` | 3312 |
| `tiered_storage.migration_max_concurrent` | `ARC_TIERED_STORAGE_MIGRATION_MAX_CONCURRENT` | int | `4` | 3309 |
| `tiered_storage.migration_schedule` | `ARC_TIERED_STORAGE_MIGRATION_SCHEDULE` | string | `"0 2 * * *"` | 3308 |
| `tiered_storage.migration_timeout` | `ARC_TIERED_STORAGE_MIGRATION_TIMEOUT` | string | `"2h"` | 3314 |
| `tiered_storage.scan_timeout` | `ARC_TIERED_STORAGE_SCAN_TIMEOUT` | string | `"2h"` | 3313 |

## wal (core (WAL))

| Key | Variable | Type | Default | Line |
|---|---|---|---|---|
| `wal.ack_mode` | `ARC_WAL_ACK_MODE` | string | `"auto"` | 3103 |
| `wal.ack_timeout_seconds` | `ARC_WAL_ACK_TIMEOUT_SECONDS` | int | `30` | 3104 |
| `wal.buffer_size` | `ARC_WAL_BUFFER_SIZE` | int | `10000` | 3101 |
| `wal.directory` | `ARC_WAL_DIRECTORY` | string | `"./data/wal"` | 3095 |
| `wal.disk_min_free_mb` | `ARC_WAL_DISK_MIN_FREE_MB` | int | `0` | 3106 |
| `wal.disk_pressure_enabled` | `ARC_WAL_DISK_PRESSURE_ENABLED` | bool | `true` | 3105 |
| `wal.enabled` | `ARC_WAL_ENABLED` | bool | `false` | 3094 |
| `wal.max_age_seconds` | `ARC_WAL_MAX_AGE_SECONDS` | int | `3600` | 3098 |
| `wal.max_directory_mb` | `ARC_WAL_MAX_DIRECTORY_MB` | int | `0` | 3107 |
| `wal.max_size_mb` | `ARC_WAL_MAX_SIZE_MB` | int | `100` | 3097 |
| `wal.recovery_batch_size` | `ARC_WAL_RECOVERY_BATCH_SIZE` | int | `10000` | 3100 |
| `wal.recovery_interval_seconds` | `ARC_WAL_RECOVERY_INTERVAL_SECONDS` | int | `300` | 3099 |
| `wal.sync_bytes` | `ARC_WAL_SYNC_BYTES` | int | `1048576` | 3102 |
| `wal.sync_mode` | `ARC_WAL_SYNC_MODE` | string | `"fdatasync"` | 3096 |
