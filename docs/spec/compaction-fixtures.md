# Compaction fixtures

Observed at `047188b2` unless marked. Values such as ids, sizes and times vary.

## Job rows

```
success:    {"attempt_depth":0,"bytes_after":884,"bytes_before":13372,"compression_ratio":0.933891714029315,"cycle_id":2,"database":"db1","files_compacted":13,"measurement":"cpu","partition_path":"db1/cpu/2026/11/10","success":true,"tier":"daily"}
job error:  same keys, "bytes_after":0,"compression_ratio":1,"files_compacted":0,"success":false,"error":"failed to compact files: ..."
crash:      {"attempt_depth":0,"cycle_id":2,"database":"h1","error":"subprocess failed: signal: killed (stderr: )","measurement":"cpu","partition_path":"h1/cpu/2026/11/10","success":false,"tier":"daily"}
no output:  "bytes_after":0,"bytes_before":0,"files_compacted":0,"success":true, no compression_ratio; plus "misfiled_inputs":1 when that is why
```

## Manifest

```
{
  "output_path": "db3/cpu/2026/11/11/cpu_..._b1_daily.parquet",
  "output_size": 667,
  "input_files": ["..."],
  "database": "db3",
  "measurement": "cpu",
  "partition_path": "db3/cpu/2026/11/11",
  "partition_time": "2026-11-11T00:00:00Z",
  "tier": "daily",
  "status": "pending",
  "created_at": "2026-12-31T04:33:14.840481Z",
  "job_id": "..."
}
```

## Stats

```
{"active_jobs":0,"boot_id":"dd4c55ec80f30a3d","current_cycle_id":2,"cycle_running":false,"exclude_databases":[],"last_cycle":{"cycle_id":2,"discovered_batches":1,"discovery_errors":0,"failed_batches":0,"interrupted_batches":0,"skipped_too_wide":0,"started_batches":1,"status":"completed","succeeded_batches":1,"unstarted_batches":0},"partitions_too_wide":0,"paused":false,"recent_jobs":[<job>],"tiers":[{"enabled":true,"min_age_hours":1,"min_files":10,"tier":"hourly","total_bytes_saved":0,"total_bytes_saved_mb":0,"total_compactions":0,"total_files_compacted":0},{...daily}],"total_bytes_saved":12488,"total_bytes_saved_mb":0.01190948486328125,"total_files_compacted":13,"total_jobs_completed":1,"total_jobs_failed":0,"total_jobs_interrupted":0,"total_manifests_recover":0}
```
