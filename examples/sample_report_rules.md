# Spark run health: daily_sales_etl - CRITICAL

- **App ID:** `application_1765000000000_0004`  
- **Started:** 2025-12-10 05:46 UTC  
- **Duration:** 11.7 min  
- **Jobs / stages / tasks:** 1 / 5 / 360 (failed tasks: 0)  
- **Baseline:** median of 3 previous run(s)

## Key metrics

| Metric | This run | Baseline | Change | Status |
|---|---|---|---|---|
| duration_ms | 11.7 min | 109.8 s | +541.0% | regressed (critical) |
| executor_run_time_ms | 72.4 min | 59.2 min | +22.3% | stable |
| jvm_gc_time_ms | 10.4 min | 51.6 s | +1114.4% | regressed (critical) |
| gc_ratio | 0.144 | 0.0145 | +895.2% | regressed (critical) |
| cpu_efficiency | 0.685 | 0.788 | -13.1% | stable |
| input_bytes | 65.6 GiB | 62.1 GiB | +5.7% | stable |
| shuffle_read_bytes | 90.9 GiB | 65.7 GiB | +38.4% | regressed (warning) |
| shuffle_write_bytes | 67.2 GiB | 63.6 GiB | +5.7% | stable |
| disk_bytes_spilled | 132.6 GiB | 0.0 B | new | new (warning) |
| memory_bytes_spilled | 397.8 GiB | 0.0 B | new | new (warning) |
| tasks_total | 360 | 1.06e+03 | -66.0% | improved |
| max_stage_skew_ratio | 28.7 | 1.3 | +2106.9% | regressed (critical) |

## What changed from previous runs

- **duration_ms** +541.0% (worse): 109.8 s -> 11.7 min
- **jvm_gc_time_ms** +1114.4% (worse): 51.6 s -> 10.4 min
- **gc_ratio** +895.2% (worse): 0.0145 -> 0.144
- **shuffle_read_bytes** +38.4% (worse): 65.7 GiB -> 90.9 GiB
- **disk_bytes_spilled** from zero (worse): 0.0 B -> 132.6 GiB
- **memory_bytes_spilled** from zero (worse): 0.0 B -> 397.8 GiB
- **tasks_total** -66.0% (better): 1.06e+03 -> 360
- **max_stage_skew_ratio** +2106.9% (worse): 1.3 -> 28.7

**Spark config changes vs previous run:**

- `spark.sql.shuffle.partitions`: `400` -> `50`

**Largest stage duration changes vs previous run:**

| Stage | Previous | Current | Change |
|---|---|---|---|
| join at SalesJob.scala:63 (orders x customers) | 28.0 s | 10.2 min | +583.1 s |
| groupBy at SalesJob.scala:77 (daily aggregates) | 10.5 s | 16.4 s | +6.0 s |
| parquet at SalesJob.scala:42 (scan orders) | 47.3 s | 48.4 s | +1.1 s |
| parquet at SalesJob.scala:48 (scan customers) | 10.3 s | 11.2 s | +0.9 s |
| save at SalesJob.scala:91 (write parquet) | 8.2 s | 8.0 s | -0.3 s |

## Findings

- **[CRITICAL] disk_spill** (run): disk_bytes_spilled = 142,386,755,752 (> 10,737,418,240)
- **[CRITICAL] stage_skew** (stage 2): 'join at SalesJob.scala:63 (orders x customers)': slowest task 611s vs median 21.3s (skew x28.7)
- **[WARNING] high_gc** (run): gc_ratio = 0.144 (> 0.1)
- **[WARNING] stage_disk_spill** (stage 2): 'join at SalesJob.scala:63 (orders x customers)' spilled 132.61 GiB to disk

## Suggested improvements

- Disk spill: increase spark.sql.shuffle.partitions (or enable AQE coalescing with a larger initial partition count) so each task's shuffle data fits in memory, or give executors more memory.
- Data skew: enable spark.sql.adaptive.skewJoin.enabled, salt hot join keys, or broadcast the smaller side of the join; check for null or default keys concentrating rows in one partition.
- High GC time: raise spark.executor.memory or lower spark.executor.cores so each task gets more heap; avoid caching large deserialized objects (use MEMORY_AND_DISK_SER); consider G1GC tuning.
- Stage spill: repartition the input to that stage into smaller partitions, or raise executor memory.
- Duration regressed: look at the stage changes table to find which stages got slower.
- Shuffle volume grew: a join or aggregation may have lost a filter or changed its keys.
- Skew got worse than usual: a key distribution change upstream is likely.
