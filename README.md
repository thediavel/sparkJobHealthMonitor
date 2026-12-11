# Spark Job Health Monitor

An agentic monitor for recurring Spark jobs. It reads Spark **event logs**, records key metrics for
every run in a local history, compares each new run with previous runs and with predefined rules,
and uses **Claude** to explain what changed and suggest concrete improvements.

```
event logs ──► parser ──► SQLite history ──► rules + baseline comparison ──► Claude agent ──► report.md
 (spark.eventLog.dir)        (sparkhealth.db)     (default_rules.yaml)          (tools over the history)
                                  │
                                  └──► metrics.jsonl  (one JSON line of key metrics per run)
```

## What it measures

Per run: duration, jobs/stages/tasks (and failures), executor run time, CPU time and CPU efficiency,
JVM GC time and GC ratio, input/output bytes, shuffle read/write, shuffle fetch wait, memory/disk
spill, peak execution memory, executor counts and churn, plus tuning-relevant Spark config.
Per stage: duration, task-time median / p95 / max and **skew ratio** (max / median), spill, shuffle, GC.

## How a run is judged

1. **Rules** (`src/sparkhealth/default_rules.yaml`): absolute thresholds such as GC ratio > 10%,
   any disk spill, task failure rate, CPU efficiency < 50%, stage skew > 4x, optional per-app SLAs.
2. **Baseline comparison**: each metric vs the **median of the last N runs** of the same app name
   (default 5), with warn/critical % thresholds and a better-is-lower/higher direction.
3. **What changed**: Spark config diff and largest per-stage duration changes vs the previous run
   (stages matched by name).
4. **Claude agent** (`claude-opus-5-5`): gets the rule-based report, then calls tools to inspect
   top stages, run history trends, stage-by-stage comparisons with any earlier run, and config
   diffs, and writes a report with a verdict, what changed, issues with root causes, and prioritised
   recommendations (exact settings or code changes, and how to verify them).

`--no-llm` produces the rule-based report with canned suggestions and needs no API key.

## Install

```bash
pip install -e '.[zstd]'      # zstd extra reads .zstd event logs
# credentials for the agent:
ant auth login                # or: export ANTHROPIC_API_KEY=...
```

## Use

```bash
# Try it on the bundled sample logs (run 4 regresses after shuffle partitions went 400 -> 50)
sparkhealth run examples/eventlogs --no-llm
sparkhealth run examples/eventlogs          # same, with the Claude agent (fresh --db to re-run)

# Real usage: point it at spark.eventLog.dir (local, or a mounted/synced S3/HDFS/DBFS path)
sparkhealth run /mnt/spark-events                    # ingest new logs + analyse each new run (cron/Airflow)
sparkhealth watch /mnt/spark-events --interval 300   # or keep polling
sparkhealth history daily_sales_etl                  # recent runs at a glance
sparkhealth analyze --latest daily_sales_etl         # re-analyse the latest run
sparkhealth analyze application_123_0004 --rules my_rules.yaml --effort xhigh
```

Outputs:
- `reports/<app>__<app_id>.md`: the health report (also stored in the `reports` table).
- `metrics.jsonl`: one JSON line per run with all key metrics and the health status,
  ready to ship to Datadog/ELK/Prometheus pipelines.
- `sparkhealth.db`: SQLite run/stage history (`--db` to move it).

See `examples/sample_report_rules.md` for an example rule-based report.

## Event log support

Plain, `.gz` and `.zstd` single-file logs, and rolling logs (`eventlog_v2_<appId>/events_N_*`).
`.inprogress` logs are skipped until the app finishes. Spark's `lz4`/`snappy` codecs aren't read
yet; set `spark.eventLog.compress=false` or `spark.eventLog.compression.codec=zstd` for monitored
jobs. Runs are grouped by Spark app name (`spark.app.name`), so keep it stable across runs.

## Customising rules

Copy `src/sparkhealth/default_rules.yaml`, edit thresholds, add SLAs under `apps:`, and pass
`--rules`. Sections you leave out fall back to the defaults.

## Development

```bash
pip install -e '.[dev]'
pytest
python examples/generate_sample_logs.py examples/eventlogs   # regenerate sample logs
```

The agent test runs the full tool-use loop against a mocked Messages API, so tests need no key.
