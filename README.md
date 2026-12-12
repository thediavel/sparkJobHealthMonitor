# Spark Job Health Monitor

An agentic monitor for recurring Spark jobs. It reads Spark **event logs**, records key metrics for
every run in a local history, compares each new run with previous runs and with predefined rules,
and uses **Claude** to explain what changed and suggest concrete improvements.

The analysis runs as a **LangGraph** agent:

```
                    ┌──────────── no_llm ────────────► rule_report ─┐
START ─► analyze ───┤                                               ├─► END
                    └─► agent ◄──► tools                            │
                          └────────► finalize ──────────────────────┘
```

- **analyze**: deterministic checks: predefined rules, comparison with the median of previous runs,
  Spark config diff and per-stage changes vs the previous run.
- **agent**: Claude (`claude-opus-5-5` via `langchain-anthropic`, adaptive thinking) gets that report
  and decides which tools to call and when it has enough to conclude: drill into specific stages,
  pull more run history, compare stages with a chosen earlier run, diff config, or re-run the rules
  on an earlier run to tell a new issue from a recurring one.
- **tools**: LangGraph `ToolNode` over the SQLite history (`get_top_stages`, `get_stage_details`,
  `get_run_history`, `compare_stages_with_run`, `get_spark_config`, `check_rules_on_run`, `get_run_summary`).
- **finalize**: the agent's final message becomes the report; if Claude declines, the rule-based
  report is used instead.

Event logs are parsed into the history store first, and every run's key metrics are appended to
`metrics.jsonl`.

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
4. **Claude agent** (LangGraph, see above): investigates with tools and writes a report with a
   verdict, what changed, issues with root causes, and prioritised recommendations (exact settings
   or code changes, and how to verify them).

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
sparkhealth --db fresh.db run examples/eventlogs   # same, with the Claude agent, in a new history file

# Real usage: point it at spark.eventLog.dir (local, or a mounted/synced S3/HDFS/DBFS path)
sparkhealth run /mnt/spark-events                    # ingest new logs + analyse each new run (cron/Airflow)
sparkhealth watch /mnt/spark-events --interval 300   # or keep polling
sparkhealth history daily_sales_etl                  # recent runs at a glance
sparkhealth analyze --latest daily_sales_etl         # re-analyse the latest run
sparkhealth analyze application_123_0004 --rules my_rules.yaml --effort xhigh
```

Outputs:
- `reports/<app>__<app_id>.md`: the health report (also stored in the `reports` table).
- `metrics.jsonl`: exactly one JSON line per run with all key metrics and its health status
  (`HEALTHY`/`WARNING`/`CRITICAL`), written once when the run is first analysed (or ingested with
  `ingest`). Re-running `run` or re-analysing a run never adds a second line, so it is safe to ship
  to Datadog/ELK/Prometheus pipelines without double-counting.
- `sparkhealth.db`: SQLite run/stage history.

`--db`, `--metrics-log` and `-v` are global options, so they go **before** the subcommand:
`sparkhealth --db fresh.db --metrics-log fresh.jsonl run examples/eventlogs`. Analysis options
(`--no-llm`, `--rules`, `--model`, `--effort`, `--out-dir`) go after it.

See `examples/sample_report_rules.md` for an example rule-based report.

## Event log support

Plain, `.gz` and `.zstd` logs, as single files or **split across several files**. Spark's lz4 and
snappy codecs aren't read yet; set `spark.eventLog.compress=false` or
`spark.eventLog.compression.codec=zstd` for monitored jobs. Runs are grouped by Spark app name
(`spark.app.name`), so keep it stable across runs.

### Runs split across multiple files

With `spark.eventLog.rolling.enabled=true` (and `spark.eventLog.rolling.maxFileSize`), Spark writes
each run as a folder of numbered parts. The monitor treats the whole folder as one run: it reads the
`events_<n>_*` parts in numeric order (so `events_10` comes after `events_9`) and stitches them
into a single event stream before computing metrics. Parts can be plain, `.gz` or `.zstd`, and
compacted parts (`*.compact`) are read too.

`examples/eventlogs` has both kinds (regenerate with `python examples/generate_sample_logs.py`):

```
examples/eventlogs/
├── application_1765000000000_0001              run 1: single plain file
├── application_1765000000000_0002.gz           run 2: single compressed file
├── eventlog_v2_application_1765000000000_0003/ run 3: one run split into 3 files
│   ├── events_1_application_1765000000000_0003
│   ├── events_2_application_1765000000000_0003
│   ├── events_3_application_1765000000000_0003
│   └── appstatus_application_1765000000000_0003            <- run finished
├── application_1765000000000_0004              run 4: single file (the regressed run)
└── eventlog_v2_application_1765000000000_0005/ run 5: still running
    ├── events_1_application_1765000000000_0005
    ├── events_2_application_1765000000000_0005
    └── appstatus_application_1765000000000_0005.inprogress <- skipped for now
```

```console
$ sparkhealth run examples/eventlogs --no-llm
INFO ingested application_1765000000000_0001 (daily_sales_etl), duration 105.8s, 1060 tasks
INFO ingested application_1765000000000_0002 (daily_sales_etl), duration 109.8s, 1060 tasks
INFO ingested application_1765000000000_0004 (daily_sales_etl), duration 703.6s, 360 tasks
INFO ingested application_1765000000000_0003 (daily_sales_etl), duration 112.8s, 1060 tasks
INFO skip .../eventlog_v2_application_1765000000000_0005: the run is still writing its event log
```

Run 3's three parts produce exactly the same metrics as the same events in one file. A run that is
still being written (a single file ending in `.inprogress`, or a folder whose `appstatus_*` marker
ends in `.inprogress`) is skipped; the next `run` or `watch` pass picks it up once Spark marks it
finished. Logs you split yourself outside this layout aren't merged: each file is read as its own run.

## Customising rules

Copy `src/sparkhealth/default_rules.yaml`, edit thresholds, add SLAs under `apps:`, and pass
`--rules`. Sections you leave out fall back to the defaults.

## Development

```bash
pip install -e '.[dev]'
pytest
python examples/generate_sample_logs.py examples/eventlogs   # regenerate sample logs
```

The agent tests run the full LangGraph loop with a real `ChatAnthropic` whose HTTP calls go to a
mocked Messages API, so tests need no key. Extend the graph in `src/sparkhealth/graph.py`.
