"""Rule-based markdown report (used with --no-llm and as context for the agent)."""

from __future__ import annotations

from datetime import datetime, timezone

from .analysis import Analysis

# Canned suggestions per finding / regression id. The LLM agent goes further,
# but these give a useful report with no API key.
SUGGESTIONS = {
    "high_gc": "High GC time: raise spark.executor.memory or lower spark.executor.cores so each task gets more heap; "
               "avoid caching large deserialized objects (use MEMORY_AND_DISK_SER); consider G1GC tuning.",
    "disk_spill": "Disk spill: increase spark.sql.shuffle.partitions (or enable AQE coalescing with a larger initial "
                  "partition count) so each task's shuffle data fits in memory, or give executors more memory.",
    "stage_disk_spill": "Stage spill: repartition the input to that stage into smaller partitions, or raise executor memory.",
    "stage_skew": "Data skew: enable spark.sql.adaptive.skewJoin.enabled, salt hot join keys, or broadcast the smaller "
                  "side of the join; check for null or default keys concentrating rows in one partition.",
    "task_failures": "Task failures: inspect executor logs for OOM / fetch failures; failing tasks are retried and waste time.",
    "failed_jobs": "Failed jobs: check the driver log for the root exception.",
    "failed_stages": "Failed stages (often FetchFailed after executor loss): check executor memory overhead and node stability.",
    "stage_failed": "Investigate the stage failure reason; FetchFailed usually means a lost executor (memory overhead/OOM).",
    "low_cpu_eff": "Low CPU efficiency: tasks are waiting on I/O, shuffle or GC rather than computing. Check shuffle "
                   "fetch wait, small-file input, and external calls inside UDFs.",
    "shuffle_wait": "Long shuffle fetch waits: reduce shuffle volume (filter/project earlier, broadcast joins) or enable "
                    "external shuffle service / push-based shuffle.",
    "executor_churn": "Many executors removed: check for preemption (spot nodes), OOM kills, or dynamic allocation idle timeouts.",
    "sla_breach": "SLA breached: see the regressions and stage changes above for where the time went.",
    "duration_ms": "Duration regressed: look at the stage changes table to find which stages got slower.",
    "input_bytes": "Input volume changed noticeably: confirm upstream data growth is expected; partition pruning may have stopped working.",
    "shuffle_read_bytes": "Shuffle volume grew: a join or aggregation may have lost a filter or changed its keys.",
    "shuffle_write_bytes": "Shuffle volume grew: a join or aggregation may have lost a filter or changed its keys.",
    "tasks_total": "Task count changed a lot: check spark.sql.shuffle.partitions, AQE settings and input file counts.",
    "max_stage_skew_ratio": "Skew got worse than usual: a key distribution change upstream is likely.",
    "cpu_efficiency": "CPU efficiency dropped: more time is going to waits (I/O, shuffle, GC).",
}


def _human(metric: str, v: float | None) -> str:
    if v is None:
        return "-"
    if metric.endswith("_bytes") or metric.endswith("_spilled") or metric == "peak_execution_memory_max":
        for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
            if abs(v) < 1024:
                return f"{v:.1f} {unit}"
            v /= 1024
        return f"{v:.1f} PiB"
    if metric.endswith("_ms"):
        return f"{v / 1000:.1f} s" if v < 120_000 else f"{v / 60000:.1f} min"
    if isinstance(v, float):
        return f"{v:.3g}"
    return f"{v:,}"


def render_markdown(a: Analysis) -> str:
    s = a.summary
    started = datetime.fromtimestamp(s["start_time_ms"] / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    lines = [
        f"# Spark run health: {s['app_name']} - {a.health}",
        "",
        f"- **App ID:** `{s['app_id']}`  ",
        f"- **Started:** {started}  ",
        f"- **Duration:** {_human('duration_ms', s['duration_ms'])}  ",
        f"- **Jobs / stages / tasks:** {s['jobs_total']} / {s['stages_total']} / {s['tasks_total']:,} "
        f"(failed tasks: {s['tasks_failed']})  ",
        f"- **Baseline:** median of {len(a.baseline_run_ids)} previous run(s)",
        "",
        "## Key metrics",
        "",
        "| Metric | This run | Baseline | Change | Status |",
        "|---|---|---|---|---|",
    ]
    deltas = {d.metric: d for d in a.deltas}
    key_metrics = ["duration_ms", "executor_run_time_ms", "jvm_gc_time_ms", "gc_ratio", "cpu_efficiency",
                   "input_bytes", "shuffle_read_bytes", "shuffle_write_bytes", "disk_bytes_spilled",
                   "memory_bytes_spilled", "tasks_total", "max_stage_skew_ratio"]
    for m in key_metrics:
        d = deltas.get(m)
        change = f"{d.delta_pct:+.1f}%" if d and d.delta_pct is not None else ("new" if d and d.status == "new" else "-")
        status = (d.status + (f" ({d.severity})" if d.severity else "")) if d else "-"
        lines.append(f"| {m} | {_human(m, s.get(m))} | {_human(m, d.baseline) if d else '-'} | {change} | {status} |")

    lines += ["", "## What changed from previous runs", ""]
    if not a.baseline_run_ids:
        lines.append("_First recorded run of this app; nothing to compare yet._")
    else:
        moved = [d for d in a.deltas if d.status in ("regressed", "improved", "new")]
        if moved:
            for d in moved:
                arrow = "worse" if d.status in ("regressed", "new") else "better"
                pct = f"{d.delta_pct:+.1f}%" if d.delta_pct is not None else "from zero"
                lines.append(f"- **{d.metric}** {pct} ({arrow}): {_human(d.metric, d.baseline)} -> "
                             f"{_human(d.metric, d.current)}")
        else:
            lines.append("- No metric moved beyond its regression threshold.")
        if a.config_changes:
            lines += ["", "**Spark config changes vs previous run:**", ""]
            for k, v in a.config_changes.items():
                lines.append(f"- `{k}`: `{v['previous']}` -> `{v['current']}`")
        if a.stage_changes:
            lines += ["", "**Largest stage duration changes vs previous run:**", "",
                      "| Stage | Previous | Current | Change |", "|---|---|---|---|"]
            for r in a.stage_changes[:5]:
                prev = r["previous"]["duration_ms"] if r["previous"] else None
                cur = r["current"]["duration_ms"] if r["current"] else None
                lines.append(f"| {r['stage_name'][:60]} | {_human('duration_ms', prev)} | "
                             f"{_human('duration_ms', cur)} | {r['duration_change_ms'] / 1000:+.1f} s |")

    lines += ["", "## Findings", ""]
    if a.findings:
        for f in a.findings:
            lines.append(f"- **[{f.severity.upper()}] {f.id}** ({f.scope}): {f.message}")
    else:
        lines.append("- No rule violations.")

    lines += ["", "## Suggested improvements", ""]
    seen: set[str] = set()
    ids = [f.id for f in a.findings] + [d.metric for d in a.regressions]
    for i in ids:
        if i in SUGGESTIONS and i not in seen:
            seen.add(i)
            lines.append(f"- {SUGGESTIONS[i]}")
    if not seen:
        lines.append("- Nothing urgent. Keep monitoring.")
    return "\n".join(lines) + "\n"
