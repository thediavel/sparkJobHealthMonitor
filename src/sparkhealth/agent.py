"""Claude-powered analysis agent.

The agent gets the deterministic analysis up front, then uses tools to dig into
stages, history and configuration before writing a report with concrete,
prioritised suggestions.
"""

from __future__ import annotations

import json
import logging

import anthropic
from anthropic import beta_tool

from .analysis import Analysis, stage_comparison
from .report import render_markdown
from .store import RunStore

log = logging.getLogger(__name__)

DEFAULT_MODEL = "claude-opus-5-5"

SYSTEM_PROMPT = """\
You are a senior Spark performance engineer reviewing one run of a recurring Spark application.

You are given a rule-based health report for the run. Use the tools to verify and deepen it:
look at the slowest and most skewed stages, compare them with earlier runs, check the run
history for trends (is this a one-off or a gradual drift?), and check Spark config changes.

Then write a markdown report with these sections:
1. **Verdict** - one or two sentences: is this run healthy, and what is the single most important issue?
2. **What changed** - the meaningful differences from previous runs, with numbers. Separate likely
   causes (config change, data growth, new/changed stages) from symptoms.
3. **Issues** - each with severity, evidence (metric values, stage names), and likely root cause.
4. **Recommendations** - prioritised, concrete actions: exact Spark settings with suggested values,
   or code-level changes (join strategy, partitioning, caching, filters). Say what each should improve
   and how to verify it on the next run.

Ground every claim in the data from the report or tools. If the data can't tell you something
(for example, the code behind a stage), say what to check rather than guessing. Be concise.
"""


def _dump(obj) -> str:
    return json.dumps(obj, indent=1, default=str)


def build_tools(store: RunStore, app_id: str):
    summary = store.get_summary(app_id) or {}
    app_name = summary.get("app_name", "")

    @beta_tool
    def get_top_stages(sort_by: str = "duration_ms", limit: int = 10) -> str:
        """List the stages of the run under review, sorted by a metric (descending).

        Args:
            sort_by: One of duration_ms, skew_ratio, disk_bytes_spilled, shuffle_read_bytes,
                shuffle_write_bytes, jvm_gc_time_ms, executor_run_time_ms, failed_tasks.
            limit: Maximum number of stages to return.
        """
        stages = store.get_stages(app_id)
        if stages and sort_by not in stages[0]:
            return f"Unknown sort_by {sort_by!r}. Valid keys: {sorted(stages[0])}"
        stages.sort(key=lambda s: s.get(sort_by) or 0, reverse=True)
        return _dump(stages[: max(1, min(limit, 50))])

    @beta_tool
    def get_run_history(limit: int = 10) -> str:
        """Return key metrics for the most recent runs of this application (newest first), to spot trends.

        Args:
            limit: Number of runs to return.
        """
        keep = ["app_id", "start_time_ms", "duration_ms", "executor_run_time_ms", "gc_ratio", "cpu_efficiency",
                "input_bytes", "shuffle_read_bytes", "disk_bytes_spilled", "tasks_total", "tasks_failed",
                "max_stage_skew_ratio", "max_concurrent_executors"]
        rows = store.history(app_name, max(1, min(limit, 50)))
        return _dump([{k: r.get(k) for k in keep} for r in rows])

    @beta_tool
    def compare_stages_with_run(other_app_id: str, limit: int = 15) -> str:
        """Compare stages of the run under review with another run of the same app, matched by stage name.

        Args:
            other_app_id: App ID of an earlier run (from get_run_history).
            limit: Maximum number of stage rows, largest duration change first.
        """
        if store.get_summary(other_app_id) is None:
            return f"No run {other_app_id!r} in the store."
        return _dump(stage_comparison(store.get_stages(app_id), store.get_stages(other_app_id), limit))

    @beta_tool
    def get_spark_config(other_app_id: str = "") -> str:
        """Return the tuning-relevant Spark config of the run under review, optionally diffed against another run.

        Args:
            other_app_id: Optional app ID of another run to diff against. Empty for no diff.
        """
        cur = store.get_config(app_id)
        if not other_app_id:
            return _dump(cur)
        other = store.get_config(other_app_id)
        diff = {k: {"other": other.get(k), "current": cur.get(k)}
                for k in sorted(set(cur) | set(other)) if cur.get(k) != other.get(k)}
        return _dump({"current": cur, "diff_vs_other": diff})

    @beta_tool
    def get_run_summary(other_app_id: str = "") -> str:
        """Return all scalar metrics for the run under review, or for another run if other_app_id is given.

        Args:
            other_app_id: Optional app ID of another run. Empty for the run under review.
        """
        s = store.get_summary(other_app_id or app_id)
        return _dump(s) if s else f"No run {other_app_id!r} in the store."

    return [get_top_stages, get_run_history, compare_stages_with_run, get_spark_config, get_run_summary]


def run_agent(
    store: RunStore,
    analysis: Analysis,
    model: str = DEFAULT_MODEL,
    effort: str = "high",
    client: anthropic.Anthropic | None = None,
) -> str:
    """Run the Claude agent over one analysed run and return its markdown report."""
    client = client or anthropic.Anthropic()
    app_id = analysis.summary["app_id"]
    rule_report = render_markdown(analysis)
    findings = {
        "health": analysis.health,
        "findings": [f.to_dict() for f in analysis.findings],
        "metric_deltas_vs_baseline": [d.to_dict() for d in analysis.deltas],
        "config_changes_vs_previous_run": analysis.config_changes,
        "baseline_run_ids": analysis.baseline_run_ids,
    }
    user_msg = (
        f"Review Spark run `{app_id}` of app `{analysis.summary['app_name']}`.\n\n"
        f"<rule_based_report>\n{rule_report}\n</rule_based_report>\n\n"
        f"<structured_findings>\n{_dump(findings)}\n</structured_findings>"
    )

    runner = client.beta.messages.tool_runner(
        model=model,
        max_tokens=16000,
        system=SYSTEM_PROMPT,
        thinking={"type": "adaptive"},
        output_config={"effort": effort},
        betas=["server-side-fallback-2026-07-01"],
        fallbacks="default",
        tools=build_tools(store, app_id),
        messages=[{"role": "user", "content": user_msg}],
        max_iterations=20,
    )
    final = None
    for message in runner:
        final = message
        calls = [b.name for b in message.content if b.type == "tool_use"]
        if calls:
            log.info("agent called tools: %s", ", ".join(calls))

    if final is None:
        raise RuntimeError("Agent returned no response")
    if final.stop_reason == "refusal":
        raise RuntimeError("Claude declined to analyse this run; use --no-llm for the rule-based report.")
    text = "".join(b.text for b in final.content if b.type == "text").strip()
    if final.stop_reason == "max_tokens":
        text += "\n\n_(report truncated: max_tokens reached)_"
    return text + "\n"
