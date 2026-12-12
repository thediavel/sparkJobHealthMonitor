"""LangGraph agent that reviews one Spark run.

Graph::

    START -> analyze --(no_llm)--> rule_report -> END
                 \\
                  -> agent <--> tools        (Claude decides which tools to call, and when to stop)
                       \\
                        -> finalize -> END

* ``analyze`` runs the deterministic checks (rules, baseline comparison, config and stage diffs).
* ``agent`` is Claude (via langchain-anthropic) with tools over the run history. It chooses
  whether to drill into specific stages, pull more history, compare against a particular
  earlier run, or re-run the rule checks on another run to confirm a trend.
* ``finalize`` turns the agent's last message into the report.
"""

from __future__ import annotations

import json
import logging
from typing import Annotated, Any, TypedDict

from langchain_anthropic import ChatAnthropic
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, AnyMessage, HumanMessage, SystemMessage
from langchain_core.tools import BaseTool, tool
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages
from langgraph.prebuilt import ToolNode, tools_condition

from .analysis import Analysis, analyze_run, check_thresholds, stage_comparison
from .report import render_markdown
from .store import RunStore

log = logging.getLogger(__name__)

DEFAULT_MODEL = "claude-opus-5-5"

SYSTEM_PROMPT = """\
You are a senior Spark performance engineer reviewing one run of a recurring Spark application.

You are given a rule-based health report for the run. Use the tools to verify and deepen it where
it matters: drill into the slowest, most skewed or spilling stages, check the run history for trends
(a one-off or a gradual drift?), compare stages with a specific earlier run, inspect config changes,
and re-check earlier runs against the rules when you need to know whether an issue is new.
Skip tool calls that would not change your conclusions; a healthy run with no changes needs few.

Then write a markdown report with these sections:
1. **Verdict** - one or two sentences: is this run healthy, and what is the single most important issue?
2. **What changed** - meaningful differences from previous runs, with numbers. Separate likely causes
   (config change, data growth, new or changed stages) from symptoms.
3. **Issues** - each with severity, evidence (metric values, stage names), and likely root cause.
4. **Recommendations** - prioritised, concrete actions: exact Spark settings with suggested values, or
   code-level changes (join strategy, partitioning, caching, filters). Say what each should improve
   and how to verify it on the next run.

Ground every claim in the data from the report or tools. If the data can't tell you something
(for example, the code behind a stage), say what to check rather than guessing. Be concise.
"""


class ReviewState(TypedDict, total=False):
    app_id: str
    use_llm: bool
    rule_report: str
    health: str
    findings: dict[str, Any]
    messages: Annotated[list[AnyMessage], add_messages]
    report: str
    mode: str


def _dump(obj) -> str:
    return json.dumps(obj, indent=1, default=str)


# --------------------------------------------------------------------------- tools
def build_tools(store: RunStore, app_id: str, rules: dict) -> list[BaseTool]:
    """Tools the agent can call. They are bound to the run under review."""
    summary = store.get_summary(app_id) or {}
    app_name = summary.get("app_name", "")

    @tool
    def get_top_stages(sort_by: str = "duration_ms", limit: int = 10) -> str:
        """List stages of the run under review, sorted descending by a metric.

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

    @tool
    def get_stage_details(stage_id: int) -> str:
        """Return every metric of one stage of the run under review (all attempts), including
        task-duration median/p95/max, spill, shuffle, GC and failure reason.

        Args:
            stage_id: The Spark stage ID.
        """
        rows = [s for s in store.get_stages(app_id) if s["stage_id"] == stage_id]
        return _dump(rows) if rows else f"No stage {stage_id} in run {app_id}."

    @tool
    def get_run_history(limit: int = 10) -> str:
        """Key metrics for the most recent runs of this application (newest first), to spot trends.

        Args:
            limit: Number of runs to return (max 50).
        """
        keep = ["app_id", "start_time_ms", "duration_ms", "executor_run_time_ms", "gc_ratio", "cpu_efficiency",
                "input_bytes", "shuffle_read_bytes", "disk_bytes_spilled", "tasks_total", "tasks_failed",
                "max_stage_skew_ratio", "max_concurrent_executors"]
        rows = store.history(app_name, max(1, min(limit, 50)))
        return _dump([{k: r.get(k) for k in keep} for r in rows])

    @tool
    def compare_stages_with_run(other_app_id: str, limit: int = 15) -> str:
        """Compare stages of the run under review with another run of the same app, matched by
        stage name, largest duration change first.

        Args:
            other_app_id: App ID of an earlier run (see get_run_history).
            limit: Maximum number of stage rows.
        """
        if store.get_summary(other_app_id) is None:
            return f"No run {other_app_id!r} in the store."
        return _dump(stage_comparison(store.get_stages(app_id), store.get_stages(other_app_id), limit))

    @tool
    def get_spark_config(other_app_id: str = "") -> str:
        """Tuning-relevant Spark config of the run under review, optionally diffed against another run.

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

    @tool
    def check_rules_on_run(other_app_id: str) -> str:
        """Run the predefined rule checks on another run, to tell whether an issue is new or recurring.

        Args:
            other_app_id: App ID of the run to check.
        """
        s = store.get_summary(other_app_id)
        if s is None:
            return f"No run {other_app_id!r} in the store."
        return _dump([f.to_dict() for f in check_thresholds(s, store.get_stages(other_app_id), rules)])

    @tool
    def get_run_summary(other_app_id: str = "") -> str:
        """All scalar metrics for the run under review, or for another run if other_app_id is given.

        Args:
            other_app_id: Optional app ID of another run. Empty for the run under review.
        """
        s = store.get_summary(other_app_id or app_id)
        return _dump(s) if s else f"No run {other_app_id!r} in the store."

    return [get_top_stages, get_stage_details, get_run_history, compare_stages_with_run,
            get_spark_config, check_rules_on_run, get_run_summary]


# --------------------------------------------------------------------------- model
def default_model(model: str = DEFAULT_MODEL, effort: str = "high") -> ChatAnthropic:
    return ChatAnthropic(
        model=model,
        max_tokens=16000,
        thinking={"type": "adaptive"},
        output_config={"effort": effort},
        max_retries=2,
    )


def _text(message: AIMessage) -> str:
    if isinstance(message.content, str):
        return message.content
    return "".join(b.get("text", "") for b in message.content if isinstance(b, dict) and b.get("type") == "text")


# --------------------------------------------------------------------------- graph
def build_graph(store: RunStore, app_id: str, rules: dict, llm: BaseChatModel | None = None,
                model: str = DEFAULT_MODEL, effort: str = "high"):
    """Compile the review graph for one run. ``llm`` defaults to Claude via langchain-anthropic."""
    tools = build_tools(store, app_id, rules)
    holder: dict[str, Any] = {}

    def bound_model():
        if "model" not in holder:  # built lazily so --no-llm never needs credentials
            holder["model"] = (llm or default_model(model, effort)).bind_tools(tools)
        return holder["model"]

    def analyze(state: ReviewState) -> dict:
        analysis = analyze_run(store, state["app_id"], rules)
        holder["analysis"] = analysis
        rule_report = render_markdown(analysis)
        findings = {
            "health": analysis.health,
            "findings": [f.to_dict() for f in analysis.findings],
            "metric_deltas_vs_baseline": [d.to_dict() for d in analysis.deltas],
            "config_changes_vs_previous_run": analysis.config_changes,
            "baseline_run_ids": analysis.baseline_run_ids,
        }
        out: dict[str, Any] = {"rule_report": rule_report, "health": analysis.health, "findings": findings}
        if state.get("use_llm", True):
            out["messages"] = [
                SystemMessage(SYSTEM_PROMPT),
                HumanMessage(
                    f"Review Spark run `{state['app_id']}` of app `{analysis.summary['app_name']}`.\n\n"
                    f"<rule_based_report>\n{rule_report}\n</rule_based_report>\n\n"
                    f"<structured_findings>\n{_dump(findings)}\n</structured_findings>"
                ),
            ]
        return out

    def route_after_analyze(state: ReviewState) -> str:
        return "agent" if state.get("use_llm", True) else "rule_report"

    def rule_report(state: ReviewState) -> dict:
        return {"report": state["rule_report"], "mode": "rules"}

    def agent(state: ReviewState) -> dict:
        response = bound_model().invoke(state["messages"])
        calls = [c["name"] for c in getattr(response, "tool_calls", [])]
        if calls:
            log.info("agent calls: %s", ", ".join(calls))
        return {"messages": [response]}

    def finalize(state: ReviewState) -> dict:
        last = state["messages"][-1]
        stop = (getattr(last, "response_metadata", {}) or {}).get("stop_reason")
        if stop == "refusal":
            log.warning("Claude declined to review %s; falling back to the rule-based report", state["app_id"])
            return {"report": state["rule_report"], "mode": "rules"}
        text = _text(last).strip()
        if stop == "max_tokens":
            text += "\n\n_(report truncated: max_tokens reached)_"
        return {"report": text + "\n", "mode": "agent"}

    g = StateGraph(ReviewState)
    g.add_node("analyze", analyze)
    g.add_node("rule_report", rule_report)
    g.add_node("agent", agent)
    g.add_node("tools", ToolNode(tools))
    g.add_node("finalize", finalize)
    g.add_edge(START, "analyze")
    g.add_conditional_edges("analyze", route_after_analyze, ["agent", "rule_report"])
    g.add_conditional_edges("agent", tools_condition, {"tools": "tools", END: "finalize"})
    g.add_edge("tools", "agent")
    g.add_edge("rule_report", END)
    g.add_edge("finalize", END)
    compiled = g.compile()
    compiled.analysis_holder = holder  # gives callers the Analysis object after a run
    return compiled


def review_run(
    store: RunStore,
    app_id: str,
    rules: dict,
    use_llm: bool = True,
    llm: BaseChatModel | None = None,
    model: str = DEFAULT_MODEL,
    effort: str = "high",
    max_steps: int = 40,
) -> tuple[str, str, Analysis]:
    """Run the graph for one run. Returns (report_markdown, mode, analysis).

    ``max_steps`` caps graph steps (each agent turn and each tool round is one step).
    """
    graph = build_graph(store, app_id, rules, llm, model, effort)
    final = graph.invoke({"app_id": app_id, "use_llm": use_llm}, config={"recursion_limit": max_steps})
    return final["report"], final["mode"], graph.analysis_holder["analysis"]
