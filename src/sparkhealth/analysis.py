"""Deterministic analysis: rule checks and run-over-run comparison."""

from __future__ import annotations

import operator
import statistics
from dataclasses import asdict, dataclass
from importlib import resources
from pathlib import Path
from typing import Any

import yaml

from .store import RunStore

_OPS = {">": operator.gt, ">=": operator.ge, "<": operator.lt, "<=": operator.le}
SEVERITY_ORDER = {"critical": 0, "warning": 1, "info": 2}


def load_rules(path: str | Path | None = None) -> dict[str, Any]:
    """Load the rules file, falling back to the packaged defaults for missing sections."""
    defaults = yaml.safe_load(resources.files("sparkhealth").joinpath("default_rules.yaml").read_text())
    if path is None:
        return defaults
    custom = yaml.safe_load(Path(path).read_text()) or {}
    merged = dict(defaults)
    merged.update(custom)
    return merged


@dataclass
class Finding:
    id: str
    severity: str  # critical | warning | info
    scope: str  # "run" or "stage <id>"
    message: str
    metric: str | None = None
    value: float | None = None
    threshold: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class MetricDelta:
    metric: str
    current: float
    baseline: float
    delta_pct: float | None
    status: str  # regressed | improved | stable | new
    severity: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _fmt(v: float) -> str:
    if isinstance(v, float) and v < 10:
        return f"{v:.3g}"
    return f"{v:,.0f}"


def check_thresholds(summary: dict, stages: list[dict], rules: dict) -> list[Finding]:
    findings: list[Finding] = []
    for rule in rules.get("thresholds", []):
        metric = rule["metric"]
        value = summary.get(metric)
        if value is None:
            continue
        op = _OPS[rule.get("op", ">")]
        for sev, key in (("critical", "crit"), ("warning", "warn")):
            if key in rule and op(value, rule[key]):
                findings.append(
                    Finding(
                        id=rule["id"],
                        severity=sev,
                        scope="run",
                        metric=metric,
                        value=value,
                        threshold=rule[key],
                        message=f"{metric} = {_fmt(value)} ({rule.get('op', '>')} {_fmt(rule[key])})",
                    )
                )
                break

    sla = (rules.get("apps") or {}).get(summary.get("app_name"), {}).get("sla_duration_ms")
    if sla and summary.get("duration_ms", 0) > sla:
        findings.append(
            Finding(
                id="sla_breach",
                severity="critical",
                scope="run",
                metric="duration_ms",
                value=summary["duration_ms"],
                threshold=sla,
                message=f"Run took {summary['duration_ms'] / 60000:.1f} min, SLA is {sla / 60000:.1f} min",
            )
        )

    sr = rules.get("stage_rules", {})
    for st in stages:
        if st.get("num_tasks", 0) < sr.get("min_tasks", 10):
            continue
        if st.get("duration_ms", 0) < sr.get("min_stage_duration_ms", 0):
            continue
        scope = f"stage {st['stage_id']}"
        skew = sr.get("skew_ratio", {})
        for sev, key in (("critical", "crit"), ("warning", "warn")):
            if key in skew and st["skew_ratio"] > skew[key]:
                findings.append(
                    Finding(
                        id="stage_skew",
                        severity=sev,
                        scope=scope,
                        metric="skew_ratio",
                        value=st["skew_ratio"],
                        threshold=skew[key],
                        message=(
                            f"'{st['name']}': slowest task {st['task_duration_max_ms'] / 1000:.0f}s vs "
                            f"median {st['task_duration_median_ms'] / 1000:.1f}s (skew x{st['skew_ratio']:.1f})"
                        ),
                    )
                )
                break
        spill = sr.get("disk_spill_bytes", {})
        if "warn" in spill and st.get("disk_bytes_spilled", 0) > spill["warn"]:
            findings.append(
                Finding(
                    id="stage_disk_spill",
                    severity="warning",
                    scope=scope,
                    metric="disk_bytes_spilled",
                    value=st["disk_bytes_spilled"],
                    threshold=spill["warn"],
                    message=f"'{st['name']}' spilled {st['disk_bytes_spilled'] / 2**30:.2f} GiB to disk",
                )
            )
        if st.get("status") == "failed":
            findings.append(
                Finding(
                    id="stage_failed",
                    severity="critical",
                    scope=scope,
                    message=f"'{st['name']}' failed: {(st.get('failure_reason') or '')[:300]}",
                )
            )
    return sorted(findings, key=lambda f: SEVERITY_ORDER[f.severity])


def compare_with_baseline(summary: dict, previous: list[dict], rules: dict) -> list[MetricDelta]:
    """Compare a run's metrics with the median of previous runs."""
    deltas: list[MetricDelta] = []
    for metric, cfg in rules.get("regression", {}).items():
        cur = summary.get(metric)
        hist = [p[metric] for p in previous if p.get(metric) is not None]
        if cur is None or not hist:
            continue
        base = float(statistics.median(hist))
        if base == 0:
            status = "stable" if cur == 0 else "new"
            deltas.append(MetricDelta(metric, cur, base, None, status, "warning" if status == "new" else None))
            continue
        pct = (cur - base) / abs(base) * 100
        bad_pct = pct if cfg.get("better", "lower") == "lower" else -pct
        severity = None
        if bad_pct >= cfg.get("crit_pct", float("inf")):
            status, severity = "regressed", "critical"
        elif bad_pct >= cfg.get("warn_pct", float("inf")):
            status, severity = "regressed", "warning"
        elif bad_pct <= -cfg.get("warn_pct", float("inf")):
            status = "improved"
        else:
            status = "stable"
        deltas.append(MetricDelta(metric, cur, round(base, 4), round(pct, 1), status, severity))
    return deltas


def config_diff(current: dict[str, str], previous: dict[str, str]) -> dict[str, dict[str, str | None]]:
    keys = set(current) | set(previous)
    return {
        k: {"previous": previous.get(k), "current": current.get(k)}
        for k in sorted(keys)
        if current.get(k) != previous.get(k)
    }


def stage_comparison(current: list[dict], previous: list[dict], top: int = 10) -> list[dict]:
    """Match stages by name with the previous run and report the largest duration changes."""

    def by_name(stages: list[dict]) -> dict[str, dict]:
        out: dict[str, dict] = {}
        for s in stages:
            agg = out.setdefault(s["name"], {"duration_ms": 0, "num_tasks": 0, "disk_bytes_spilled": 0,
                                             "shuffle_read_bytes": 0, "skew_ratio": 1.0})
            agg["duration_ms"] += s.get("duration_ms", 0)
            agg["num_tasks"] += s.get("num_tasks", 0)
            agg["disk_bytes_spilled"] += s.get("disk_bytes_spilled", 0)
            agg["shuffle_read_bytes"] += s.get("shuffle_read_bytes", 0)
            agg["skew_ratio"] = max(agg["skew_ratio"], s.get("skew_ratio", 1.0))
        return out

    cur, prev = by_name(current), by_name(previous)
    rows = []
    for name, c in cur.items():
        p = prev.get(name)
        rows.append({
            "stage_name": name,
            "current": c,
            "previous": p,
            "duration_change_ms": c["duration_ms"] - (p["duration_ms"] if p else 0),
            "is_new_stage": p is None,
        })
    for name in prev.keys() - cur.keys():
        rows.append({"stage_name": name, "current": None, "previous": prev[name],
                     "duration_change_ms": -prev[name]["duration_ms"], "is_new_stage": False,
                     "removed": True})
    rows.sort(key=lambda r: abs(r["duration_change_ms"]), reverse=True)
    return rows[:top]


@dataclass
class Analysis:
    summary: dict
    stages: list[dict]
    findings: list[Finding]
    deltas: list[MetricDelta]
    config_changes: dict
    stage_changes: list[dict]
    baseline_run_ids: list[str]

    @property
    def regressions(self) -> list[MetricDelta]:
        return [d for d in self.deltas if d.status in ("regressed", "new")]

    @property
    def health(self) -> str:
        sev = [f.severity for f in self.findings] + [d.severity for d in self.deltas if d.severity]
        if "critical" in sev:
            return "CRITICAL"
        if "warning" in sev:
            return "WARNING"
        return "HEALTHY"


def analyze_run(store: RunStore, app_id: str, rules: dict) -> Analysis:
    summary = store.get_summary(app_id)
    if summary is None:
        raise KeyError(f"No run with app_id {app_id!r} in the store")
    stages = store.get_stages(app_id)
    previous = store.previous_runs(summary["app_name"], summary["start_time_ms"], rules.get("baseline_runs", 5))
    prev_id = previous[0]["app_id"] if previous else None
    return Analysis(
        summary=summary,
        stages=stages,
        findings=check_thresholds(summary, stages, rules),
        deltas=compare_with_baseline(summary, previous, rules),
        config_changes=config_diff(store.get_config(app_id), store.get_config(prev_id)) if prev_id else {},
        stage_changes=stage_comparison(stages, store.get_stages(prev_id)) if prev_id else [],
        baseline_run_ids=[p["app_id"] for p in previous],
    )
