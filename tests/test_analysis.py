from sparkhealth.analysis import analyze_run, compare_with_baseline
from sparkhealth.report import render_markdown


def test_healthy_run(store, rules):
    a = analyze_run(store, "application_1765000000000_0003", rules)
    assert len(a.baseline_run_ids) == 2
    assert not [f for f in a.findings if f.severity == "critical"]
    assert a.config_changes == {}


def test_regressed_run_detected(store, rules):
    a = analyze_run(store, "application_1765000000000_0004", rules)
    assert a.health == "CRITICAL"
    ids = {f.id for f in a.findings}
    assert {"stage_skew", "disk_spill", "high_gc"} <= ids
    regressed = {d.metric for d in a.regressions}
    assert {"duration_ms", "jvm_gc_time_ms", "disk_bytes_spilled"} <= regressed
    assert a.config_changes["spark.sql.shuffle.partitions"] == {"previous": "400", "current": "50"}
    assert a.stage_changes[0]["stage_name"].startswith("join")
    md = render_markdown(a)
    assert "CRITICAL" in md and "spark.sql.shuffle.partitions" in md and "skewJoin" in md


def test_first_run_has_no_baseline(store, rules):
    a = analyze_run(store, "application_1765000000000_0001", rules)
    assert a.baseline_run_ids == [] and a.deltas == []
    assert "First recorded run" in render_markdown(a)


def test_higher_is_better_direction(rules):
    deltas = compare_with_baseline({"cpu_efficiency": 0.4}, [{"cpu_efficiency": 0.8}], rules)
    d = next(x for x in deltas if x.metric == "cpu_efficiency")
    assert d.status == "regressed" and d.severity == "critical"


def test_ingest_is_idempotent(store, logs_dir, tmp_path):
    from sparkhealth.cli import ingest
    assert ingest(store, [str(logs_dir)], tmp_path / "m.jsonl") == []
