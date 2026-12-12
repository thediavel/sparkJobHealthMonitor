"""End-to-end CLI runs over the sample logs."""

import json

from sparkhealth.cli import main


def _lines(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def test_metrics_log_has_one_line_per_run(tmp_path, logs_dir):
    db, metrics = tmp_path / "h.db", tmp_path / "metrics.jsonl"
    base = ["--db", str(db), "--metrics-log", str(metrics)]
    run = base + ["run", str(logs_dir), "--no-llm", "--out-dir", str(tmp_path / "reports")]

    main(run)
    lines = _lines(metrics)
    assert [l["app_id"][-4:] for l in lines] == ["0001", "0002", "0003", "0004"]  # run 5 still in progress
    assert {l["app_id"][-4:]: l["health"] for l in lines}["0004"] == "CRITICAL"
    assert all(l["health"] in ("HEALTHY", "WARNING", "CRITICAL") for l in lines)

    # Re-running and re-analysing must not add lines for runs already logged.
    main(run)
    main(base + ["analyze", "--latest", "daily_sales_etl", "--no-llm", "--out-dir", str(tmp_path / "reports")])
    assert len(_lines(metrics)) == 4

    # When the in-progress run finishes, exactly one new line appears for it.
    d = logs_dir / "eventlog_v2_application_1765000000000_0005"
    (d / "appstatus_application_1765000000000_0005.inprogress").rename(d / "appstatus_application_1765000000000_0005")
    main(run)
    lines = _lines(metrics)
    assert len(lines) == 5 and lines[-1]["app_id"].endswith("0005")


def test_ingest_command_logs_each_run_once(tmp_path, logs_dir):
    base = ["--db", str(tmp_path / "h.db"), "--metrics-log", str(tmp_path / "m.jsonl")]
    main(base + ["ingest", str(logs_dir)])
    main(base + ["ingest", str(logs_dir)])
    main(base + ["run", str(logs_dir), "--no-llm", "--out-dir", str(tmp_path / "r")])
    lines = _lines(tmp_path / "m.jsonl")
    assert len(lines) == 4 and len({l["app_id"] for l in lines}) == 4
    assert all(l["health"] for l in lines)
