import json

import gzip

import pytest

from sparkhealth.parser import find_event_logs, is_in_progress, parse_event_log, parse_events


def test_parses_sample_logs(logs_dir):
    files = find_event_logs(logs_dir)
    assert len(files) == 5  # 3 single files + 2 rolling directories
    run = parse_event_log(files[0])
    assert run.app_name == "daily_sales_etl"
    assert run.app_id == "application_1765000000000_0001"
    assert run.jobs_total == 1 and run.stages_total == 5
    assert run.tasks_total == 200 + 40 + 400 + 400 + 20
    assert run.duration_ms > 0
    assert run.spark_config["spark.sql.shuffle.partitions"] == "400"
    assert run.max_concurrent_executors == 10
    assert 0 < run.cpu_efficiency < 1


def test_gzip_log(logs_dir):
    run = parse_event_log(logs_dir / "application_1765000000000_0002.gz")
    assert run.app_id.endswith("0002") and run.tasks_total > 0


def test_rolling_log_dir(tmp_path, logs_dir):
    lines = (logs_dir / "application_1765000000000_0001").read_text().splitlines()
    d = tmp_path / "eventlog_v2_application_1765000000000_0001"
    d.mkdir()
    half = len(lines) // 2
    (d / "events_1_application_1765000000000_0001").write_text("\n".join(lines[:half]) + "\n")
    (d / "events_2_application_1765000000000_0001").write_text("\n".join(lines[half:]) + "\n")
    assert find_event_logs(tmp_path) == [d]
    assert parse_event_log(d).tasks_total == parse_event_log(logs_dir / "application_1765000000000_0001").tasks_total


def test_failed_tasks_and_truncated_line():
    events = [
        {"Event": "SparkListenerApplicationStart", "App Name": "a", "App ID": "app-1", "Timestamp": 1000},
        {"Event": "SparkListenerTaskEnd", "Stage ID": 0, "Stage Attempt ID": 0,
         "Task End Reason": {"Reason": "ExceptionFailure"},
         "Task Info": {"Launch Time": 1000, "Finish Time": 2000, "Failed": True}, "Task Metrics": {}},
        {"Event": "SparkListenerStageCompleted", "Stage Info": {"Stage ID": 0, "Stage Attempt ID": 0,
         "Stage Name": "s", "Number of Tasks": 1, "Submission Time": 1000, "Completion Time": 2500,
         "Failure Reason": "boom"}},
    ]
    run = parse_events(events)
    assert run.tasks_failed == 1 and run.stages_failed == 1
    assert run.end_time_ms == 2000  # no ApplicationEnd: falls back to last task finish


def _same_metrics(a, b):
    assert a.summary() == b.summary()
    assert [s.to_dict() for s in a.stages] == [s.to_dict() for s in b.stages]


def test_sample_split_run_matches_single_file(tmp_path, logs_dir):
    """Run 3 is shipped split into 3 files; stitched together it must equal the unsplit log."""
    rolling = logs_dir / "eventlog_v2_application_1765000000000_0003"
    parts = sorted(p.name for p in rolling.iterdir())
    assert parts == ["appstatus_application_1765000000000_0003", "events_1_application_1765000000000_0003",
                     "events_2_application_1765000000000_0003", "events_3_application_1765000000000_0003"]
    single = tmp_path / "application_1765000000000_0003"
    single.write_text("".join((rolling / p).read_text() for p in parts if p.startswith("events_")))
    _same_metrics(parse_event_log(rolling), parse_event_log(single))
    assert not is_in_progress(rolling)


def test_parts_are_ordered_numerically_not_alphabetically(tmp_path, logs_dir):
    """events_10 must come after events_9, even though it sorts before it as text."""
    lines = (logs_dir / "application_1765000000000_0001").read_text().splitlines(keepends=True)
    d = tmp_path / "eventlog_v2_application_1765000000000_0001"
    d.mkdir()
    size = -(-len(lines) // 12)
    for i in range(12):
        (d / f"events_{i + 1}_application_1765000000000_0001").write_text("".join(lines[i * size:(i + 1) * size]))
    _same_metrics(parse_event_log(d), parse_event_log(logs_dir / "application_1765000000000_0001"))


def test_compressed_parts(tmp_path, logs_dir):
    zstd = pytest.importorskip("zstandard")
    src = logs_dir / "eventlog_v2_application_1765000000000_0003"
    d = tmp_path / src.name
    d.mkdir()
    for p in src.iterdir():
        data = p.read_bytes()
        if p.name.startswith("events_1_"):
            (d / (p.name + ".gz")).write_bytes(gzip.compress(data))
        elif p.name.startswith("events_"):
            (d / (p.name + ".zstd")).write_bytes(zstd.ZstdCompressor().compress(data))
        else:
            (d / p.name).write_bytes(data)
    _same_metrics(parse_event_log(d), parse_event_log(src))


def test_in_progress_rolling_run_is_skipped_until_finished(tmp_path, logs_dir):
    from sparkhealth.cli import ingest
    from sparkhealth.store import RunStore

    running = logs_dir / "eventlog_v2_application_1765000000000_0005"
    assert is_in_progress(running)
    store = RunStore(tmp_path / "h.db")
    ids = ingest(store, [str(logs_dir)], tmp_path / "m.jsonl")
    assert "application_1765000000000_0005" not in ids and len(ids) == 4

    # The run finishes: Spark renames the status marker (here we skip writing the remaining events).
    marker = running / "appstatus_application_1765000000000_0005.inprogress"
    marker.rename(running / "appstatus_application_1765000000000_0005")
    assert ingest(store, [str(logs_dir)], tmp_path / "m.jsonl") == ["application_1765000000000_0005"]
    store.close()
