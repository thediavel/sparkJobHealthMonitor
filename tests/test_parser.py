import json

from sparkhealth.parser import find_event_logs, parse_event_log, parse_events


def test_parses_sample_logs(logs_dir):
    files = find_event_logs(logs_dir)
    assert len(files) == 4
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
