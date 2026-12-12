"""Parse Spark event logs (the JSON-lines files written to spark.eventLog.dir).

Supports:
  * plain, ``.gz`` and ``.zstd``/``.zst`` single-file event logs
  * rolling event log directories (``eventlog_v2_<appId>/events_<n>_<appId>[.codec]``)
  * in-progress logs (``.inprogress`` suffix or ``appstatus_*.inprogress`` marker) -
    parsed as far as they go; see :func:`is_in_progress` (the CLI skips them)
"""

from __future__ import annotations

import gzip
import io
import json
import logging
import re
import statistics
from pathlib import Path
from typing import IO, Iterable, Iterator

from .models import RunMetrics, StageMetrics

log = logging.getLogger(__name__)

# Spark properties worth keeping for comparisons and tuning advice.
INTERESTING_CONF_PREFIXES = (
    "spark.executor.",
    "spark.driver.memory",
    "spark.driver.cores",
    "spark.driver.maxResultSize",
    "spark.sql.shuffle.partitions",
    "spark.sql.adaptive.",
    "spark.sql.autoBroadcastJoinThreshold",
    "spark.sql.files.maxPartitionBytes",
    "spark.default.parallelism",
    "spark.dynamicAllocation.",
    "spark.memory.",
    "spark.serializer",
    "spark.speculation",
    "spark.shuffle.",
    "spark.task.cpus",
    "spark.master",
    "spark.submit.deployMode",
)


class UnsupportedCodecError(RuntimeError):
    pass


def _open_event_file(path: Path) -> IO[str]:
    name = path.name.removesuffix(".inprogress").removesuffix(".compact")
    if name.endswith(".gz"):
        return io.TextIOWrapper(gzip.open(path, "rb"), encoding="utf-8", errors="replace")
    if name.endswith((".zstd", ".zst")):
        try:
            import zstandard  # type: ignore
        except ImportError as exc:  # pragma: no cover - depends on env
            raise UnsupportedCodecError(
                f"{path} is zstd-compressed; install the 'zstd' extra: pip install 'sparkhealth[zstd]'"
            ) from exc
        reader = zstandard.ZstdDecompressor().stream_reader(open(path, "rb"), read_across_frames=True)
        return io.TextIOWrapper(reader, encoding="utf-8", errors="replace")
    if name.endswith((".lz4", ".snappy", ".lzf")):
        raise UnsupportedCodecError(
            f"{path}: Spark's {name.rsplit('.', 1)[-1]} codec isn't supported yet. "
            "Set spark.eventLog.compression.codec=zstd (or disable compression) for monitored jobs."
        )
    return open(path, "r", encoding="utf-8", errors="replace")


def is_in_progress(path: str | Path) -> bool:
    """True while Spark is still writing the log.

    Single files carry an ``.inprogress`` suffix; rolling log directories hold an
    ``appstatus_<appId>.inprogress`` marker that Spark renames when the app ends.
    """
    path = Path(path)
    if path.is_dir():
        return any(p.name.startswith("appstatus_") and p.name.endswith(".inprogress") for p in path.iterdir())
    return path.name.endswith(".inprogress")


def _rolling_files(directory: Path) -> list[Path]:
    def index(p: Path) -> int:
        m = re.match(r"events_(\d+)_", p.name)
        return int(m.group(1)) if m else 0

    return sorted((p for p in directory.iterdir() if p.name.startswith("events_")), key=index)


def iter_events(path: str | Path) -> Iterator[dict]:
    """Yield decoded events from an event log file or rolling event log directory."""
    path = Path(path)
    files = _rolling_files(path) if path.is_dir() else [path]
    for f in files:
        with _open_event_file(f) as fh:
            for lineno, line in enumerate(fh, 1):
                line = line.strip()
                if not line:
                    continue
                try:
                    yield json.loads(line)
                except json.JSONDecodeError:
                    # Truncated final line in an in-progress log is common.
                    log.debug("Skipping malformed line %s:%d", f, lineno)


def find_event_logs(root: str | Path) -> list[Path]:
    """Return every event log (file or rolling dir) under ``root``."""
    root = Path(root)
    if root.is_file() or (root.is_dir() and root.name.startswith("eventlog_v2_")):
        return [root]
    found: list[Path] = []
    for p in sorted(root.iterdir()):
        if p.name.startswith("."):
            continue
        if p.is_dir() and p.name.startswith("eventlog_v2_"):
            found.append(p)
        elif p.is_file() and (p.name.startswith(("app-", "application_", "local-")) or ".json" in p.name):
            found.append(p)
    return found


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    k = (len(ordered) - 1) * pct
    lo, hi = int(k), min(int(k) + 1, len(ordered) - 1)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (k - lo)


def _props(raw) -> dict[str, str]:
    # Spark writes properties as an object; some tools emit [[k, v], ...].
    if isinstance(raw, dict):
        return {str(k): str(v) for k, v in raw.items()}
    if isinstance(raw, list):
        return {str(kv[0]): str(kv[1]) for kv in raw if isinstance(kv, (list, tuple)) and len(kv) == 2}
    return {}


def parse_event_log(path: str | Path) -> RunMetrics:
    """Parse one application's event log into a :class:`RunMetrics`."""
    return parse_events(iter_events(path), source_path=str(path))


def parse_events(events: Iterable[dict], source_path: str | None = None) -> RunMetrics:
    run = RunMetrics(app_id="unknown", app_name="unknown", source_path=source_path)
    stages: dict[tuple[int, int], StageMetrics] = {}
    task_durations: dict[tuple[int, int], list[float]] = {}
    live_executors: set[str] = set()
    last_task_finish = 0

    def stage_for(sid: int, aid: int, name: str = "") -> StageMetrics:
        key = (sid, aid)
        if key not in stages:
            stages[key] = StageMetrics(stage_id=sid, attempt_id=aid, name=name)
        elif name and not stages[key].name:
            stages[key].name = name
        return stages[key]

    for ev in events:
        etype = ev.get("Event")

        if etype == "SparkListenerLogStart":
            run.spark_version = ev.get("Spark Version")

        elif etype == "SparkListenerApplicationStart":
            run.app_name = ev.get("App Name", run.app_name)
            run.app_id = ev.get("App ID", run.app_id)
            run.start_time_ms = ev.get("Timestamp", 0)
            run.user = ev.get("User")

        elif etype == "SparkListenerApplicationEnd":
            run.end_time_ms = ev.get("Timestamp", 0)

        elif etype == "SparkListenerEnvironmentUpdate":
            props = _props(ev.get("Spark Properties", {}))
            run.spark_config = {
                k: v for k, v in sorted(props.items()) if k.startswith(INTERESTING_CONF_PREFIXES)
            }
            if run.app_name == "unknown" and "spark.app.name" in props:
                run.app_name = props["spark.app.name"]

        elif etype == "SparkListenerJobStart":
            run.jobs_total += 1

        elif etype == "SparkListenerJobEnd":
            result = (ev.get("Job Result") or {}).get("Result", "JobSucceeded")
            if result != "JobSucceeded":
                run.jobs_failed += 1

        elif etype == "SparkListenerStageCompleted":
            info = ev.get("Stage Info", {})
            st = stage_for(info.get("Stage ID", -1), info.get("Stage Attempt ID", 0), info.get("Stage Name", ""))
            st.num_tasks = info.get("Number of Tasks", st.num_tasks)
            sub, comp = info.get("Submission Time"), info.get("Completion Time")
            if sub and comp:
                st.duration_ms = comp - sub
            st.failure_reason = info.get("Failure Reason")
            st.status = "failed" if st.failure_reason else "succeeded"

        elif etype == "SparkListenerTaskEnd":
            sid, aid = ev.get("Stage ID", -1), ev.get("Stage Attempt ID", 0)
            st = stage_for(sid, aid)
            tinfo = ev.get("Task Info", {}) or {}
            reason = (ev.get("Task End Reason") or {}).get("Reason", "Success")
            run.tasks_total += 1
            if tinfo.get("Speculative"):
                run.tasks_speculative += 1
            if tinfo.get("Killed") or reason == "TaskKilled":
                run.tasks_killed += 1
            elif tinfo.get("Failed") or reason != "Success":
                run.tasks_failed += 1
                st.failed_tasks += 1

            launch, finish = tinfo.get("Launch Time", 0), tinfo.get("Finish Time", 0)
            if launch and finish:
                task_durations.setdefault((sid, aid), []).append(finish - launch)
                last_task_finish = max(last_task_finish, finish)

            m = ev.get("Task Metrics") or {}
            run_time = m.get("Executor Run Time", 0)
            cpu_ms = m.get("Executor CPU Time", 0) // 1_000_000  # ns -> ms
            gc = m.get("JVM GC Time", 0)
            inp = (m.get("Input Metrics") or {}).get("Bytes Read", 0)
            out = (m.get("Output Metrics") or {}).get("Bytes Written", 0)
            srm = m.get("Shuffle Read Metrics") or {}
            sread = srm.get("Remote Bytes Read", 0) + srm.get("Local Bytes Read", 0)
            fetch_wait = srm.get("Fetch Wait Time", 0)
            swrite = (m.get("Shuffle Write Metrics") or {}).get("Shuffle Bytes Written", 0)
            mspill, dspill = m.get("Memory Bytes Spilled", 0), m.get("Disk Bytes Spilled", 0)
            peak = m.get("Peak Execution Memory", 0)

            for target in (run, st):
                target.executor_run_time_ms += run_time
                target.executor_cpu_time_ms += cpu_ms
                target.jvm_gc_time_ms += gc
                target.input_bytes += inp
                target.output_bytes += out
                target.shuffle_read_bytes += sread
                target.shuffle_write_bytes += swrite
                target.shuffle_fetch_wait_ms += fetch_wait
                target.memory_bytes_spilled += mspill
                target.disk_bytes_spilled += dspill
            st.peak_execution_memory = max(st.peak_execution_memory, peak)
            run.peak_execution_memory_max = max(run.peak_execution_memory_max, peak)

        elif etype == "SparkListenerExecutorAdded":
            run.executors_added += 1
            live_executors.add(str(ev.get("Executor ID")))
            run.max_concurrent_executors = max(run.max_concurrent_executors, len(live_executors))
            run.total_executor_cores += (ev.get("Executor Info") or {}).get("Total Cores", 0)

        elif etype == "SparkListenerExecutorRemoved":
            run.executors_removed += 1
            live_executors.discard(str(ev.get("Executor ID")))

    for key, durations in task_durations.items():
        st = stages[key]
        st.task_duration_median_ms = float(statistics.median(durations))
        st.task_duration_p95_ms = _percentile(durations, 0.95)
        st.task_duration_max_ms = float(max(durations))

    run.stages = sorted(stages.values(), key=lambda s: (s.stage_id, s.attempt_id))
    run.stages_total = len(run.stages)
    run.stages_failed = sum(1 for s in run.stages if s.status == "failed")
    if not run.end_time_ms and last_task_finish:
        run.end_time_ms = last_task_finish  # in-progress or crashed app
    return run
