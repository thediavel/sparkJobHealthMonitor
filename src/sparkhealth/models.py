"""Data classes describing one Spark application run."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass
class StageMetrics:
    stage_id: int
    attempt_id: int
    name: str
    num_tasks: int = 0
    status: str = "unknown"  # succeeded | failed | unknown
    failure_reason: str | None = None
    duration_ms: int = 0
    failed_tasks: int = 0
    executor_run_time_ms: int = 0
    executor_cpu_time_ms: int = 0
    jvm_gc_time_ms: int = 0
    input_bytes: int = 0
    output_bytes: int = 0
    shuffle_read_bytes: int = 0
    shuffle_write_bytes: int = 0
    shuffle_fetch_wait_ms: int = 0
    memory_bytes_spilled: int = 0
    disk_bytes_spilled: int = 0
    peak_execution_memory: int = 0
    task_duration_median_ms: float = 0.0
    task_duration_p95_ms: float = 0.0
    task_duration_max_ms: float = 0.0

    @property
    def skew_ratio(self) -> float:
        """Max task duration divided by median task duration (1.0 = no skew)."""
        if self.task_duration_median_ms <= 0:
            return 1.0
        return self.task_duration_max_ms / self.task_duration_median_ms

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["skew_ratio"] = round(self.skew_ratio, 2)
        return d


@dataclass
class RunMetrics:
    app_id: str
    app_name: str
    start_time_ms: int = 0
    end_time_ms: int = 0
    spark_version: str | None = None
    user: str | None = None
    source_path: str | None = None

    jobs_total: int = 0
    jobs_failed: int = 0
    stages_total: int = 0
    stages_failed: int = 0
    tasks_total: int = 0
    tasks_failed: int = 0
    tasks_killed: int = 0
    tasks_speculative: int = 0

    executor_run_time_ms: int = 0
    executor_cpu_time_ms: int = 0
    jvm_gc_time_ms: int = 0
    input_bytes: int = 0
    output_bytes: int = 0
    shuffle_read_bytes: int = 0
    shuffle_write_bytes: int = 0
    shuffle_fetch_wait_ms: int = 0
    memory_bytes_spilled: int = 0
    disk_bytes_spilled: int = 0
    peak_execution_memory_max: int = 0

    executors_added: int = 0
    executors_removed: int = 0
    max_concurrent_executors: int = 0
    total_executor_cores: int = 0

    spark_config: dict[str, str] = field(default_factory=dict)
    stages: list[StageMetrics] = field(default_factory=list)

    # ---- derived metrics -------------------------------------------------
    @property
    def duration_ms(self) -> int:
        if self.start_time_ms and self.end_time_ms:
            return max(0, self.end_time_ms - self.start_time_ms)
        return 0

    @property
    def gc_ratio(self) -> float:
        return self.jvm_gc_time_ms / self.executor_run_time_ms if self.executor_run_time_ms else 0.0

    @property
    def cpu_efficiency(self) -> float:
        return self.executor_cpu_time_ms / self.executor_run_time_ms if self.executor_run_time_ms else 0.0

    @property
    def shuffle_fetch_wait_ratio(self) -> float:
        return self.shuffle_fetch_wait_ms / self.executor_run_time_ms if self.executor_run_time_ms else 0.0

    @property
    def task_failure_rate(self) -> float:
        return self.tasks_failed / self.tasks_total if self.tasks_total else 0.0

    @property
    def max_stage_skew_ratio(self) -> float:
        return max((s.skew_ratio for s in self.stages if s.num_tasks >= 2), default=1.0)

    def summary(self) -> dict[str, Any]:
        """Flat dict of the scalar metrics that are stored, compared and logged."""
        return {
            "app_id": self.app_id,
            "app_name": self.app_name,
            "start_time_ms": self.start_time_ms,
            "end_time_ms": self.end_time_ms,
            "spark_version": self.spark_version,
            "duration_ms": self.duration_ms,
            "jobs_total": self.jobs_total,
            "jobs_failed": self.jobs_failed,
            "stages_total": self.stages_total,
            "stages_failed": self.stages_failed,
            "tasks_total": self.tasks_total,
            "tasks_failed": self.tasks_failed,
            "tasks_killed": self.tasks_killed,
            "tasks_speculative": self.tasks_speculative,
            "executor_run_time_ms": self.executor_run_time_ms,
            "executor_cpu_time_ms": self.executor_cpu_time_ms,
            "jvm_gc_time_ms": self.jvm_gc_time_ms,
            "gc_ratio": round(self.gc_ratio, 4),
            "cpu_efficiency": round(self.cpu_efficiency, 4),
            "input_bytes": self.input_bytes,
            "output_bytes": self.output_bytes,
            "shuffle_read_bytes": self.shuffle_read_bytes,
            "shuffle_write_bytes": self.shuffle_write_bytes,
            "shuffle_fetch_wait_ms": self.shuffle_fetch_wait_ms,
            "shuffle_fetch_wait_ratio": round(self.shuffle_fetch_wait_ratio, 4),
            "memory_bytes_spilled": self.memory_bytes_spilled,
            "disk_bytes_spilled": self.disk_bytes_spilled,
            "peak_execution_memory_max": self.peak_execution_memory_max,
            "task_failure_rate": round(self.task_failure_rate, 4),
            "max_stage_skew_ratio": round(self.max_stage_skew_ratio, 2),
            "executors_added": self.executors_added,
            "executors_removed": self.executors_removed,
            "max_concurrent_executors": self.max_concurrent_executors,
            "total_executor_cores": self.total_executor_cores,
        }
