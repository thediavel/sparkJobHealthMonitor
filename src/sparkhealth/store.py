"""SQLite-backed history of parsed Spark runs."""

from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path
from typing import Any

from .models import RunMetrics

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    app_id        TEXT PRIMARY KEY,
    app_name      TEXT NOT NULL,
    start_time_ms INTEGER NOT NULL,
    duration_ms   INTEGER NOT NULL,
    summary_json  TEXT NOT NULL,
    config_json   TEXT NOT NULL,
    source_path   TEXT,
    ingested_at   REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS runs_by_app ON runs(app_name, start_time_ms);
CREATE TABLE IF NOT EXISTS stages (
    app_id     TEXT NOT NULL,
    stage_id   INTEGER NOT NULL,
    attempt_id INTEGER NOT NULL,
    name       TEXT,
    data_json  TEXT NOT NULL,
    PRIMARY KEY (app_id, stage_id, attempt_id)
);
CREATE TABLE IF NOT EXISTS reports (
    app_id     TEXT NOT NULL,
    created_at REAL NOT NULL,
    mode       TEXT NOT NULL,
    report_md  TEXT NOT NULL
);
"""


class RunStore:
    def __init__(self, path: str | Path = "sparkhealth.db"):
        self.path = str(path)
        self.conn = sqlite3.connect(self.path)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(SCHEMA)

    def close(self) -> None:
        self.conn.close()

    # ---- writes ---------------------------------------------------------
    def has_run(self, app_id: str) -> bool:
        return self.conn.execute("SELECT 1 FROM runs WHERE app_id=?", (app_id,)).fetchone() is not None

    def has_source(self, source_path: str) -> bool:
        return self.conn.execute("SELECT 1 FROM runs WHERE source_path=?", (source_path,)).fetchone() is not None

    def save_run(self, run: RunMetrics) -> None:
        with self.conn:
            self.conn.execute(
                "INSERT OR REPLACE INTO runs VALUES (?,?,?,?,?,?,?,?)",
                (
                    run.app_id,
                    run.app_name,
                    run.start_time_ms,
                    run.duration_ms,
                    json.dumps(run.summary()),
                    json.dumps(run.spark_config),
                    run.source_path,
                    time.time(),
                ),
            )
            self.conn.execute("DELETE FROM stages WHERE app_id=?", (run.app_id,))
            self.conn.executemany(
                "INSERT INTO stages VALUES (?,?,?,?,?)",
                [
                    (run.app_id, s.stage_id, s.attempt_id, s.name, json.dumps(s.to_dict()))
                    for s in run.stages
                ],
            )

    def save_report(self, app_id: str, mode: str, report_md: str) -> None:
        with self.conn:
            self.conn.execute("INSERT INTO reports VALUES (?,?,?,?)", (app_id, time.time(), mode, report_md))

    # ---- reads ----------------------------------------------------------
    def get_summary(self, app_id: str) -> dict[str, Any] | None:
        row = self.conn.execute("SELECT summary_json FROM runs WHERE app_id=?", (app_id,)).fetchone()
        return json.loads(row["summary_json"]) if row else None

    def get_config(self, app_id: str) -> dict[str, str]:
        row = self.conn.execute("SELECT config_json FROM runs WHERE app_id=?", (app_id,)).fetchone()
        return json.loads(row["config_json"]) if row else {}

    def get_stages(self, app_id: str) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT data_json FROM stages WHERE app_id=? ORDER BY stage_id, attempt_id", (app_id,)
        ).fetchall()
        return [json.loads(r["data_json"]) for r in rows]

    def previous_runs(self, app_name: str, before_ms: int, limit: int) -> list[dict[str, Any]]:
        """Most recent runs of ``app_name`` that started before ``before_ms`` (newest first)."""
        rows = self.conn.execute(
            "SELECT summary_json FROM runs WHERE app_name=? AND start_time_ms<? "
            "ORDER BY start_time_ms DESC LIMIT ?",
            (app_name, before_ms, limit),
        ).fetchall()
        return [json.loads(r["summary_json"]) for r in rows]

    def history(self, app_name: str, limit: int = 20) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT summary_json FROM runs WHERE app_name=? ORDER BY start_time_ms DESC LIMIT ?",
            (app_name, limit),
        ).fetchall()
        return [json.loads(r["summary_json"]) for r in rows]

    def latest_app_id(self, app_name: str) -> str | None:
        row = self.conn.execute(
            "SELECT app_id FROM runs WHERE app_name=? ORDER BY start_time_ms DESC LIMIT 1", (app_name,)
        ).fetchone()
        return row["app_id"] if row else None

    def app_names(self) -> list[str]:
        return [r[0] for r in self.conn.execute("SELECT DISTINCT app_name FROM runs ORDER BY app_name")]
