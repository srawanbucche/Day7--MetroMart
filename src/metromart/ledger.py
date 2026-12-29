"""Durable Ingestion Ledger, Watermark Store, Pipeline Audit Runs, and CloudWatch Metrics."""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


class IngestionLedger:
    """SQLite-backed state store mirroring DynamoDB ledger + Glue Job Bookmark + CloudWatch metrics."""

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS ingestion_ledger (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    object_key TEXT NOT NULL,
                    version_id TEXT NOT NULL,
                    source TEXT NOT NULL,
                    ingest_date TEXT NOT NULL,
                    run_id TEXT NOT NULL,
                    checksum_sha256 TEXT NOT NULL,
                    size_bytes INTEGER NOT NULL,
                    record_count INTEGER DEFAULT 0,
                    arrival_time TEXT NOT NULL,
                    processed_time TEXT,
                    state TEXT NOT NULL,
                    encryption_key_id TEXT,
                    storage_class TEXT DEFAULT 'STANDARD',
                    notes TEXT,
                    UNIQUE(object_key, version_id)
                );

                CREATE TABLE IF NOT EXISTS watermarks (
                    source TEXT PRIMARY KEY,
                    last_event_time TEXT,
                    last_ingest_date TEXT,
                    last_sequence_number TEXT,
                    last_run_id TEXT,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS pipeline_runs (
                    run_id TEXT PRIMARY KEY,
                    pipeline_name TEXT NOT NULL,
                    stage TEXT NOT NULL,
                    start_time TEXT NOT NULL,
                    end_time TEXT,
                    duration_sec REAL DEFAULT 0.0,
                    status TEXT NOT NULL,
                    source_count INTEGER DEFAULT 0,
                    output_count INTEGER DEFAULT 0,
                    rejected_count INTEGER DEFAULT 0,
                    duplicate_count INTEGER DEFAULT 0,
                    late_event_count INTEGER DEFAULT 0,
                    error_summary TEXT,
                    metadata_json TEXT
                );

                CREATE TABLE IF NOT EXISTS dataset_quality_metrics (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id TEXT NOT NULL,
                    source TEXT NOT NULL,
                    recorded_at TEXT NOT NULL,
                    input_count INTEGER NOT NULL,
                    accepted_count INTEGER NOT NULL,
                    rejected_count INTEGER NOT NULL,
                    duplicate_count INTEGER NOT NULL,
                    late_event_count INTEGER DEFAULT 0,
                    ingestion_latency_p50_sec REAL DEFAULT 0.0,
                    ingestion_latency_p95_sec REAL DEFAULT 0.0,
                    ingestion_latency_max_sec REAL DEFAULT 0.0,
                    freshness_minutes REAL DEFAULT 0.0,
                    rejection_rate_pct REAL DEFAULT 0.0,
                    duplicate_rate_pct REAL DEFAULT 0.0,
                    status TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS cloudwatch_metrics (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    namespace TEXT NOT NULL,
                    metric_name TEXT NOT NULL,
                    dimensions_json TEXT NOT NULL,
                    value REAL NOT NULL,
                    unit TEXT NOT NULL,
                    timestamp TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS cloudwatch_alarms (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    alarm_name TEXT NOT NULL,
                    metric_name TEXT NOT NULL,
                    state TEXT NOT NULL,
                    threshold REAL NOT NULL,
                    observed_value REAL NOT NULL,
                    reason TEXT NOT NULL,
                    evaluated_at TEXT NOT NULL
                );
                """
            )

    def has_checksum(self, source: str, checksum_sha256: str, states: tuple[str, ...] = ("SUCCEEDED", "LANDED")) -> dict[str, Any] | None:
        placeholders = ",".join("?" for _ in states)
        with self._connect() as conn:
            row = conn.execute(
                f"SELECT * FROM ingestion_ledger WHERE source = ? AND checksum_sha256 = ? AND state IN ({placeholders}) ORDER BY id DESC LIMIT 1",
                (source, checksum_sha256, *states),
            ).fetchone()
            return dict(row) if row else None

    def register_arrival(
        self,
        *,
        object_key: str,
        version_id: str,
        source: str,
        ingest_date: str,
        run_id: str,
        checksum_sha256: str,
        size_bytes: int,
        record_count: int = 0,
        state: str = "LANDED",
        encryption_key_id: str | None = None,
        notes: str | None = None,
    ) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO ingestion_ledger (
                    object_key, version_id, source, ingest_date, run_id,
                    checksum_sha256, size_bytes, record_count, arrival_time,
                    state, encryption_key_id, notes
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    object_key,
                    version_id,
                    source,
                    ingest_date,
                    run_id,
                    checksum_sha256,
                    size_bytes,
                    record_count,
                    now,
                    state,
                    encryption_key_id,
                    notes,
                ),
            )

    def update_state(self, object_key: str, version_id: str, state: str, *, notes: str | None = None) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._connect() as conn:
            if notes is not None:
                conn.execute(
                    "UPDATE ingestion_ledger SET state = ?, processed_time = ?, notes = ? WHERE object_key = ? AND version_id = ?",
                    (state, now, notes, object_key, version_id),
                )
            else:
                conn.execute(
                    "UPDATE ingestion_ledger SET state = ?, processed_time = ? WHERE object_key = ? AND version_id = ?",
                    (state, now, object_key, version_id),
                )

    def list_entries(self, source: str | None = None, state: str | None = None) -> list[dict[str, Any]]:
        query = "SELECT * FROM ingestion_ledger WHERE 1=1"
        params: list[Any] = []
        if source:
            query += " AND source = ?"
            params.append(source)
        if state:
            query += " AND state = ?"
            params.append(state)
        query += " ORDER BY id ASC"
        with self._connect() as conn:
            return [dict(r) for r in conn.execute(query, params).fetchall()]

    def get_watermark(self, source: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM watermarks WHERE source = ?", (source,)).fetchone()
            return dict(row) if row else None

    def set_watermark(
        self,
        source: str,
        *,
        last_event_time: str | None = None,
        last_ingest_date: str | None = None,
        last_sequence_number: str | None = None,
        last_run_id: str | None = None,
    ) -> None:
        now = datetime.now(timezone.utc).isoformat()
        existing = self.get_watermark(source)
        # Watermarks advance monotonically unless explicitly initialized
        final_event_time = max(
            [v for v in (existing.get("last_event_time") if existing else None, last_event_time) if v],
            default=None,
        )
        final_ingest_date = max(
            [v for v in (existing.get("last_ingest_date") if existing else None, last_ingest_date) if v],
            default=None,
        )
        final_seq = last_sequence_number or (existing.get("last_sequence_number") if existing else None)
        final_run = last_run_id or (existing.get("last_run_id") if existing else None)
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO watermarks (source, last_event_time, last_ingest_date, last_sequence_number, last_run_id, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(source) DO UPDATE SET
                    last_event_time = excluded.last_event_time,
                    last_ingest_date = excluded.last_ingest_date,
                    last_sequence_number = excluded.last_sequence_number,
                    last_run_id = excluded.last_run_id,
                    updated_at = excluded.updated_at
                """,
                (source, final_event_time, final_ingest_date, final_seq, final_run, now),
            )

    def start_run(self, run_id: str, pipeline_name: str, stage: str, metadata: dict[str, Any] | None = None) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO pipeline_runs
                (run_id, pipeline_name, stage, start_time, status, metadata_json)
                VALUES (?, ?, ?, ?, 'RUNNING', ?)
                """,
                (run_id, pipeline_name, stage, now, json.dumps(metadata or {})),
            )

    def finish_run(
        self,
        run_id: str,
        *,
        status: str,
        source_count: int = 0,
        output_count: int = 0,
        rejected_count: int = 0,
        duplicate_count: int = 0,
        late_event_count: int = 0,
        error_summary: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        now_dt = datetime.now(timezone.utc)
        now = now_dt.isoformat()
        with self._connect() as conn:
            row = conn.execute("SELECT start_time FROM pipeline_runs WHERE run_id = ?", (run_id,)).fetchone()
            duration = 0.0
            if row and row["start_time"]:
                start_dt = datetime.fromisoformat(row["start_time"])
                duration = round(max((now_dt - start_dt).total_seconds(), 0.0), 4)
            conn.execute(
                """
                UPDATE pipeline_runs SET
                    end_time = ?, duration_sec = ?, status = ?,
                    source_count = ?, output_count = ?, rejected_count = ?,
                    duplicate_count = ?, late_event_count = ?,
                    error_summary = ?, metadata_json = COALESCE(?, metadata_json)
                WHERE run_id = ?
                """,
                (
                    now,
                    duration,
                    status,
                    source_count,
                    output_count,
                    rejected_count,
                    duplicate_count,
                    late_event_count,
                    error_summary,
                    json.dumps(metadata) if metadata is not None else None,
                    run_id,
                ),
            )

    def record_quality_metric(self, metric: dict[str, Any]) -> None:
        now = datetime.now(timezone.utc).isoformat()
        input_cnt = max(int(metric.get("input_count", 0)), 0)
        rej_cnt = int(metric.get("rejected_count", 0))
        dup_cnt = int(metric.get("duplicate_count", 0))
        rej_rate = round((rej_cnt / input_cnt) * 100.0, 3) if input_cnt > 0 else 0.0
        dup_rate = round((dup_cnt / input_cnt) * 100.0, 3) if input_cnt > 0 else 0.0
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO dataset_quality_metrics (
                    run_id, source, recorded_at, input_count, accepted_count,
                    rejected_count, duplicate_count, late_event_count,
                    ingestion_latency_p50_sec, ingestion_latency_p95_sec, ingestion_latency_max_sec,
                    freshness_minutes, rejection_rate_pct, duplicate_rate_pct, status
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    metric["run_id"],
                    metric["source"],
                    now,
                    input_cnt,
                    int(metric.get("accepted_count", 0)),
                    rej_cnt,
                    dup_cnt,
                    int(metric.get("late_event_count", 0)),
                    float(metric.get("ingestion_latency_p50_sec", 0.0)),
                    float(metric.get("ingestion_latency_p95_sec", 0.0)),
                    float(metric.get("ingestion_latency_max_sec", 0.0)),
                    float(metric.get("freshness_minutes", 0.0)),
                    rej_rate,
                    dup_rate,
                    metric.get("status", "OK"),
                ),
            )

    def emit_metric(self, namespace: str, metric_name: str, value: float, unit: str, dimensions: dict[str, str] | None = None) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO cloudwatch_metrics (namespace, metric_name, dimensions_json, value, unit, timestamp)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (namespace, metric_name, json.dumps(dimensions or {}), float(value), unit, now),
            )

    def record_alarm(self, alarm_name: str, metric_name: str, state: str, threshold: float, observed_value: float, reason: str) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO cloudwatch_alarms (alarm_name, metric_name, state, threshold, observed_value, reason, evaluated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (alarm_name, metric_name, state, float(threshold), float(observed_value), reason, now),
            )

    def fetch_all(self, table: str) -> list[dict[str, Any]]:
        allowed = {
            "ingestion_ledger",
            "watermarks",
            "pipeline_runs",
            "dataset_quality_metrics",
            "cloudwatch_metrics",
            "cloudwatch_alarms",
        }
        if table not in allowed:
            raise ValueError(f"Unsupported ledger table: {table}")
        with self._connect() as conn:
            return [dict(r) for r in conn.execute(f"SELECT * FROM {table}").fetchall()]

    def export_manifest(self, output_path: Path) -> Path:
        manifest = {
            "exported_at": datetime.now(timezone.utc).isoformat(),
            "ingestion_ledger": self.fetch_all("ingestion_ledger"),
            "watermarks": self.fetch_all("watermarks"),
            "pipeline_runs": self.fetch_all("pipeline_runs"),
            "dataset_quality_metrics": self.fetch_all("dataset_quality_metrics"),
        }
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        return output_path
