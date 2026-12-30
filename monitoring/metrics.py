"""Pipeline execution metrics and full-vs-incremental performance tracker."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from common.config import PROJECT_ROOT


DEFAULT_METRICS_FILE = PROJECT_ROOT / "data" / "metadata" / "pipeline_metrics.jsonl"


def record_pipeline_run(
    run_id: str,
    stage: str,
    status: str,
    started_at: str,
    ended_at: str,
    duration_seconds: float,
    rows_read: int,
    rows_written: int,
    rows_rejected: int = 0,
    details: Optional[Dict[str, Any]] = None,
    metrics_file: Optional[Path] = None,
) -> Dict[str, Any]:
    target = metrics_file or DEFAULT_METRICS_FILE
    target.parent.mkdir(parents=True, exist_ok=True)
    entry = {
        "run_id": run_id,
        "stage": stage,
        "status": status,
        "started_at": started_at,
        "ended_at": ended_at,
        "duration_seconds": round(duration_seconds, 4),
        "rows_read": int(rows_read),
        "rows_written": int(rows_written),
        "rows_rejected": int(rows_rejected),
        "recorded_at": datetime.now(timezone.utc).isoformat(),
        "details": details or {},
    }
    with open(target, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry, default=str) + "\n")
    return entry


def load_pipeline_metrics(metrics_file: Optional[Path] = None) -> List[Dict[str, Any]]:
    target = metrics_file or DEFAULT_METRICS_FILE
    if not target.exists():
        return []
    rows = []
    with open(target, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def save_cost_perf_comparison(
    full_metrics: Dict[str, Any],
    incremental_metrics: Dict[str, Any],
    output_path: Optional[Path] = None,
) -> Dict[str, Any]:
    """Compare full reload vs incremental load (rows scanned, runtime, simulated cost)."""
    target = output_path or (PROJECT_ROOT / "reports" / "reconciliation" / "cost_performance_comparison.json")
    target.parent.mkdir(parents=True, exist_ok=True)

    full_rows = max(int(full_metrics.get("rows_processed", 0)), 1)
    inc_rows = int(incremental_metrics.get("rows_processed", 0))
    row_reduction_pct = round((1.0 - (inc_rows / full_rows)) * 100, 2)

    full_sec = max(float(full_metrics.get("duration_seconds", 0.001)), 0.001)
    inc_sec = max(float(incremental_metrics.get("duration_seconds", 0.001)), 0.001)
    speedup = round(full_sec / inc_sec, 2)

    # Illustrative Azure Databricks/ADLS compute unit estimate (clearly marked as modeled)
    cost_per_million_rows_usd = 1.85
    full_cost = round((full_rows / 1_000_000.0) * cost_per_million_rows_usd, 6)
    inc_cost = round((inc_rows / 1_000_000.0) * cost_per_million_rows_usd, 6)

    comparison = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "note": "Measured local execution timings + modeled Azure compute cost estimate (illustrative only).",
        "full_reload": {
            "rows_processed": int(full_metrics.get("rows_processed", 0)),
            "duration_seconds": round(full_sec, 4),
            "modeled_compute_usd_per_run": full_cost,
        },
        "incremental_load": {
            "rows_processed": inc_rows,
            "duration_seconds": round(inc_sec, 4),
            "modeled_compute_usd_per_run": inc_cost,
        },
        "row_reduction_pct": row_reduction_pct,
        "measured_speedup_x": speedup,
    }
    with open(target, "w", encoding="utf-8") as f:
        json.dump(comparison, f, indent=2)
    return comparison
