"""Structured JSONL logging for CareBridge Lakehouse pipelines."""

from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

from common.config import PROJECT_ROOT


DEFAULT_LOG_FILE = PROJECT_ROOT / "data" / "logs" / "carebridge_pipeline.jsonl"


def get_logger(name: str, log_file: Optional[Path] = None) -> logging.Logger:
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger
    logger.setLevel(logging.INFO)
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(
        logging.Formatter("%(asctime)s | %(levelname)-7s | %(name)s | %(message)s")
    )
    logger.addHandler(handler)
    logger.propagate = False
    return logger


def emit_event(
    component: str,
    event_type: str,
    message: str,
    level: str = "INFO",
    run_id: Optional[str] = None,
    details: Optional[Dict[str, Any]] = None,
    log_file: Optional[Path] = None,
) -> Dict[str, Any]:
    """Append a structured JSON log line (Azure Monitor / Log Analytics style)."""
    target = log_file or DEFAULT_LOG_FILE
    target.parent.mkdir(parents=True, exist_ok=True)
    record = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "level": level.upper(),
        "component": component,
        "event_type": event_type,
        "run_id": run_id,
        "message": message,
        "details": details or {},
    }
    with open(target, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, default=str) + "\n")
    return record
