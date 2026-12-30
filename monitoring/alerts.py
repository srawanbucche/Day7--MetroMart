"""Automated alert simulation (Azure Monitor Action Group equivalent)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from common.config import PROJECT_ROOT
from monitoring.logger import emit_event

DEFAULT_ALERTS_FILE = PROJECT_ROOT / "data" / "metadata" / "alerts.jsonl"


def raise_alert(
    severity: str,
    alert_type: str,
    title: str,
    message: str,
    run_id: Optional[str] = None,
    metadata: Optional[Dict[str, Any]] = None,
    alerts_file: Optional[Path] = None,
) -> Dict[str, Any]:
    target = alerts_file or DEFAULT_ALERTS_FILE
    target.parent.mkdir(parents=True, exist_ok=True)
    alert = {
        "alert_id": f"ALT-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S%f')}",
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "severity": severity.upper(),  # SEV1, SEV2, SEV3, INFO
        "alert_type": alert_type,
        "title": title,
        "message": message,
        "run_id": run_id,
        "channel": "SIMULATED_AZURE_MONITOR_ACTION_GROUP",
        "status": "TRIGGERED",
        "metadata": metadata or {},
    }
    with open(target, "a", encoding="utf-8") as f:
        f.write(json.dumps(alert, default=str) + "\n")

    emit_event(
        component="monitoring.alerts",
        event_type="ALERT_TRIGGERED",
        message=f"[{severity.upper()}] {title}: {message}",
        level="WARNING" if severity.upper() in {"SEV2", "SEV3"} else "ERROR",
        run_id=run_id,
        details=alert,
    )
    return alert


def load_alerts(alerts_file: Optional[Path] = None) -> List[Dict[str, Any]]:
    target = alerts_file or DEFAULT_ALERTS_FILE
    if not target.exists():
        return []
    alerts = []
    with open(target, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                alerts.append(json.loads(line))
    return alerts
