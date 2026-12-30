"""Stage checkpointing helper supporting idempotent partial-failure restarts."""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from common.config import PROJECT_ROOT

DEFAULT_CHECKPOINT_FILE = PROJECT_ROOT / "data" / "checkpoints" / "workflow_state.json"


class WorkflowCheckpoint:
    def __init__(self, checkpoint_file: Optional[Path] = None) -> None:
        self.checkpoint_file = checkpoint_file or DEFAULT_CHECKPOINT_FILE
        self.checkpoint_file.parent.mkdir(parents=True, exist_ok=True)

    def load(self, run_id: str) -> Dict[str, Any]:
        if not self.checkpoint_file.exists():
            return {"run_id": run_id, "completed_stages": [], "status": "PENDING"}
        with open(self.checkpoint_file, "r", encoding="utf-8") as f:
            data = json.load(f)
        if data.get("run_id") != run_id:
            return {"run_id": run_id, "completed_stages": [], "status": "PENDING"}
        return data

    def mark_stage_complete(self, run_id: str, stage_name: str, metadata: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        state = self.load(run_id)
        completed: List[str] = state.setdefault("completed_stages", [])
        if stage_name not in completed:
            completed.append(stage_name)
        state.setdefault("stage_metadata", {})[stage_name] = {
            "completed_at_utc": datetime.now(timezone.utc).isoformat(),
            **(metadata or {}),
        }
        state["status"] = "IN_PROGRESS"
        self._save_atomic(state)
        return state

    def mark_run_status(self, run_id: str, status: str, error: Optional[str] = None) -> Dict[str, Any]:
        state = self.load(run_id)
        state["status"] = status
        state["updated_at_utc"] = datetime.now(timezone.utc).isoformat()
        if error:
            state["last_error"] = error
        self._save_atomic(state)
        return state

    def is_stage_complete(self, run_id: str, stage_name: str) -> bool:
        return stage_name in self.load(run_id).get("completed_stages", [])

    def _save_atomic(self, state: Dict[str, Any]) -> None:
        tmp = self.checkpoint_file.with_suffix(".json.tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.checkpoint_file)
