"""TEST 1 - Watermark Failure & Recovery Without Data Loss.

Simulates:
1. A watermark erroneously advancing ahead of committed Bronze data.
2. Pipeline running reconcile_watermark_with_target() to detect drift and roll back.
3. Re-ingesting source records cleanly with zero skipped records.
Also verifies commit_confirmed=False refuses to advance watermark.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from ingestion.batch_ingestion import ingest_source_batch
from ingestion.incremental_ingestion import reconcile_watermark_with_target
from ingestion.ingestion_ledger import IngestionLedger
from ingestion.watermark_manager import WatermarkManager
from cdc.merge_operations import read_delta_table


def test_watermark_failure_and_recovery(tmp_path: Path) -> None:
    landing = tmp_path / "landing" / "patients"
    bronze = tmp_path / "bronze" / "patients"
    landing.mkdir(parents=True)
    wm_file = tmp_path / "watermarks.json"
    ledger_file = tmp_path / "ledger.jsonl"

    src_df = pd.DataFrame([
        {"patient_id": "PAT-101", "full_name": "Test One", "date_of_birth": "1990-01-01", "city": "Mumbai", "registration_date": "2025-01-01", "source_system": "SQL", "updated_at": "2025-01-10 10:00:00"},
        {"patient_id": "PAT-102", "full_name": "Test Two", "date_of_birth": "1992-02-02", "city": "Pune", "registration_date": "2025-01-02", "source_system": "SQL", "updated_at": "2025-01-15 12:00:00"},
    ])
    src_df.to_csv(landing / "patients_batch1.csv", index=False)

    wm_mgr = WatermarkManager(wm_file)
    ledger = IngestionLedger(ledger_file)
    cfg = {
        "source_name": "patients",
        "source_path": str(landing),
        "target_bronze_table": str(bronze),
        "format": "csv",
        "load_type": "incremental",
        "watermark_column": "updated_at",
    }

    # Verify guardrail: cannot advance without commit_confirmed=True
    with pytest.raises(RuntimeError):
        wm_mgr.advance_watermark("patients", "2025-01-20 00:00:00", "updated_at", "B0", 2, commit_confirmed=False)

    # Initial batch succeeds -> wm = 2025-01-15 12:00:00
    r1 = ingest_source_batch(cfg, run_id="T1-R1", ledger=ledger, watermark_mgr=wm_mgr)
    assert r1["status"] == "SUCCEEDED"
    assert wm_mgr.get_watermark("patients") == "2025-01-15 12:00:00"
    before_count = len(read_delta_table(bronze))

    # Simulate failed batch with new record PAT-103 where commit crashes BEFORE writing
    batch2_df = pd.DataFrame([
        {"patient_id": "PAT-103", "full_name": "Test Three", "date_of_birth": "1994-03-03", "city": "Delhi", "registration_date": "2025-01-03", "source_system": "SQL", "updated_at": "2025-01-25 14:00:00"},
    ])
    batch2_df.to_csv(landing / "patients_batch2.csv", index=False)

    def _boom() -> None:
        raise IOError("Simulated ADLS write failure before commit")

    r_fail = ingest_source_batch(cfg, run_id="T1-FAIL", ledger=ledger, watermark_mgr=wm_mgr, fail_before_commit_hook=_boom)
    assert r_fail["status"] == "FAILED"
    assert wm_mgr.get_watermark("patients") == "2025-01-15 12:00:00"  # NOT advanced!

    # Now forcefully corrupt watermark forward to simulate external bug
    wm_mgr.set_watermark_raw("patients", "2025-02-28 00:00:00", "updated_at")
    assert wm_mgr.get_watermark("patients") == "2025-02-28 00:00:00"

    # Reconcile rolls watermark back to actual committed max (2025-01-15 12:00:00)
    rec_cfg_path = tmp_path / "source_config.json"
    rec_cfg_path.write_text(json.dumps([cfg]), encoding="utf-8")
    rec_res = reconcile_watermark_with_target("patients", watermark_mgr=wm_mgr, config_path=rec_cfg_path)
    assert rec_res["action"] == "ROLLED_BACK"
    assert rec_res["reconciled_watermark"] == "2025-01-15 12:00:00"

    # Re-run recovers PAT-103 cleanly without skipping or duplicating!
    r_recover = ingest_source_batch(cfg, run_id="T1-RECOVER", ledger=ledger, watermark_mgr=wm_mgr)
    assert r_recover["status"] == "SUCCEEDED"
    assert r_recover["rows_written"] == 1
    after_df = read_delta_table(bronze)
    assert len(after_df) == before_count + 1
    assert "PAT-103" in set(after_df["patient_id"].astype(str))
    assert wm_mgr.get_watermark("patients") == "2025-01-25 14:00:00"
