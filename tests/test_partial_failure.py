"""TEST 5 - Partial Pipeline Failure & Idempotent Stage Restart."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from cdc.merge_operations import read_delta_table
from orchestration.workflow import WorkflowCheckpoint
from processing.billing_transform import transform_billing
from ingestion.batch_ingestion import ingest_source_batch
from ingestion.ingestion_ledger import IngestionLedger
from ingestion.watermark_manager import WatermarkManager


def test_partial_failure_restart_no_duplicates(tmp_path: Path) -> None:
    landing = tmp_path / "landing" / "billing"
    bronze = tmp_path / "bronze" / "billing"
    silver = tmp_path / "silver" / "billing"
    quarantine = tmp_path / "quarantine"
    landing.mkdir(parents=True)

    df = pd.DataFrame([
        {"bill_id": "BILL-P1", "visit_id": "VST-1", "bill_date": "2025-01-01", "gross_amount": "1000", "discount_amount": "0", "net_amount": "1000", "bill_status": "Issued", "updated_at": "2025-01-01 10:00:00"},
        {"bill_id": "BILL-P2", "visit_id": "VST-2", "bill_date": "2025-01-02", "gross_amount": "2000", "discount_amount": "200", "net_amount": "1800", "bill_status": "Issued", "updated_at": "2025-01-02 11:00:00"},
    ])
    df.to_csv(landing / "billing.csv", index=False)

    cfg = {
        "source_name": "billing",
        "source_path": str(landing),
        "target_bronze_table": str(bronze),
        "format": "csv",
        "load_type": "incremental",
        "watermark_column": "updated_at",
    }
    ledger = IngestionLedger(tmp_path / "ledger.jsonl")
    wm_mgr = WatermarkManager(tmp_path / "wm.json")
    ckpt = WorkflowCheckpoint(tmp_path / "ckpt.json")
    run_id = "TEST-PARTIAL-01"

    # Step 1: Ingestion succeeds & checkpoints
    ing_res = ingest_source_batch(cfg, run_id=run_id, ledger=ledger, watermark_mgr=wm_mgr)
    assert ing_res["status"] == "SUCCEEDED"
    ckpt.mark_stage_complete(run_id, "ingestion")

    # Step 2: Simulate failure before Silver commit
    with pytest.raises(RuntimeError):
        if not ckpt.is_stage_complete(run_id, "silver"):
            raise RuntimeError("Simulated crash before Gold/Silver publication")

    # Step 3: Resume from checkpoint -> ingestion is skipped, Silver runs cleanly
    assert ckpt.is_stage_complete(run_id, "ingestion") is True
    assert ckpt.is_stage_complete(run_id, "silver") is False

    bronze_df = read_delta_table(bronze)
    valid_df, _ = transform_billing(bronze_df, batch_id=run_id, valid_visit_ids={"VST-1", "VST-2"}, silver_path=silver, quarantine_root=quarantine)
    assert len(valid_df) == 2
    ckpt.mark_stage_complete(run_id, "silver")

    # Step 4: Re-run Silver again to verify idempotency -> still 2 rows, exact revenue 2800!
    _, _ = transform_billing(bronze_df, batch_id=f"{run_id}-RERUN", valid_visit_ids={"VST-1", "VST-2"}, silver_path=silver, quarantine_root=quarantine)
    final_df = read_delta_table(silver)
    assert len(final_df) == 2
    assert round(float(final_df["net_amount"].sum()), 2) == 2800.00
