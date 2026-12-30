"""Reconciliation Quality-Gate & RBAC Security Enforcement Tests."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from analytics.reconciliation import QualityGateBlockedError, reconcile_entity, run_reconciliation_gate
from security.masking import AccessDeniedError, check_access, mask_sensitive_fields


def test_quality_gate_blocks_gold_on_financial_mismatch(tmp_path: Path) -> None:
    bronze_df = pd.DataFrame([
        {"bill_id": "B1", "net_amount": 1000.0, "updated_at": "2025-01-01 10:00:00"},
        {"bill_id": "B2", "net_amount": 500.0, "updated_at": "2025-01-01 11:00:00"},
    ])
    # Deliberately corrupted Silver total (1000 instead of 1500)
    silver_df = pd.DataFrame([
        {"bill_id": "B1", "net_amount": 500.0, "updated_at": "2025-01-01 10:00:00"},
        {"bill_id": "B2", "net_amount": 500.0, "updated_at": "2025-01-01 11:00:00"},
    ])
    check = reconcile_entity("billing", bronze_df, silver_df, rejected_count=0, duplicate_count=0, primary_key="bill_id", amount_col="net_amount")
    assert check["financial_check_pass"] is False
    assert check["overall_status"] == "FAIL"

    with pytest.raises(QualityGateBlockedError):
        run_reconciliation_gate([check], run_id="TEST-GATE", block_gold_on_failure=True, reports_dir=tmp_path)


def test_rbac_denies_analytics_access_to_raw_pii(tmp_path: Path) -> None:
    audit_log = tmp_path / "audit.jsonl"
    allowed, _ = check_access("ANALYTICS_ROLE", "gold", "read", "data/gold/clinic_performance", audit_log=audit_log, raise_on_deny=False)
    assert allowed is True

    with pytest.raises(AccessDeniedError):
        check_access("ANALYTICS_ROLE", "bronze", "read", "data/bronze/patients", audit_log=audit_log, raise_on_deny=True)

    raw_df = pd.DataFrame([{"patient_id": "PAT-1", "full_name": "Priya Nair", "date_of_birth": "1992-07-19", "city": "Kochi"}])
    masked = mask_sensitive_fields(raw_df, role="ANALYTICS_ROLE")
    assert masked["full_name"].iloc[0] != "Priya Nair"
    assert masked["date_of_birth"].iloc[0] == "1992-XX-XX"
