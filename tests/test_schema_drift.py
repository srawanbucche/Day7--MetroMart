"""TEST 4 - Schema Drift Detection, Alias Compatibility & Type Mismatch Quarantine."""

from __future__ import annotations

import pandas as pd

from common.config import load_schema
from processing.schema_drift import detect_schema_drift, standardize_column_names


def test_schema_drift_alias_and_mismatch() -> None:
    schema = load_schema("config/schemas/billing.json")

    # Case A: Known renamed aliases (invoice_id, net_amt, last_updated) + unexpected extra column
    incoming_aliased = pd.DataFrame([{
        "invoice_id": "BILL-90001",
        "visit_id": "VST-00001",
        "bill_date": "2025-02-01",
        "gross_amt": "1500.00",
        "discount_amt": "100.00",
        "net_amt": "1400.00",
        "status": "Issued",
        "last_updated": "2025-02-01 12:00:00",
        "insurance_code": "INS-42",  # New unexpected column
    }])
    std_df, renames = standardize_column_names(incoming_aliased, schema)
    assert "bill_id" in std_df.columns
    assert "net_amount" in std_df.columns
    assert any(r["original"] == "invoice_id" and r["canonical"] == "bill_id" for r in renames)

    drift_warn = detect_schema_drift(std_df, schema)
    assert drift_warn["drift_detected"] is True
    assert drift_warn["severity"] == "WARNING"
    assert "insurance_code" in drift_warn["unexpected_columns"]
    assert drift_warn["action"] == "EVOLVE_AND_ALLOW"

    # Case B: Breaking type drift (net_amount contains strings instead of floats) + missing required column
    incoming_broken = pd.DataFrame([{
        "bill_id": "BILL-90002",
        "visit_id": "VST-00002",
        "bill_date": "2025-02-02",
        "gross_amount": "NOT_A_NUMBER",
        "discount_amount": "0",
        "net_amount": "INVALID_FLOAT",
        "bill_status": "Issued",
        # updated_at deliberately missing!
    }])
    drift_crit = detect_schema_drift(incoming_broken, schema)
    assert drift_crit["drift_detected"] is True
    assert drift_crit["severity"] == "CRITICAL"
    assert "updated_at" in drift_crit["missing_required_columns"]
    assert any(m["column"] == "net_amount" for m in drift_crit["type_mismatches"])
    assert drift_crit["action"] == "QUARANTINE_OR_HALT"
