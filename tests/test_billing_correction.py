"""TEST 6 - Financial Mismatch & Late Billing Correction (1000 -> 800, NOT 1800)."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from cdc.merge_operations import get_delta_version, read_delta_table
from processing.billing_transform import transform_billing


def test_late_billing_correction_no_double_counting(tmp_path: Path) -> None:
    silver = tmp_path / "silver" / "billing"
    quarantine = tmp_path / "quarantine"
    valid_visits = {"VST-100", "VST-101"}

    # Batch 1: Original bill BILL-C1 = 1000.00, BILL-C2 = 500.00 (total = 1500.00)
    batch1 = pd.DataFrame([
        {"bill_id": "BILL-C1", "visit_id": "VST-100", "bill_date": "2025-01-10", "gross_amount": "1000", "discount_amount": "0", "net_amount": "1000", "bill_status": "Issued", "updated_at": "2025-01-10 10:00:00"},
        {"bill_id": "BILL-C2", "visit_id": "VST-101", "bill_date": "2025-01-10", "gross_amount": "500", "discount_amount": "0", "net_amount": "500", "bill_status": "Issued", "updated_at": "2025-01-10 11:00:00"},
    ])
    transform_billing(batch1, batch_id="B1", valid_visit_ids=valid_visits, silver_path=silver, quarantine_root=quarantine)
    v0_df = read_delta_table(silver, version=0)
    assert len(v0_df) == 2
    assert round(float(v0_df["net_amount"].sum()), 2) == 1500.00

    # Batch 2: Late billing correction for BILL-C1 -> net_amount = 800.00 (total MUST be 1300, NOT 2300!)
    batch2 = pd.DataFrame([
        {"bill_id": "BILL-C1", "visit_id": "VST-100", "bill_date": "2025-01-10", "gross_amount": "1000", "discount_amount": "200", "net_amount": "800", "bill_status": "Adjusted", "updated_at": "2025-01-25 14:00:00"},
    ])
    _, sc2 = transform_billing(batch2, batch_id="B2", valid_visit_ids=valid_visits, silver_path=silver, quarantine_root=quarantine)
    assert sc2["merge_stats"]["updated"] == 1
    assert sc2["merge_stats"]["inserted"] == 0

    latest_df = read_delta_table(silver)
    assert len(latest_df) == 2
    assert round(float(latest_df["net_amount"].sum()), 2) == 1300.00
    assert round(float(latest_df.loc[latest_df["bill_id"] == "BILL-C1", "net_amount"].iloc[0]), 2) == 800.00

    # Verify Delta Time Travel preserves version 0 (= 1000.00)
    assert get_delta_version(silver) == 1
    v0_again = read_delta_table(silver, version=0)
    assert round(float(v0_again.loc[v0_again["bill_id"] == "BILL-C1", "net_amount"].iloc[0]), 2) == 1000.00

    # Stale older correction arrives (updated_at = 2025-01-15 < 2025-01-25) -> MUST be ignored!
    stale_batch = pd.DataFrame([
        {"bill_id": "BILL-C1", "visit_id": "VST-100", "bill_date": "2025-01-10", "gross_amount": "1000", "discount_amount": "50", "net_amount": "950", "bill_status": "Adjusted", "updated_at": "2025-01-15 09:00:00"},
    ])
    _, sc3 = transform_billing(stale_batch, batch_id="B3-STALE", valid_visit_ids=valid_visits, silver_path=silver, quarantine_root=quarantine)
    assert sc3["merge_stats"]["ignored_stale"] == 1
    after_stale = read_delta_table(silver)
    assert round(float(after_stale.loc[after_stale["bill_id"] == "BILL-C1", "net_amount"].iloc[0]), 2) == 800.00
