"""TEST 3 - Out-of-Order CDC Update Protection."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from cdc.cdc_processor import process_cdc_events
from cdc.merge_operations import read_delta_table, write_delta_overwrite
from cdc.sequence_manager import SequenceManager


def test_out_of_order_cdc_ignored(tmp_path: Path) -> None:
    pat_silver = tmp_path / "silver" / "patients"
    cln_silver = tmp_path / "silver" / "clinics"
    pat_hist = tmp_path / "silver" / "patient_history"
    cln_hist = tmp_path / "silver" / "clinic_history"
    seq_mgr = SequenceManager(tmp_path / "seq_state.json")

    write_delta_overwrite(pd.DataFrame([{
        "patient_id": "PAT-O1",
        "full_name": "Rohan Mehta",
        "date_of_birth": "1987-09-21",
        "city": "Mumbai",
        "registration_date": "2024-01-01",
        "source_system": "SQL_EHR_WEST",
        "updated_at": "2024-01-01 09:00:00",
        "is_deleted": False,
        "source_sequence": 0,
    }]), pat_silver)
    write_delta_overwrite(pd.DataFrame([{
        "clinic_id": "CLN-001", "clinic_name": "CareBridge Central", "city": "Mumbai", "region": "West", "active_flag": True, "is_deleted": False,
    }]), cln_silver)

    # Newer seq=200 arrives FIRST, older seq=150 arrives SECOND
    events = [
        {
            "entity": "patient",
            "business_key": "PAT-O1",
            "operation": "UPDATE",
            "source_sequence": 200,
            "event_timestamp": "2024-11-10 14:00:00",
            "payload": {"patient_id": "PAT-O1", "full_name": "Rohan Mehta", "city": "Hyderabad", "source_system": "SQL_EHR_SOUTH"},
        },
        {
            "entity": "patient",
            "business_key": "PAT-O1",
            "operation": "UPDATE",
            "source_sequence": 150,
            "event_timestamp": "2024-08-05 10:00:00",
            "payload": {"patient_id": "PAT-O1", "full_name": "Rohan Mehta", "city": "StaleOldCity", "source_system": "STALE_REPLICA"},
        },
    ]

    stats = process_cdc_events(events, run_id="T3-RUN", seq_mgr=seq_mgr, patient_history_path=pat_hist, clinic_history_path=cln_hist, silver_patients_path=pat_silver, silver_clinics_path=cln_silver)
    assert stats["applied_update"] == 1
    assert stats["skipped_out_of_order"] == 1

    hist = read_delta_table(pat_hist)
    assert len(hist) == 2  # initial + Hyderabad ONLY
    cur = hist[hist["current_flag"] == True].iloc[0]  # noqa: E712
    assert cur["city"] == "Hyderabad"
    assert int(cur["source_sequence"]) == 200
    assert "StaleOldCity" not in set(hist["city"].astype(str))
