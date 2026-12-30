"""TEST 2 - Duplicate CDC Delivery Protection."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from cdc.cdc_processor import process_cdc_events
from cdc.merge_operations import read_delta_table, write_delta_overwrite
from cdc.sequence_manager import SequenceManager
from dimensions.scd_type2 import validate_scd2_invariant


def test_duplicate_cdc_replay(tmp_path: Path) -> None:
    pat_silver = tmp_path / "silver" / "patients"
    cln_silver = tmp_path / "silver" / "clinics"
    pat_hist = tmp_path / "silver" / "patient_history"
    cln_hist = tmp_path / "silver" / "clinic_history"
    seq_mgr = SequenceManager(tmp_path / "seq_state.json")

    write_delta_overwrite(pd.DataFrame([{
        "patient_id": "PAT-D1",
        "full_name": "Asha Kulkarni",
        "date_of_birth": "1991-06-15",
        "city": "Mumbai",
        "registration_date": "2024-01-10",
        "source_system": "SQL_EHR_WEST",
        "updated_at": "2024-01-10 09:00:00",
        "is_deleted": False,
        "source_sequence": 0,
    }]), pat_silver)
    write_delta_overwrite(pd.DataFrame([{
        "clinic_id": "CLN-001", "clinic_name": "CareBridge Central", "city": "Mumbai", "region": "West", "active_flag": True, "is_deleted": False,
    }]), cln_silver)

    event = [{
        "entity": "patient",
        "business_key": "PAT-D1",
        "operation": "UPDATE",
        "source_sequence": 100,
        "event_timestamp": "2024-06-01 10:00:00",
        "payload": {"patient_id": "PAT-D1", "full_name": "Asha Kulkarni", "city": "Bengaluru", "source_system": "SQL_EHR_SOUTH"},
    }]

    # Delivery 1
    s1 = process_cdc_events(event, run_id="T2-RUN1", seq_mgr=seq_mgr, patient_history_path=pat_hist, clinic_history_path=cln_hist, silver_patients_path=pat_silver, silver_clinics_path=cln_silver)
    assert s1["applied_update"] == 1
    assert s1["skipped_duplicate"] == 0
    df_after_1 = read_delta_table(pat_hist)
    assert len(df_after_1) == 2

    # Delivery 2 (exact replay!)
    s2 = process_cdc_events(event, run_id="T2-RUN2", seq_mgr=seq_mgr, patient_history_path=pat_hist, clinic_history_path=cln_hist, silver_patients_path=pat_silver, silver_clinics_path=cln_silver)
    assert s2["applied_update"] == 0
    assert s2["skipped_duplicate"] == 1

    df_after_2 = read_delta_table(pat_hist)
    assert len(df_after_2) == 2  # NO duplicate history rows created!
    inv = validate_scd2_invariant(df_after_2, "patient_id")
    assert inv["valid"] is True
    assert inv["violations"] == 0
    cur_row = df_after_2[df_after_2["current_flag"] == True].iloc[0]  # noqa: E712
    assert cur_row["city"] == "Bengaluru"
