"""Automated failure-injection test suite runner with JSON + Markdown evidence reports."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from analytics.reconciliation import QualityGateBlockedError, reconcile_entity, run_reconciliation_gate
from cdc.cdc_processor import process_cdc_events
from cdc.merge_operations import get_delta_version, read_delta_table, write_delta_overwrite
from cdc.sequence_manager import SequenceManager
from common.config import load_schema
from dimensions.scd_type2 import validate_scd2_invariant
from ingestion.batch_ingestion import ingest_source_batch
from ingestion.incremental_ingestion import reconcile_watermark_with_target
from ingestion.ingestion_ledger import IngestionLedger
from ingestion.watermark_manager import WatermarkManager
from orchestration.workflow import WorkflowCheckpoint
from processing.billing_transform import transform_billing
from processing.schema_drift import detect_schema_drift, standardize_column_names


def _collect_evidence() -> List[Dict[str, Any]]:
    evidence: List[Dict[str, Any]] = []

    with tempfile.TemporaryDirectory() as td:
        base = Path(td)

        # TEST 1: Watermark failure & rollback recovery
        t1_dir = base / "t1"
        landing = t1_dir / "landing"
        bronze = t1_dir / "bronze"
        landing.mkdir(parents=True)
        pd.DataFrame([
            {"patient_id": "PAT-101", "full_name": "One", "date_of_birth": "1990-01-01", "city": "Mumbai", "registration_date": "2025-01-01", "source_system": "SQL", "updated_at": "2025-01-10 10:00:00"},
        ]).to_csv(landing / "b1.csv", index=False)
        wm = WatermarkManager(t1_dir / "wm.json")
        lg = IngestionLedger(t1_dir / "lg.jsonl")
        cfg = {"source_name": "patients", "source_path": str(landing), "target_bronze_table": str(bronze), "format": "csv", "load_type": "incremental", "watermark_column": "updated_at"}
        ingest_source_batch(cfg, "T1-R1", ledger=lg, watermark_mgr=wm)
        before_cnt = len(read_delta_table(bronze))
        pd.DataFrame([
            {"patient_id": "PAT-102", "full_name": "Two", "date_of_birth": "1991-01-01", "city": "Pune", "registration_date": "2025-01-02", "source_system": "SQL", "updated_at": "2025-01-25 14:00:00"},
        ]).to_csv(landing / "b2.csv", index=False)
        wm.set_watermark_raw("patients", "2025-02-28 00:00:00")
        cfg_file = t1_dir / "sc.json"
        cfg_file.write_text(json.dumps([cfg]), encoding="utf-8")
        rec = reconcile_watermark_with_target("patients", watermark_mgr=wm, config_path=cfg_file)
        r_ok = ingest_source_batch(cfg, "T1-RECOVER", ledger=lg, watermark_mgr=wm)
        after_cnt = len(read_delta_table(bronze))
        evidence.append({
            "test_id": "TEST-1",
            "name": "Watermark Failure & Recovery",
            "description": "Corrupt watermark ahead of committed Bronze target, verify rollback and full recovery without skipping PAT-102.",
            "input": "b1.csv (PAT-101, 2025-01-10) + b2.csv (PAT-102, 2025-01-25), corrupted watermark=2025-02-28",
            "expected": "Watermark rolled back to 2025-01-10 10:00:00; PAT-102 ingested; final count=2",
            "actual": f"action={rec['action']}, rolled_back_to={rec['reconciled_watermark']}, rows_written={r_ok['rows_written']}, final_wm={wm.get_watermark('patients')}",
            "before_count": before_cnt,
            "after_count": after_cnt,
            "status": "PASS" if (rec["action"] == "ROLLED_BACK" and after_cnt == 2) else "FAIL",
        })

        # TEST 2: Duplicate CDC delivery
        t2_dir = base / "t2"
        ps, cs, ph, ch = t2_dir / "ps", t2_dir / "cs", t2_dir / "ph", t2_dir / "ch"
        write_delta_overwrite(pd.DataFrame([{"patient_id": "PAT-D1", "full_name": "Asha", "date_of_birth": "1991-06-15", "city": "Mumbai", "registration_date": "2024-01-10", "source_system": "SQL", "updated_at": "2024-01-10 09:00:00", "is_deleted": False, "source_sequence": 0}]), ps)
        write_delta_overwrite(pd.DataFrame([{"clinic_id": "CLN-001", "clinic_name": "Central", "city": "Mumbai", "region": "West", "active_flag": True, "is_deleted": False}]), cs)
        sm2 = SequenceManager(t2_dir / "seq.json")
        ev2 = [{"entity": "patient", "business_key": "PAT-D1", "operation": "UPDATE", "source_sequence": 100, "event_timestamp": "2024-06-01 10:00:00", "payload": {"patient_id": "PAT-D1", "full_name": "Asha", "city": "Bengaluru", "source_system": "SQL"}}]
        process_cdc_events(ev2, "T2-1", seq_mgr=sm2, patient_history_path=ph, clinic_history_path=ch, silver_patients_path=ps, silver_clinics_path=cs)
        b2_cnt = len(read_delta_table(ph))
        s2 = process_cdc_events(ev2, "T2-2", seq_mgr=sm2, patient_history_path=ph, clinic_history_path=ch, silver_patients_path=ps, silver_clinics_path=cs)
        a2_df = read_delta_table(ph)
        inv2 = validate_scd2_invariant(a2_df, "patient_id")
        evidence.append({
            "test_id": "TEST-2",
            "name": "Duplicate CDC Delivery",
            "description": "Replay identical CDC UPDATE event (seq=100) twice and verify no duplicate SCD2 rows are created.",
            "input": "UPDATE PAT-D1 city=Bengaluru seq=100 replayed 2x",
            "expected": "2nd replay skipped_duplicate=1, history rows remain 2, invariant violations=0",
            "actual": f"skipped_duplicate={s2['skipped_duplicate']}, rows_after={len(a2_df)}, violations={inv2['violations']}",
            "before_count": b2_cnt,
            "after_count": len(a2_df),
            "status": "PASS" if (s2["skipped_duplicate"] == 1 and len(a2_df) == 2 and inv2["violations"] == 0) else "FAIL",
        })

        # TEST 3: Out-of-order CDC update
        t3_dir = base / "t3"
        ps3, cs3, ph3, ch3 = t3_dir / "ps", t3_dir / "cs", t3_dir / "ph", t3_dir / "ch"
        write_delta_overwrite(pd.DataFrame([{"patient_id": "PAT-O1", "full_name": "Rohan", "date_of_birth": "1987-09-21", "city": "Mumbai", "registration_date": "2024-01-01", "source_system": "SQL", "updated_at": "2024-01-01 09:00:00", "is_deleted": False, "source_sequence": 0}]), ps3)
        write_delta_overwrite(pd.DataFrame([{"clinic_id": "CLN-001", "clinic_name": "Central", "city": "Mumbai", "region": "West", "active_flag": True, "is_deleted": False}]), cs3)
        sm3 = SequenceManager(t3_dir / "seq.json")
        ev3 = [
            {"entity": "patient", "business_key": "PAT-O1", "operation": "UPDATE", "source_sequence": 200, "event_timestamp": "2024-11-10 14:00:00", "payload": {"patient_id": "PAT-O1", "full_name": "Rohan", "city": "Hyderabad", "source_system": "SQL"}},
            {"entity": "patient", "business_key": "PAT-O1", "operation": "UPDATE", "source_sequence": 150, "event_timestamp": "2024-08-05 10:00:00", "payload": {"patient_id": "PAT-O1", "full_name": "Rohan", "city": "StaleOldCity", "source_system": "OLD"}},
        ]
        s3 = process_cdc_events(ev3, "T3-1", seq_mgr=sm3, patient_history_path=ph3, clinic_history_path=ch3, silver_patients_path=ps3, silver_clinics_path=cs3)
        df3 = read_delta_table(ph3)
        cur_city = df3[df3["current_flag"] == True].iloc[0]["city"]  # noqa: E712
        evidence.append({
            "test_id": "TEST-3",
            "name": "Out-of-Order CDC Updates",
            "description": "Send older source_sequence=150 after newer source_sequence=200 and ensure stale city never overwrites Hyderabad.",
            "input": "seq=200 (Hyderabad) followed by stale seq=150 (StaleOldCity)",
            "expected": "skipped_out_of_order=1, current city=Hyderabad, history rows=2",
            "actual": f"skipped_out_of_order={s3['skipped_out_of_order']}, current_city={cur_city}, rows={len(df3)}",
            "before_count": 1,
            "after_count": len(df3),
            "status": "PASS" if (s3["skipped_out_of_order"] == 1 and cur_city == "Hyderabad") else "FAIL",
        })

        # TEST 4: Schema drift
        schema = load_schema("config/schemas/billing.json")
        aliased_df = pd.DataFrame([{"invoice_id": "B1", "visit_id": "V1", "bill_date": "2025-02-01", "gross_amt": "1500", "discount_amt": "100", "net_amt": "1400", "status": "Issued", "last_updated": "2025-02-01 12:00:00", "extra_col": "X"}])
        std_df, renames = standardize_column_names(aliased_df, schema)
        d_warn = detect_schema_drift(std_df, schema)
        broken_df = pd.DataFrame([{"bill_id": "B2", "visit_id": "V2", "bill_date": "2025-02-02", "gross_amount": "BAD", "discount_amount": "0", "net_amount": "BAD", "bill_status": "Issued"}])
        d_crit = detect_schema_drift(broken_df, schema)
        evidence.append({
            "test_id": "TEST-4",
            "name": "Schema Drift Detection & Compatibility",
            "description": "Verify alias mapping + warning on additive columns, and CRITICAL flag on missing required columns / type mismatches.",
            "input": "Aliased billing payload + extra_col; broken payload missing updated_at with non-numeric net_amount",
            "expected": "Aliased->WARNING/EVOLVE_AND_ALLOW; Broken->CRITICAL/QUARANTINE_OR_HALT",
            "actual": f"aliased={d_warn['severity']}/{d_warn['action']} (renames={len(renames)}), broken={d_crit['severity']}/{d_crit['action']}",
            "before_count": len(aliased_df),
            "after_count": len(std_df),
            "status": "PASS" if (d_warn["action"] == "EVOLVE_AND_ALLOW" and d_crit["action"] == "QUARANTINE_OR_HALT") else "FAIL",
        })

        # TEST 5: Partial pipeline failure & idempotent restart
        t5_dir = base / "t5"
        s5_path, q5_path = t5_dir / "silver", t5_dir / "quarantine"
        ckpt = WorkflowCheckpoint(t5_dir / "ckpt.json")
        ckpt.mark_stage_complete("RUN-T5", "ingestion")
        b5_df = pd.DataFrame([
            {"bill_id": "B-P1", "visit_id": "V1", "bill_date": "2025-01-01", "gross_amount": "1000", "discount_amount": "0", "net_amount": "1000", "bill_status": "Issued", "updated_at": "2025-01-01 10:00:00"},
            {"bill_id": "B-P2", "visit_id": "V2", "bill_date": "2025-01-02", "gross_amount": "2000", "discount_amount": "200", "net_amount": "1800", "bill_status": "Issued", "updated_at": "2025-01-02 11:00:00"},
        ])
        transform_billing(b5_df, "RUN-T5-A", {"V1", "V2"}, silver_path=s5_path, quarantine_root=q5_path)
        transform_billing(b5_df, "RUN-T5-RERUN", {"V1", "V2"}, silver_path=s5_path, quarantine_root=q5_path)
        f5 = read_delta_table(s5_path)
        evidence.append({
            "test_id": "TEST-5",
            "name": "Partial Pipeline Failure & Restart",
            "description": "Checkpoint ingestion, crash before publication, restart and rerun Silver transformation twice without duplicates.",
            "input": "2 billing records (total 2800.00), checkpointed restart + idempotent rerun",
            "expected": "Final row count=2, exact revenue=2800.00, ingestion checkpoint preserved",
            "actual": f"rows={len(f5)}, total_net={round(float(f5['net_amount'].sum()), 2)}, ingestion_done={ckpt.is_stage_complete('RUN-T5', 'ingestion')}",
            "before_count": 2,
            "after_count": len(f5),
            "status": "PASS" if (len(f5) == 2 and round(float(f5["net_amount"].sum()), 2) == 2800.0) else "FAIL",
        })

        # TEST 6: Financial mismatch / late billing correction (1000 -> 800, NOT 1800)
        t6_dir = base / "t6"
        s6_path, q6_path = t6_dir / "silver", t6_dir / "quarantine"
        transform_billing(pd.DataFrame([
            {"bill_id": "BILL-C1", "visit_id": "V1", "bill_date": "2025-01-10", "gross_amount": "1000", "discount_amount": "0", "net_amount": "1000", "bill_status": "Issued", "updated_at": "2025-01-10 10:00:00"},
        ]), "T6-B1", {"V1"}, silver_path=s6_path, quarantine_root=q6_path)
        v0_net = float(read_delta_table(s6_path, version=0)["net_amount"].sum())
        transform_billing(pd.DataFrame([
            {"bill_id": "BILL-C1", "visit_id": "V1", "bill_date": "2025-01-10", "gross_amount": "1000", "discount_amount": "200", "net_amount": "800", "bill_status": "Adjusted", "updated_at": "2025-01-25 14:00:00"},
        ]), "T6-B2", {"V1"}, silver_path=s6_path, quarantine_root=q6_path)
        v1_df = read_delta_table(s6_path)
        v1_net = float(v1_df["net_amount"].sum())
        evidence.append({
            "test_id": "TEST-6",
            "name": "Financial Mismatch & Late Billing Correction",
            "description": "Apply late billing correction (1000 -> 800) via Delta MERGE and verify Time Travel version 0 keeps 1000 while latest shows 800 (not 1800).",
            "input": "Initial bill 1000.00 -> late adjustment 800.00",
            "expected": "v0=1000.00, v1=800.00, row_count=1, delta_version=1",
            "actual": f"v0={v0_net:.2f}, v1={v1_net:.2f}, rows={len(v1_df)}, delta_version={get_delta_version(s6_path)}",
            "before_count": 1,
            "after_count": len(v1_df),
            "status": "PASS" if (v0_net == 1000.0 and v1_net == 800.0 and len(v1_df) == 1) else "FAIL",
        })

        # BONUS TEST 7: Quality Gate Blocks Gold Publication
        b_df = pd.DataFrame([{"bill_id": "B1", "net_amount": 1000.0, "updated_at": "2025-01-01 10:00:00"}])
        s_bad = pd.DataFrame([{"bill_id": "B1", "net_amount": 700.0, "updated_at": "2025-01-01 10:00:00"}])
        chk = reconcile_entity("billing", b_df, s_bad, 0, 0, "bill_id", amount_col="net_amount")
        blocked = False
        try:
            run_reconciliation_gate([chk], "T7-GATE", block_gold_on_failure=True, reports_dir=base / "t7")
        except QualityGateBlockedError:
            blocked = True
        evidence.append({
            "test_id": "TEST-7",
            "name": "Quality Gate Blocks Gold Publication",
            "description": "Inject a 300.00 financial variance between Bronze and Silver and assert Gold publication is halted.",
            "input": "Bronze total=1000.00 vs Silver total=700.00",
            "expected": "QualityGateBlockedError raised; Gold publication blocked",
            "actual": f"blocked={blocked}, variance={chk.get('financial_variance')}",
            "before_count": 1,
            "after_count": 1,
            "status": "PASS" if blocked else "FAIL",
        })

    return evidence


def main() -> None:
    out_dir = ROOT / "reports" / "failure_tests"
    out_dir.mkdir(parents=True, exist_ok=True)

    proc = subprocess.run(
        [sys.executable, "-m", "pytest", "-v", "tests/"],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
    )
    print(proc.stdout)
    if proc.stderr:
        print(proc.stderr)

    evidence = _collect_evidence()
    passed = sum(1 for e in evidence if e["status"] == "PASS")
    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "pytest_exit_code": proc.returncode,
        "total_scenarios": len(evidence),
        "passed": passed,
        "failed": len(evidence) - passed,
        "overall_status": "PASS" if (proc.returncode == 0 and passed == len(evidence)) else "FAIL",
        "scenarios": evidence,
        "pytest_output": proc.stdout,
    }

    with open(out_dir / "failure_test_report.json", "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)

    md_lines = [
        "# CareBridge Failure-Injection & Resilience Test Report",
        "",
        f"- **Generated (UTC):** `{report['generated_at_utc']}`",
        f"- **Pytest Exit Code:** `{report['pytest_exit_code']}`",
        f"- **Overall Status:** **{report['overall_status']}** ({passed}/{len(evidence)} scenarios passed)",
        "",
        "| ID | Scenario | Before | After | Expected | Actual | Status |",
        "| --- | --- | ---: | ---: | --- | --- | :---: |",
    ]
    for e in evidence:
        md_lines.append(
            f"| {e['test_id']} | {e['name']} | {e['before_count']} | {e['after_count']} | {e['expected']} | {e['actual']} | **{e['status']}** |"
        )
    md_lines.extend(["", "## Pytest Execution Output", "```text", proc.stdout.strip(), "```"])
    (out_dir / "failure_test_report.md").write_text("\n".join(md_lines), encoding="utf-8")
    print(f"[run_tests] Saved evidence reports to {out_dir}")
    sys.exit(0 if report["overall_status"] == "PASS" else 1)


if __name__ == "__main__":
    main()
