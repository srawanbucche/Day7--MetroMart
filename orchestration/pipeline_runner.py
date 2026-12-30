"""End-to-end CareBridge Lakehouse pipeline orchestrator."""

from __future__ import annotations

import json
import shutil
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd

from analytics.analytics_runner import (
    build_gold_tables,
    generate_kpi_lineage_trace,
    publish_duckdb_and_run_sql,
)
from analytics.reconciliation import reconcile_entity, run_reconciliation_gate
from cdc.cdc_processor import process_cdc_events
from cdc.merge_operations import read_delta_table
from common.config import PROJECT_ROOT, ensure_lakehouse_dirs, load_settings, resolve_path
from ingestion.batch_ingestion import ingest_all_sources, ingest_source_batch
from ingestion.ingestion_ledger import IngestionLedger
from ingestion.metadata_reader import get_source_config_by_name
from ingestion.watermark_manager import WatermarkManager
from monitoring.alerts import raise_alert
from monitoring.logger import emit_event, get_logger
from monitoring.metrics import record_pipeline_run, save_cost_perf_comparison
from orchestration.workflow import WorkflowCheckpoint
from processing.appointment_transform import transform_appointments
from processing.billing_transform import transform_billing
from processing.clinic_transform import transform_clinics
from processing.data_quality import save_quality_scorecard
from processing.patient_transform import transform_patients
from processing.payment_transform import transform_payments
from processing.visit_transform import transform_visits
from security.masking import run_security_verification_suite

logger = get_logger("orchestration.pipeline")


def run_full_pipeline(
    run_id: Optional[str] = None,
    resume: bool = False,
    fail_stage: Optional[str] = None,
    block_gold_on_failure: bool = True,
    apply_incremental_billing_correction: bool = False,
) -> Dict[str, Any]:
    """Execute the full Bronze -> Silver -> CDC/SCD2 -> DQ/Recon -> Gold -> DuckDB pipeline."""
    ensure_lakehouse_dirs()
    settings = load_settings()
    run_id = run_id or f"RUN-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:5]}"
    started_at = datetime.now(timezone.utc).isoformat()
    t_total = time.perf_counter()

    ckpt = WorkflowCheckpoint()
    ledger = IngestionLedger()
    wm_mgr = WatermarkManager()
    summary: Dict[str, Any] = {"run_id": run_id, "started_at": started_at, "stages": {}}

    try:
        # STAGE 1: Metadata-Driven Ingestion (Landing -> Bronze)
        if not (resume and ckpt.is_stage_complete(run_id, "ingestion")):
            t0 = time.perf_counter()
            s_start = datetime.now(timezone.utc).isoformat()
            ing_results = ingest_all_sources(run_id=run_id, ledger=ledger, watermark_mgr=wm_mgr)
            total_read = sum(r["rows_read"] for r in ing_results)
            total_written = sum(r["rows_written"] for r in ing_results)
            record_pipeline_run(
                run_id, "INGESTION_LANDING_TO_BRONZE", "SUCCEEDED",
                s_start, datetime.now(timezone.utc).isoformat(), time.perf_counter() - t0,
                total_read, total_written, 0, details={"sources": len(ing_results)}
            )
            ckpt.mark_stage_complete(run_id, "ingestion", {"rows_written": total_written})
            summary["stages"]["ingestion"] = {"rows_read": total_read, "rows_written": total_written, "sources": ing_results}
        else:
            logger.info(f"[{run_id}] Skipping stage 'ingestion' (already checkpointed).")

        if fail_stage == "silver":
            raise RuntimeError("Injected partial failure before SILVER transformation stage.")

        # STAGE 2: Bronze -> Silver Transformations + Quarantine + Quality Scorecards
        scorecards: List[Dict[str, Any]] = []
        recon_checks: List[Dict[str, Any]] = []
        if not (resume and ckpt.is_stage_complete(run_id, "silver")):
            t0 = time.perf_counter()
            s_start = datetime.now(timezone.utc).isoformat()

            b_clinics = read_delta_table(resolve_path("data/bronze/clinics"))
            s_clinics, sc_cln = transform_clinics(b_clinics, batch_id=run_id)
            scorecards.append(sc_cln)
            valid_clinics = set(s_clinics["clinic_id"].astype(str))

            b_patients = read_delta_table(resolve_path("data/bronze/patients"))
            s_patients, sc_pat = transform_patients(b_patients, batch_id=run_id)
            scorecards.append(sc_pat)
            valid_patients = set(s_patients["patient_id"].astype(str))

            b_appts = read_delta_table(resolve_path("data/bronze/appointments"))
            s_appts, sc_appt = transform_appointments(b_appts, batch_id=run_id, valid_patient_ids=valid_patients, valid_clinic_ids=valid_clinics)
            scorecards.append(sc_appt)
            valid_appts = set(s_appts["appointment_id"].astype(str))

            b_visits = read_delta_table(resolve_path("data/bronze/visits"))
            s_visits, sc_visit = transform_visits(b_visits, batch_id=run_id, valid_appointment_ids=valid_appts, valid_patient_ids=valid_patients, valid_clinic_ids=valid_clinics)
            scorecards.append(sc_visit)
            valid_visits = set(s_visits["visit_id"].astype(str))

            b_billing = read_delta_table(resolve_path("data/bronze/billing"))
            s_billing, sc_bill = transform_billing(
                b_billing, batch_id=run_id, valid_visit_ids=valid_visits,
                unusual_threshold=float(settings["data_quality"]["unusual_bill_amount_threshold"]),
            )
            scorecards.append(sc_bill)
            valid_bills = set(s_billing["bill_id"].astype(str))

            b_payments = read_delta_table(resolve_path("data/bronze/payments"))
            s_payments, sc_pay = transform_payments(b_payments, batch_id=run_id, valid_bill_ids=valid_bills)
            scorecards.append(sc_pay)

            save_quality_scorecard(scorecards, run_id=run_id)

            # Reconciliation checks
            recon_checks = [
                reconcile_entity("clinics", b_clinics, s_clinics, sc_cln["rejected_records"], sc_cln["duplicate_records"], "clinic_id"),
                reconcile_entity("patients", b_patients, s_patients, sc_pat["rejected_records"], sc_pat["duplicate_records"], "patient_id"),
                reconcile_entity("appointments", b_appts, s_appts, sc_appt["rejected_records"], sc_appt["duplicate_records"], "appointment_id"),
                reconcile_entity("visits", b_visits, s_visits, sc_visit["rejected_records"], sc_visit["duplicate_records"], "visit_id"),
                reconcile_entity("billing", b_billing, s_billing, sc_bill["rejected_records"], sc_bill["duplicate_records"], "bill_id", amount_col="net_amount"),
                reconcile_entity("payments", b_payments, s_payments, sc_pay["rejected_records"], sc_pay["duplicate_records"], "payment_id", amount_col="payment_amount"),
            ]
            run_reconciliation_gate(recon_checks, run_id=run_id, block_gold_on_failure=block_gold_on_failure)

            s_rows_read = sum(s["total_records"] for s in scorecards)
            s_rows_written = sum(s["accepted_records"] for s in scorecards)
            s_rows_rej = sum(s["rejected_records"] for s in scorecards)
            record_pipeline_run(
                run_id, "TRANSFORM_BRONZE_TO_SILVER", "SUCCEEDED",
                s_start, datetime.now(timezone.utc).isoformat(), time.perf_counter() - t0,
                s_rows_read, s_rows_written, s_rows_rej,
            )
            ckpt.mark_stage_complete(run_id, "silver", {"rows_written": s_rows_written, "rows_rejected": s_rows_rej})
            summary["stages"]["silver"] = {"rows_written": s_rows_written, "rows_rejected": s_rows_rej}
        else:
            logger.info(f"[{run_id}] Skipping stage 'silver' (already checkpointed).")

        # STAGE 3: CDC & SCD Type 2 Dimension Processing
        if not (resume and ckpt.is_stage_complete(run_id, "cdc_scd2")):
            t0 = time.perf_counter()
            s_start = datetime.now(timezone.utc).isoformat()
            cdc_df = read_delta_table(resolve_path("data/bronze/cdc_changes"))
            events = cdc_df.to_dict(orient="records") if not cdc_df.empty else []
            cdc_stats = process_cdc_events(events, run_id=run_id)
            with open(PROJECT_ROOT / "reports" / "quality" / "latest_cdc_report.json", "w", encoding="utf-8") as f:
                json.dump(cdc_stats, f, indent=2, default=str)
            record_pipeline_run(
                run_id, "CDC_AND_SCD_TYPE2", "SUCCEEDED",
                s_start, datetime.now(timezone.utc).isoformat(), time.perf_counter() - t0,
                cdc_stats["total_events"], cdc_stats["applied_insert"] + cdc_stats["applied_update"] + cdc_stats["applied_delete_tombstone"],
                0,
                details={k: v for k, v in cdc_stats.items() if k != "event_audit"},
            )
            ckpt.mark_stage_complete(run_id, "cdc_scd2")
            summary["stages"]["cdc_scd2"] = {k: v for k, v in cdc_stats.items() if k != "event_audit"}
        else:
            logger.info(f"[{run_id}] Skipping stage 'cdc_scd2' (already checkpointed).")

        # Optional Incremental Billing Correction demonstration (BILL-000001: 1000 -> 800)
        if apply_incremental_billing_correction:
            t_inc = time.perf_counter()
            corr_src = PROJECT_ROOT / "data" / "generated" / "incremental_drop" / "billing_correction_batch.csv"
            corr_dst = resolve_path("data/landing/billing/billing_correction_batch.csv")
            if corr_src.exists():
                shutil.copy2(corr_src, corr_dst)
                bill_cfg = get_source_config_by_name("billing")
                inc_res = ingest_source_batch(bill_cfg, run_id=f"{run_id}-INC", ledger=ledger, watermark_mgr=wm_mgr)
                # Incremental transform on new rows only
                new_bill_df = pd.read_csv(corr_dst, dtype=str)
                new_bill_df["_batch_id"] = inc_res["batch_id"]
                new_bill_df["_source_file"] = corr_dst.name
                valid_visits_now = set(read_delta_table(resolve_path("data/silver/visits"))["visit_id"].astype(str))
                _, sc_inc = transform_billing(new_bill_df, batch_id=inc_res["batch_id"], valid_visit_ids=valid_visits_now)
                inc_dur = time.perf_counter() - t_inc
                summary["stages"]["incremental_billing_correction"] = {"ingest": inc_res, "scorecard": sc_inc, "duration_seconds": round(inc_dur, 4)}
                # Save full-vs-incremental comparison
                full_dur = max(time.perf_counter() - t_total, 0.01)
                save_cost_perf_comparison(
                    full_metrics={"rows_processed": summary.get("stages", {}).get("ingestion", {}).get("rows_read", 45000), "duration_seconds": full_dur},
                    incremental_metrics={"rows_processed": len(new_bill_df), "duration_seconds": inc_dur},
                )

        if fail_stage == "gold":
            raise RuntimeError("Injected partial failure before GOLD publication stage.")

        # STAGE 4: Gold Layer + DuckDB Serving + 8 SQL Queries + Lineage Trace + Security Audit
        if not (resume and ckpt.is_stage_complete(run_id, "gold")):
            t0 = time.perf_counter()
            s_start = datetime.now(timezone.utc).isoformat()
            gold_counts = build_gold_tables(run_id=run_id)
            sql_summary = publish_duckdb_and_run_sql(run_id=run_id)
            lineage = generate_kpi_lineage_trace(run_id=run_id)
            sec_results = run_security_verification_suite()
            with open(PROJECT_ROOT / "reports" / "quality" / "latest_security_audit.json", "w", encoding="utf-8") as f:
                json.dump({"run_id": run_id, "results": sec_results}, f, indent=2)
            record_pipeline_run(
                run_id, "PUBLISH_GOLD_AND_SERVING", "SUCCEEDED",
                s_start, datetime.now(timezone.utc).isoformat(), time.perf_counter() - t0,
                sum(gold_counts.values()), sum(gold_counts.values()), 0,
                details={"gold_tables": gold_counts, "sql_queries": sql_summary["query_count"]},
            )
            ckpt.mark_stage_complete(run_id, "gold", {"gold_tables": gold_counts})
            summary["stages"]["gold"] = {"counts": gold_counts, "sql_queries": sql_summary["query_count"], "lineage_consistent": lineage["lineage_consistent"]}

        ckpt.mark_run_status(run_id, "SUCCEEDED")
        summary["status"] = "SUCCEEDED"
        summary["ended_at"] = datetime.now(timezone.utc).isoformat()
        summary["duration_seconds"] = round(time.perf_counter() - t_total, 4)
        emit_event("orchestration.pipeline", "PIPELINE_SUCCEEDED", f"CareBridge pipeline {run_id} succeeded in {summary['duration_seconds']}s", run_id=run_id)
        return summary

    except Exception as exc:
        ckpt.mark_run_status(run_id, "FAILED", error=str(exc))
        raise_alert("SEV1", "PIPELINE_FAILURE", f"Pipeline {run_id} failed", str(exc), run_id=run_id)
        emit_event("orchestration.pipeline", "PIPELINE_FAILED", str(exc), level="ERROR", run_id=run_id)
        raise
