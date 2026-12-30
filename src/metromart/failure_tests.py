"""All 6 Mandatory Failure-Injection Tests running inside isolated temp lakes with captured JSON evidence."""

from __future__ import annotations

import csv
import json
import shutil
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from metromart.analytics import LocalAthenaEngine
from metromart.config import get_paths, load_config
from metromart.orchestrator import PipelineContext, PipelineOrchestrator
from metromart.security import PermissionDeniedError


def _make_mini_orders(path: Path, rows: list[list[Any]], header: list[str] | None = None) -> None:
    hdr = header or ["order_id", "customer_id", "product_id", "channel", "order_timestamp", "quantity", "unit_price", "discount", "order_status"]
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(hdr)
        w.writerows(rows)


def _new_isolated_ctx(tmp_dir: Path) -> tuple[PipelineContext, PipelineOrchestrator]:
    cfg = load_config()
    paths = get_paths(base_root=tmp_dir, config=cfg)
    ctx = PipelineContext(paths, cfg)
    return ctx, PipelineOrchestrator(ctx)


def run_all_failure_injection_tests(evidence_output: Path) -> dict[str, Any]:
    """Execute ALL 6 mandatory failure-injection tests and write structured JSON evidence."""
    results: dict[str, Any] = {}
    root_tmp = Path(tempfile.mkdtemp(prefix="metromart_fit_"))

    try:
        # ------------------------------------------------------------------
        # TEST 1: Duplicate delivery
        # ------------------------------------------------------------------
        t1_dir = root_tmp / "test1_duplicate"
        ctx1, orch1 = _new_isolated_ctx(t1_dir)
        orders_csv = ctx1.paths.landing_dir / "orders_batch.csv"
        _make_mini_orders(orders_csv, [
            ["ORD-T1-001", "CUST-01", "PRD-01", "WEB", "2026-12-18T10:00:00Z", 2, 100.0, 10.0, "PLACED"],
            ["ORD-T1-002", "CUST-02", "PRD-02", "mobile", "2026-12-18T11:00:00Z", 1, 250.0, 0.0, "DELIVERED"],
            ["ORD-T1-003", "CUST-03", "PRD-03", "STORE", "2026-12-19T09:00:00Z", 3, 50.0, 15.0, "SHIPPED"],
        ])
        r1a = orch1.run_end_to_end(run_id="fit1-run-a", ingest_date="2026-12-19")
        ath1 = LocalAthenaEngine(ctx1.lake, ctx1.ledger, ctx1.iam, ctx1.paths.query_outputs_dir)
        before = ath1.query_scalar("SELECT COUNT(*) AS cnt, ROUND(SUM(gross_amount),2) AS gross, ROUND(SUM(net_amount),2) AS net FROM orders")

        # Re-upload the EXACT SAME file a second time
        r1b = orch1.run_end_to_end(run_id="fit1-run-b", ingest_date="2026-12-20")
        after = ath1.query_scalar("SELECT COUNT(*) AS cnt, ROUND(SUM(gross_amount),2) AS gross, ROUND(SUM(net_amount),2) AS net FROM orders")

        # Also test different-file checksum carrying SAME business keys
        orders_csv_mod = ctx1.paths.landing_dir / "orders_batch.csv"
        _make_mini_orders(orders_csv_mod, [
            ["ORD-T1-001", "CUST-01", "PRD-01", "WEB", "2026-12-18T10:00:00Z", 2, 100.0, 10.0, "PLACED"],
            ["ORD-T1-002", "CUST-02", "PRD-02", "mobile", "2026-12-18T11:00:00Z", 1, 250.0, 0.0, "DELIVERED"],
            ["ORD-T1-003", "CUST-03", "PRD-03", "STORE", "2026-12-19T09:00:00Z", 3, 50.0, 15.0, "SHIPPED"],
            ["ORD-T1-001", "CUST-01", "PRD-01", "WEB", "2026-12-18T12:00:00Z", 2, 100.0, 10.0, "DELIVERED"],
        ])
        r1c = orch1.run_end_to_end(run_id="fit1-run-c", ingest_date="2026-12-20")
        after_replay_merge = ath1.query_scalar("SELECT COUNT(*) AS cnt, ROUND(SUM(gross_amount),2) AS gross, ROUND(SUM(net_amount),2) AS net FROM orders")

        t1_pass = (before == after) and (before["cnt"] == after_replay_merge["cnt"]) and (before["net"] == after_replay_merge["net"])
        results["1_duplicate_delivery"] = {
            "status": "PASS" if t1_pass else "FAIL",
            "scenario": "Upload identical source file twice AND replay updated duplicate business keys",
            "run_b_batch_status": r1b["stages"]["batch_ingestion"]["orders"]["status"],
            "totals_after_run_1": before,
            "totals_after_exact_duplicate_run_2": after,
            "totals_after_key_replay_run_3": after_replay_merge,
            "run_1_status": r1a["status"],
            "run_3_status": r1c["status"],
        }

        # ------------------------------------------------------------------
        # TEST 2: Late-arriving event older than watermark
        # ------------------------------------------------------------------
        t2_dir = root_tmp / "test2_late_event"
        ctx2, orch2 = _new_isolated_ctx(t2_dir)
        orders2 = ctx2.paths.landing_dir / "orders_batch.csv"
        _make_mini_orders(orders2, [
            ["ORD-T2-101", "CUST-01", "PRD-01", "WEB", "2026-12-18T10:00:00Z", 1, 100.0, 0.0, "DELIVERED"],
            ["ORD-T2-102", "CUST-02", "PRD-02", "STORE", "2026-12-19T15:00:00Z", 2, 100.0, 0.0, "DELIVERED"],
        ])
        orch2.run_end_to_end(run_id="fit2-initial", ingest_date="2026-12-19")
        wm_before = ctx2.ledger.get_watermark("orders")
        ath2 = LocalAthenaEngine(ctx2.lake, ctx2.ledger, ctx2.iam, ctx2.paths.query_outputs_dir)
        t2_before = ath2.query_scalar("SELECT COUNT(*) AS cnt, ROUND(SUM(net_amount),2) AS net FROM orders")

        # Now deliver a LATE order dated 2026-12-14 (5 days older than watermark 2026-12-19, inside 7-day lookback!)
        _make_mini_orders(orders2, [
            ["ORD-T2-LATE", "CUST-09", "PRD-09", "PARTNER", "2026-12-14T08:30:00Z", 1, 300.0, 20.0, "DELIVERED"],
        ])
        r2_late = orch2.run_end_to_end(run_id="fit2-late-backfill", ingest_date="2026-12-20")
        t2_after = ath2.query_scalar("SELECT COUNT(*) AS cnt, ROUND(SUM(net_amount),2) AS net FROM orders")
        wm_after = ctx2.ledger.get_watermark("orders")
        late_meta = r2_late["stages"]["batch_transform"]["orders"]

        t2_pass = (
            t2_after["cnt"] == 3
            and t2_after["net"] == 580.0
            and late_meta["late_event_count"] == 1
            and late_meta["table_stats"]["partitions_updated"] == ["2026-12-14"]
            and wm_after["last_event_time"] == wm_before["last_event_time"]  # watermark did not regress!
        )
        results["2_late_event"] = {
            "status": "PASS" if t2_pass else "FAIL",
            "scenario": "Introduce event 5 days older than current watermark; verify targeted partition backfill without full reload or watermark regression",
            "watermark_before": wm_before["last_event_time"],
            "watermark_after": wm_after["last_event_time"],
            "late_events_detected": late_meta["late_event_count"],
            "partitions_updated_only": late_meta["table_stats"]["partitions_updated"],
            "totals_before": t2_before,
            "totals_after": t2_after,
        }

        # ------------------------------------------------------------------
        # TEST 3: Schema drift (non-breaking alias rename + breaking missing column)
        # ------------------------------------------------------------------
        t3_dir = root_tmp / "test3_schema_drift"
        ctx3, orch3 = _new_isolated_ctx(t3_dir)
        orders3 = ctx3.paths.landing_dir / "orders_batch.csv"
        # 3a: Non-breaking column rename (unit_price -> item_price, quantity -> qty) + extra column loyalty_points
        _make_mini_orders(
            orders3,
            [["ORD-T3-001", "CUST-01", "PRD-01", "WEB", "2026-12-19T10:00:00Z", 2, 120.0, 10.0, "PLACED", 50]],
            header=["order_id", "customer_id", "product_id", "channel", "order_timestamp", "qty", "item_price", "discount", "order_status", "loyalty_points"],
        )
        r3a = orch3.run_end_to_end(run_id="fit3-nonbreaking", ingest_date="2026-12-19")
        sc3a = r3a["stages"]["batch_transform"]["orders"]["schema_check"]

        # 3b: Breaking drift (missing required column 'product_id')
        _make_mini_orders(
            orders3,
            [["ORD-T3-002", "CUST-01", "WEB", "2026-12-19T10:00:00Z", 2, 120.0, 10.0, "PLACED"]],
            header=["order_id", "customer_id", "channel", "order_timestamp", "quantity", "unit_price", "discount", "order_status"],
        )
        r3b = orch3.run_end_to_end(run_id="fit3-breaking", ingest_date="2026-12-20")
        t3b_info = r3b["stages"]["batch_transform"]["orders"]

        t3_pass = (
            sc3a["severity"] == "NON_BREAKING"
            and r3a["stages"]["batch_transform"]["orders"]["accepted_count"] == 1
            and t3b_info["status"] == "QUARANTINED_SCHEMA_DRIFT"
            and t3b_info["rejected_count"] == 1
        )
        results["3_schema_drift"] = {
            "status": "PASS" if t3_pass else "FAIL",
            "scenario": "Detect aliased column rename (safely adapt) and missing required column (quarantine)",
            "non_breaking_drift": {
                "severity": sc3a["severity"],
                "mapped_aliases": sc3a["mapped_aliases"],
                "extra_columns": sc3a["extra_columns"],
                "accepted_count": r3a["stages"]["batch_transform"]["orders"]["accepted_count"],
            },
            "breaking_drift": {
                "status": t3b_info["status"],
                "missing_required": t3b_info["schema_check"]["missing_required"],
                "quarantine_key": t3b_info["quarantine_key"],
                "rejected_count": t3b_info["rejected_count"],
            },
        }

        # ------------------------------------------------------------------
        # TEST 4: Partial failure after raw landing & safe restart
        # ------------------------------------------------------------------
        t4_dir = root_tmp / "test4_partial_failure"
        ctx4, orch4 = _new_isolated_ctx(t4_dir)
        _make_mini_orders(ctx4.paths.landing_dir / "orders_batch.csv", [
            ["ORD-T4-001", "CUST-01", "PRD-01", "WEB", "2026-12-19T10:00:00Z", 2, 150.0, 20.0, "CONFIRMED"],
            ["ORD-T4-002", "CUST-02", "PRD-02", "STORE", "2026-12-19T12:00:00Z", 1, 200.0, 0.0, "DELIVERED"],
        ])
        r4_fail = orch4.run_end_to_end(run_id="fit4-fail", ingest_date="2026-12-19", fail_after_raw_landing=True)
        landed_after_crash = ctx4.ledger.list_entries(state="LANDED")
        curated_exists_after_crash = (ctx4.lake.curated_dir / "orders").exists()

        # Safe recovery from ledger
        r4_resume = orch4.resume_landed_files(run_id="fit4-recover")
        ath4 = LocalAthenaEngine(ctx4.lake, ctx4.ledger, ctx4.iam, ctx4.paths.query_outputs_dir)
        after_recover = ath4.query_scalar("SELECT COUNT(*) AS cnt, ROUND(SUM(net_amount),2) AS net FROM orders")
        landed_after_recover = ctx4.ledger.list_entries(state="LANDED")

        t4_pass = (
            r4_fail["status"] == "FAILED"
            and len(landed_after_crash) == 1
            and not curated_exists_after_crash
            and r4_resume["recovered_count"] == 1
            and after_recover["cnt"] == 2
            and after_recover["net"] == 480.0
            and len(landed_after_recover) == 0
        )
        results["4_partial_failure"] = {
            "status": "PASS" if t4_pass else "FAIL",
            "scenario": "Crash pipeline after raw landing before curated output; restart safely from ledger",
            "initial_run_status": r4_fail["status"],
            "raw_files_stuck_landed_after_crash": len(landed_after_crash),
            "curated_orders_exists_after_crash": curated_exists_after_crash,
            "recovery_run_id": r4_resume["run_id"],
            "recovered_files": r4_resume["recovered_count"],
            "curated_totals_after_recovery": after_recover,
            "raw_files_remaining_landed": len(landed_after_recover),
        }

        # ------------------------------------------------------------------
        # TEST 5: Permission denial (Analytics role attempts unauthorized writes & PII read)
        # ------------------------------------------------------------------
        t5_dir = root_tmp / "test5_permission_denial"
        ctx5, _ = _new_isolated_ctx(t5_dir)
        denials: list[dict[str, Any]] = []
        attempts = [
            ("MetroMartAnalyticsRole", "s3:PutObject", "raw/source=orders/hack.csv"),
            ("MetroMartAnalyticsRole", "s3:DeleteObject", "curated/orders/order_date=2026-12-19/part-00000.parquet"),
            ("MetroMartAnalyticsRole", "s3:GetObject", "restricted/customer_pii/customer_pii_2026-12-20.json"),
            ("MetroMartAnalyticsRole", "s3:GetObject", "raw/source=customers/customer_master.csv"),
            ("MetroMartOpsRole", "s3:GetObject", "restricted/customer_pii/customer_pii_2026-12-20.json"),
        ]
        all_denied = True
        for role, action, key in attempts:
            try:
                if action == "s3:PutObject":
                    ctx5.lake.put_object(key, b"unauthorized", role=role)
                elif action == "s3:DeleteObject":
                    ctx5.lake.delete_object(key, role=role)
                else:
                    ctx5.lake.get_object(key, role=role)
                all_denied = False
                denials.append({"role": role, "action": action, "key": key, "decision": "ALLOW_UNEXPECTED"})
            except PermissionDeniedError as exc:
                denials.append({
                    "role": role,
                    "action": action,
                    "key": key,
                    "decision": exc.evaluation["decision"],
                    "matched_sid": exc.evaluation["matched_sid"],
                })

        # Verify positive control: Analytics role CAN read curated/
        allowed_check = ctx5.iam.evaluate("MetroMartAnalyticsRole", "s3:GetObject", "curated/orders/order_date=2026-12-19/part-00000.parquet", log=True)
        t5_pass = all_denied and allowed_check["allowed"]
        results["5_permission_denial"] = {
            "status": "PASS" if t5_pass else "FAIL",
            "scenario": "Enforce least-privilege IAM boundaries on raw/, curated/, and restricted/customer_pii/",
            "denied_attempts": denials,
            "positive_control_curated_read": allowed_check["decision"],
        }

        # ------------------------------------------------------------------
        # TEST 6: Bad records quarantine & exact reason tracking
        # ------------------------------------------------------------------
        t6_dir = root_tmp / "test6_bad_records"
        ctx6, orch6 = _new_isolated_ctx(t6_dir)
        _make_mini_orders(ctx6.paths.landing_dir / "orders_batch.csv", [
            ["ORD-T6-GOOD", "CUST-01", "PRD-01", "WEB", "2026-12-19T10:00:00Z", 2, 100.0, 10.0, "PLACED"],
            ["", "CUST-01", "PRD-01", "WEB", "2026-12-19T10:00:00Z", 2, 100.0, 0.0, "PLACED"],           # missing key
            ["ORD-T6-B2", "CUST-01", "PRD-01", "WEB", "not-a-date", 2, 100.0, 0.0, "PLACED"],            # invalid date
            ["ORD-T6-B3", "CUST-01", "PRD-01", "WEB", "2026-12-19T10:00:00Z", -5, 100.0, 0.0, "PLACED"], # negative qty
            ["ORD-T6-B4", "CUST-01", "PRD-01", "WEB", "2026-12-19T10:00:00Z", 1, -20.0, 0.0, "PLACED"],  # negative price
            ["ORD-T6-B5", "CUST-01", "PRD-01", "WEB", "2026-12-19T10:00:00Z", 1, 50.0, 99.0, "PLACED"],  # discount > gross
        ])
        (ctx6.paths.landing_dir / "stream_events.json").write_text(
            "\n".join([
                '{"broken_json": ',
                json.dumps({"event_id": "", "event_type": "ORDER_CREATED", "event_time": "2026-12-19T10:00:00Z", "ingestion_time": "2026-12-19T10:00:05Z", "payload": {"order_id": "ORD-1"}}),
                json.dumps({"event_id": "EVT-OK", "event_type": "ORDER_CREATED", "event_time": "2026-12-19T10:00:00Z", "ingestion_time": "2026-12-19T10:00:05Z", "payload": {"order_id": "ORD-1", "amount": 50}}),
                json.dumps({"event_id": "EVT-UNK", "event_type": "ALIEN_EVENT", "event_time": "2026-12-19T10:00:00Z", "ingestion_time": "2026-12-19T10:00:05Z", "payload": {"order_id": "ORD-1"}}),
            ]) + "\n",
            encoding="utf-8",
        )
        r6 = orch6.run_end_to_end(run_id="fit6-bad-records", ingest_date="2026-12-19")
        ord6 = r6["stages"]["batch_transform"]["orders"]
        str6 = r6["stages"]["stream_ingestion"]
        q_ord = json.loads("[" + ",".join(ctx6.lake.get_object(ord6["quarantine_key"], role="MetroMartTransformRole").decode("utf-8").splitlines()) + "]")
        q_str = json.loads("[" + ",".join(ctx6.lake.get_object(str6["quarantine_key"], role="MetroMartTransformRole").decode("utf-8").splitlines()) + "]")

        t6_pass = (ord6["accepted_count"] == 1 and ord6["rejected_count"] == 5 and str6["accepted_count"] == 1 and str6["rejected_count"] == 3)
        results["6_bad_records"] = {
            "status": "PASS" if t6_pass else "FAIL",
            "scenario": "Inject missing keys, invalid dates, negative quantities/prices, discount>gross, malformed JSON, and unknown event types",
            "orders_counts": {"input": ord6["input_count"], "accepted": ord6["accepted_count"], "rejected": ord6["rejected_count"]},
            "orders_quarantine_codes": sorted({r["quarantine_code"] for r in q_ord}),
            "stream_counts": {"input": str6["input_count"], "accepted": str6["accepted_count"], "rejected": str6["rejected_count"]},
            "stream_quarantine_codes": sorted({r["quarantine_code"] for r in q_str}),
        }
    finally:
        shutil.rmtree(root_tmp, ignore_errors=True)

    passed = sum(1 for v in results.values() if v["status"] == "PASS")
    payload = {
        "executed_at": datetime.now(timezone.utc).isoformat(),
        "total_scenarios": len(results),
        "passed": passed,
        "failed": len(results) - passed,
        "overall_status": "PASS" if passed == len(results) else "FAIL",
        "scenarios": results,
    }
    evidence_output.parent.mkdir(parents=True, exist_ok=True)
    evidence_output.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return payload
