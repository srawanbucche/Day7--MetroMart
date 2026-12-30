"""Single CLI entry point for MetroMart Serverless Data Lake simulation."""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "src"))

from metromart.analytics import LocalAthenaEngine
from metromart.config import get_paths, load_config
from metromart.data_generator import generate_all_synthetic_data
from metromart.extensions import run_all_advanced_extensions
from metromart.failure_tests import run_all_failure_injection_tests
from metromart.orchestrator import PipelineContext, PipelineOrchestrator
from metromart.reporting import generate_reports


def _clean_runtime(paths) -> None:
    for d in (paths.lake_dir, paths.state_dir, paths.evidence_dir, paths.reports_dir):
        if d.exists():
            shutil.rmtree(d, ignore_errors=True)
    paths.ensure_dirs()


def main() -> int:
    parser = argparse.ArgumentParser(description="MetroMart AWS Serverless Data Lake Simulator")
    parser.add_argument(
        "command",
        nargs="?",
        default="all",
        choices=["all", "generate", "run", "analyze", "test-failures", "extensions", "clean-all"],
        help="Pipeline stage to execute (default: all)",
    )
    args = parser.parse_args()

    cfg = load_config()
    paths = get_paths(base_root=ROOT, config=cfg)

    if args.command == "clean-all":
        _clean_runtime(paths)
        print("Cleaned runtime artifacts (lake, state, evidence, reports).")
        return 0

    if args.command in ("generate", "all"):
        print("[1/5] Generating synthetic MetroMart datasets...")
        gen_info = generate_all_synthetic_data(paths.landing_dir, cfg)
        for fname, meta in gen_info.items():
            print(f"   - {fname}: {meta['rows']:,} rows")
        if args.command == "generate":
            return 0

    ctx = PipelineContext(paths, cfg)
    orch = PipelineOrchestrator(ctx)

    pipeline_res: dict = {"run_id": "existing-state", "status": "SUCCEEDED"}
    if args.command in ("run", "all"):
        print("[2/5] Running end-to-end batch + Kinesis streaming pipeline...")
        pipeline_res = orch.run_end_to_end()
        print(f"   - Run {pipeline_res['run_id']}: {pipeline_res['status']} | {pipeline_res.get('totals', {})}")
        if pipeline_res["status"] != "SUCCEEDED":
            print(f"   - ERROR: {pipeline_res.get('error')}")
            return 1
        if args.command == "run":
            return 0

    analytics_res: dict = {}
    if args.command in ("analyze", "all", "extensions"):
        print("[3/5] Running Athena-equivalent SQL queries against curated Parquet...")
        athena = LocalAthenaEngine(ctx.lake, ctx.ledger, ctx.iam, paths.query_outputs_dir)
        analytics_res = athena.run_all_queries()
        print(f"   - Executed {len(analytics_res['queries'])} SQL queries. Headlines: {analytics_res['manifest']['headline_kpis']}")
        if args.command == "analyze":
            return 0

    fit_res: dict = {}
    if args.command in ("test-failures", "all"):
        print("[4/5] Executing all 6 mandatory failure-injection tests...")
        fit_res = run_all_failure_injection_tests(paths.evidence_dir / "failure_injection_results.json")
        print(f"   - Result: {fit_res['passed']}/{fit_res['total_scenarios']} PASSED ({fit_res['overall_status']})")
        if args.command == "test-failures":
            return 0 if fit_res["overall_status"] == "PASS" else 1

    if args.command in ("extensions", "all"):
        print("[5/5] Running Advanced Extensions A-H + Generating Dashboard & Report...")
        ext_res = run_all_advanced_extensions(ctx, analytics_res)
        if not fit_res:
            fit_path = paths.evidence_dir / "failure_injection_results.json"
            fit_res = json.loads(fit_path.read_text(encoding="utf-8")) if fit_path.exists() else {"passed": 0, "total_scenarios": 6, "scenarios": {}}
        out_paths = generate_reports(ctx, pipeline_res, analytics_res, fit_res, ext_res)
        print(f"   - Secret Scan: {ext_res['secret_scan_status']}")
        print(f"   - Dashboard: {out_paths['dashboard']}")
        print(f"   - Report:    {out_paths['report']}")

    print("MetroMart Data Lake pipeline completed successfully.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
