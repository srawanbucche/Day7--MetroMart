"""CLI entrypoint to generate data and execute the full CareBridge Lakehouse pipeline."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from orchestration.pipeline_runner import run_full_pipeline
from scripts.generate_data import generate_all


def main() -> None:
    parser = argparse.ArgumentParser(description="Run CareBridge Enterprise Azure Lakehouse simulation")
    parser.add_argument("--regenerate", action="store_true", help="Regenerate synthetic datasets before running")
    parser.add_argument("--with-correction", action="store_true", help="Apply incremental BILL-000001 (1000->800) correction batch")
    parser.add_argument("--run-id", type=str, default=None, help="Optional explicit run ID")
    parser.add_argument("--resume", action="store_true", help="Resume from last completed stage checkpoint")
    args = parser.parse_args()

    if args.regenerate:
        generate_all()

    summary = run_full_pipeline(
        run_id=args.run_id,
        resume=args.resume,
        apply_incremental_billing_correction=args.with_correction,
    )
    print(json.dumps(summary, indent=2, default=str))


if __name__ == "__main__":
    main()
