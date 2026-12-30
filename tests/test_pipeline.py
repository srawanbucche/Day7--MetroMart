"""Automated unit & integration test suite verifying core lake invariants, security, quality & recovery."""

from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import pyarrow.parquet as pq

from metromart.config import get_paths, load_config
from metromart.security import PermissionDeniedError, mask_email, scan_for_hardcoded_secrets
from metromart.orchestrator import PipelineContext


class TestMetroMartDataLake(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.cfg = load_config()
        cls.paths = get_paths(base_root=ROOT, config=cls.cfg)
        cls.ctx = PipelineContext(cls.paths, cls.cfg)

    def test_zones_exist_and_separated(self) -> None:
        self.assertTrue(self.paths.raw_dir.exists())
        self.assertTrue(self.paths.quarantine_dir.exists())
        self.assertTrue(self.paths.curated_dir.exists())
        self.assertTrue(self.paths.restricted_dir.exists())
        self.assertTrue(any(self.paths.raw_dir.rglob("*.enc")), "Raw files must be encrypted")
        self.assertTrue(any(self.paths.curated_dir.rglob("*.parquet")), "Curated Parquet must exist")

    def test_scale_meets_hackathon_targets(self) -> None:
        orders_files = list((self.paths.curated_dir / "orders").rglob("*.parquet"))
        stream_files = list((self.paths.curated_dir / "stream_events").rglob("*.parquet"))
        orders_rows = sum(pq.read_metadata(f).num_rows for f in orders_files)
        stream_rows = sum(pq.read_metadata(f).num_rows for f in stream_files)
        self.assertGreaterEqual(orders_rows, 20000, "Target: 20,000+ curated orders")
        self.assertGreaterEqual(stream_rows, 5000, "Target: 5,000+ stream events")

    def test_customer_pii_masked_in_curated(self) -> None:
        cust_file = next((self.paths.curated_dir / "customers").rglob("*.parquet"))
        cols = pq.read_schema(cust_file).names
        self.assertNotIn("email", cols, "Raw email MUST be excluded from curated customers table")
        self.assertIn("email_masked", cols)
        self.assertIn("email_hash", cols)
        self.assertEqual(mask_email("synthetic.user@example.com"), "s***r@example.com")

    def test_analytics_role_cannot_write_raw_or_read_pii(self) -> None:
        with self.assertRaises(PermissionDeniedError):
            self.ctx.lake.put_object("raw/source=orders/evil.csv", b"bad", role="MetroMartAnalyticsRole")
        with self.assertRaises(PermissionDeniedError):
            self.ctx.lake.get_object("restricted/customer_pii/customer_pii_2026-12-20.json", role="MetroMartAnalyticsRole")

    def test_all_six_failure_injection_tests_passed(self) -> None:
        fit_path = self.paths.evidence_dir / "failure_injection_results.json"
        self.assertTrue(fit_path.exists())
        data = json.loads(fit_path.read_text(encoding="utf-8"))
        self.assertEqual(data["overall_status"], "PASS")
        self.assertEqual(data["passed"], 6)

    def test_advanced_extensions_passed(self) -> None:
        ext_path = self.paths.evidence_dir / "advanced_extensions_results.json"
        self.assertTrue(ext_path.exists())
        data = json.loads(ext_path.read_text(encoding="utf-8"))
        for name, val in data["extensions"].items():
            self.assertEqual(val["status"], "PASS", f"Extension {name} failed")

    def test_no_hardcoded_secrets(self) -> None:
        res = scan_for_hardcoded_secrets(ROOT)
        self.assertEqual(res["status"], "PASS", f"Secret scan found issues: {res['findings']}")

    def test_glue_catalog_and_ledger_populated(self) -> None:
        tables = self.ctx.catalog.list_tables()
        self.assertGreaterEqual(len(tables), 6)
        entries = self.ctx.ledger.list_entries()
        self.assertGreaterEqual(len(entries), 6)
        self.assertTrue(self.paths.checkpoints_file.exists())


if __name__ == "__main__":
    unittest.main()
