# CareBridge Failure-Injection & Resilience Test Report

- **Generated (UTC):** `2026-12-29T03:42:26.442423+00:00`
- **Pytest Exit Code:** `0`
- **Overall Status:** **PASS** (7/7 scenarios passed)

| ID | Scenario | Before | After | Expected | Actual | Status |
| --- | --- | ---: | ---: | --- | --- | :---: |
| TEST-1 | Watermark Failure & Recovery | 1 | 2 | Watermark rolled back to 2025-01-10 10:00:00; PAT-102 ingested; final count=2 | action=ROLLED_BACK, rolled_back_to=2025-01-10 10:00:00, rows_written=1, final_wm=2025-01-25 14:00:00 | **PASS** |
| TEST-2 | Duplicate CDC Delivery | 2 | 2 | 2nd replay skipped_duplicate=1, history rows remain 2, invariant violations=0 | skipped_duplicate=1, rows_after=2, violations=0 | **PASS** |
| TEST-3 | Out-of-Order CDC Updates | 1 | 2 | skipped_out_of_order=1, current city=Hyderabad, history rows=2 | skipped_out_of_order=1, current_city=Hyderabad, rows=2 | **PASS** |
| TEST-4 | Schema Drift Detection & Compatibility | 1 | 1 | Aliased->WARNING/EVOLVE_AND_ALLOW; Broken->CRITICAL/QUARANTINE_OR_HALT | aliased=WARNING/EVOLVE_AND_ALLOW (renames=6), broken=CRITICAL/QUARANTINE_OR_HALT | **PASS** |
| TEST-5 | Partial Pipeline Failure & Restart | 2 | 2 | Final row count=2, exact revenue=2800.00, ingestion checkpoint preserved | rows=2, total_net=2800.0, ingestion_done=True | **PASS** |
| TEST-6 | Financial Mismatch & Late Billing Correction | 1 | 1 | v0=1000.00, v1=800.00, row_count=1, delta_version=1 | v0=1000.00, v1=800.00, rows=1, delta_version=1 | **PASS** |
| TEST-7 | Quality Gate Blocks Gold Publication | 1 | 1 | QualityGateBlockedError raised; Gold publication blocked | blocked=True, variance=300.0 | **PASS** |

## Pytest Execution Output
```text
============================= test session starts ==============================
platform darwin -- Python 3.14.8, pytest-9.2.0, pluggy-1.7.0 -- /Users/aratihajgulkar/Desktop/day 8 /.venv/bin/python
cachedir: .pytest_cache
rootdir: /Users/aratihajgulkar/Desktop/day 8 
plugins: anyio-4.16.0
collecting ... collected 8 items

tests/test_billing_correction.py::test_late_billing_correction_no_double_counting PASSED [ 12%]
tests/test_duplicate_cdc.py::test_duplicate_cdc_replay PASSED            [ 25%]
tests/test_out_of_order.py::test_out_of_order_cdc_ignored PASSED         [ 37%]
tests/test_partial_failure.py::test_partial_failure_restart_no_duplicates PASSED [ 50%]
tests/test_quality_gate.py::test_quality_gate_blocks_gold_on_financial_mismatch PASSED [ 62%]
tests/test_quality_gate.py::test_rbac_denies_analytics_access_to_raw_pii PASSED [ 75%]
tests/test_schema_drift.py::test_schema_drift_alias_and_mismatch PASSED  [ 87%]
tests/test_watermark_failure.py::test_watermark_failure_and_recovery PASSED [100%]

=============================== warnings summary ===============================
tests/test_billing_correction.py: 4 warnings
tests/test_duplicate_cdc.py: 6 warnings
tests/test_out_of_order.py: 3 warnings
tests/test_partial_failure.py: 2 warnings
tests/test_watermark_failure.py: 2 warnings
  /Users/aratihajgulkar/Desktop/day 8 /cdc/merge_operations.py:204: DeprecationWarning: The pyarrow engine of to_pandas is deprecated and will be removed in a future release; pass engine="datafusion". The engines differ in edge cases: see the "Choosing an engine" section of the Querying Delta Tables docs before migrating.
    return dt.to_pandas()

tests/test_billing_correction.py::test_late_billing_correction_no_double_counting
tests/test_billing_correction.py::test_late_billing_correction_no_double_counting
tests/test_duplicate_cdc.py::test_duplicate_cdc_replay
tests/test_duplicate_cdc.py::test_duplicate_cdc_replay
tests/test_out_of_order.py::test_out_of_order_cdc_ignored
tests/test_partial_failure.py::test_partial_failure_restart_no_duplicates
  /Users/aratihajgulkar/Desktop/day 8 /cdc/merge_operations.py:68: DeprecationWarning: The pyarrow engine of to_pandas is deprecated and will be removed in a future release; pass engine="datafusion". The engines differ in edge cases: see the "Choosing an engine" section of the Querying Delta Tables docs before migrating.
    existing_df = dt.to_pandas()

tests/test_billing_correction.py::test_late_billing_correction_no_double_counting
tests/test_duplicate_cdc.py::test_duplicate_cdc_replay
tests/test_duplicate_cdc.py::test_duplicate_cdc_replay
tests/test_out_of_order.py::test_out_of_order_cdc_ignored
tests/test_partial_failure.py::test_partial_failure_restart_no_duplicates
  /Users/aratihajgulkar/Desktop/day 8 /cdc/merge_operations.py:175: DeprecationWarning: The pyarrow engine of to_pandas is deprecated and will be removed in a future release; pass engine="datafusion". The engines differ in edge cases: see the "Choosing an engine" section of the Querying Delta Tables docs before migrating.
    "total_target_rows": len(new_dt.to_pandas()),

tests/test_watermark_failure.py::test_watermark_failure_and_recovery
  /Users/aratihajgulkar/Desktop/day 8 /ingestion/incremental_ingestion.py:27: DeprecationWarning: The pyarrow engine of to_pandas is deprecated and will be removed in a future release; pass engine="datafusion". The engines differ in edge cases: see the "Choosing an engine" section of the Querying Delta Tables docs before migrating.
    df = dt.to_pandas()

-- Docs: https://docs.pytest.org/en/stable/how-to/capture-warnings.html
======================== 8 passed, 29 warnings in 0.75s ========================
```