# Recovery, Backfill & Disaster Recovery Runbook

## Recovery Objectives
- **RPO (Recovery Point Objective):** `15 minutes` (immutable S3 `raw/` + Kinesis 7-day stream retention + durable checkpointing).
- **RTO (Recovery Time Objective):** `60 minutes` (automated warm rebuild of `curated/` and `Glue Data Catalog` from immutable `raw/`).

## Late-Arriving Event Lookback & Backfill Policy
- **Threshold:** Events with `ingestion_time - event_time > 120 minutes` or `event_time < watermark` are tagged `is_late_event = true`.
- **Lookback Window:** `7 days` automated incremental partition merge.
  - Only impacted `order_date=YYYY-MM-DD` / `event_date=YYYY-MM-DD` partitions are re-merged and atomically rewritten.
  - Historical partitions outside the impacted dates are **never reloaded**.
  - Watermarks advance **monotonically** (a late event never pulls the watermark backward!).
- **Historical Impact Explanation:** When a late order lands for an already-closed reporting day, daily sales totals for that specific `order_date` partition update cleanly on the next Athena query. Downstream BI dashboards should display `ingest_run_id` / `last_refreshed_at` so finance teams distinguish provisional vs restated days.

## Failure Recovery Playbook (Partial Crash After Raw Landing)
1. Inspect `state/ingestion_ledger.sqlite` (or DynamoDB) for entries stuck in `state = 'LANDED'`.
2. Verify `curated/` was not partially corrupted.
3. Execute `PipelineOrchestrator.resume_landed_files()` — picks up only `LANDED` entries, runs deterministic deduplication + partition merge, and transitions them to `SUCCEEDED`.
4. Proven live in Failure-Injection Test #4 (`evidence/failure_injection_results.json`).

## Disaster Recovery Rebuild Verification
- Tested automatically during `extensions` stage: creates an isolated clean lake, replays the entire dataset from scratch, compares `COUNT(*)`, `SUM(gross_amount)`, and `SUM(net_amount)` against production curated totals (`exact_parity_verified: true`), and tests KMS key rotation backward compatibility.
