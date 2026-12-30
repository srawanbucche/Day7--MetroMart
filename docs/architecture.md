# CareBridge Lakehouse Architecture & Design Decisions

## Zone Layout & Partitioning
- **Landing Zone (`data/landing/`)**: Immutable raw source files (`clinics`, `patients`, `appointments`, `visits`, `billing`, `payments`, `cdc_changes`) with SHA-256 checksums recorded in `data/metadata/ingestion_ledger.jsonl`.
- **Bronze Zone (`data/bronze/`)**: Raw ACID Delta Lake tables preserving original string values plus lineage metadata columns (`_batch_id`, `_source_name`, `_source_file`, `_file_checksum`, `_ingested_at_utc`).
- **Silver Zone (`data/silver/`)**: Standardised, validated, deduplicated Delta Lake tables. `appointments`, `visits`, and `billing` are partitioned by **YYYY-MM month** rather than daily date to prevent excessive small files while supporting monthly range pruning.
- **Gold Zone (`data/gold/`)**: Compacted business-ready Delta tables (`clinic_performance`, `revenue_analytics`, `appointment_analytics`, `payment_reconciliation`, `operational_scorecard`) with zero raw PII.
- **Quarantine Zone (`data/quarantine/`)**: Critical rule failures persisted with `record_key`, `rejection_reason`, `batch_id`, and `source_file`.

## Spark Optimization Decisions
Configured in `processing/spark_session.py` and mirrored in `azure/databricks/carebridge_pyspark_delta_job.py`:
1. **Broadcast Join** for `clinics` master table (12 rows) — eliminates expensive shuffle exchanges when enriching appointments, visits, and billing.
2. **Adaptive Query Execution (AQE)** + partition coalescing — dynamically reduces empty/tiny shuffle partitions.
3. **Monthly Partitioning** (`appointment_month`, `visit_month`, `bill_month`) — avoids small-file explosion.
4. **Delta Compaction (`OPTIMIZE`)** — executed locally via `deltalake.DeltaTable.optimize.compact()` on all Gold tables.
