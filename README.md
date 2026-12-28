# MetroMart AWS Serverless Data Lake, Streaming Ingestion & Governance Platform

A production-structured, end-to-end implementation of the **Day 07 – Cloud Data Engineering Hackathon** challenge for **MetroMart**, a multi-city omnichannel retailer.

Because local AWS credentials/CLI are not attached in this environment, this solution provides **both**:
1. **A reproducible local simulation with full AWS parity** — real AES-256-GCM envelope encryption (SSE-KMS + key rotation), real IAM policy evaluation engine (Explicit Deny > Allow > Implicit Deny), real Snappy-compressed Hive-partitioned Parquet, real SQLite-backed Ingestion Ledger & Watermarks, Kinesis 4-shard streaming simulator with durable checkpoints, Glue Data Catalog store, Athena-equivalent SQL engine running 8 queries, CloudWatch metrics & alarm evaluator, Step Functions-style orchestrator, and a standalone offline interactive HTML Dashboard.
2. **Ready-to-deploy AWS cloud artifacts** — production AWS Glue 4.0 PySpark ETL script, Step Functions ASL state machine, Terraform & CloudFormation IaC, IAM/S3/KMS/Lake Formation JSON policies, CloudWatch Dashboard & Alarms JSON, and authentic AWS Athena SQL DDL/queries.

---

## Quick Start

```powershell
cd C:\Users\Aniket\.gemini\antigravity\scratch\metromart-datalake

# Run the entire end-to-end pipeline (generate -> ingest -> transform -> analyze -> 6 failure tests -> 8 extensions -> dashboard)
python run_pipeline.py all

# Run individual stages
python run_pipeline.py generate       # Synthetic CSV/NDJSON datasets (25k+ orders, 6k+ stream events)
python run_pipeline.py run            # Batch + Kinesis stream ingestion, ETL, catalog, ledger
python run_pipeline.py analyze        # Execute all 8 Athena SQL queries on curated Parquet
python run_pipeline.py test-failures  # Run all 6 mandatory failure-injection tests
python run_pipeline.py extensions     # Run all 8 advanced extensions (A-H) + reports
python run_pipeline.py clean-all      # Reset runtime lake/state/evidence/reports

# Run automated verification test suite
python -m unittest discover -s tests -v
```

After running `python run_pipeline.py all`, open:
- **Interactive Dashboard:** `reports/dashboard.html`
- **Executive Report:** `reports/HACKATHON_REPORT.md`
- **Failure-Injection Evidence:** `evidence/failure_injection_results.json`
- **Advanced Extensions Evidence:** `evidence/advanced_extensions_results.json`
- **Query Outputs (JSON & CSV):** `reports/query_outputs/`

---

## Repository Layout

| Path | Purpose |
|---|---|
| `run_pipeline.py` | Single CLI entry point orchestrating all stages |
| `config/` | Pipeline config YAML + S3 lifecycle policy JSON |
| `contracts/` | Machine-readable YAML data contracts for all 6 sources |
| `security/policies/` | Least-privilege IAM roles, S3 bucket policy, KMS key policy & Lake Formation grants |
| `infra/terraform/` & `infra/cloudformation/` | Infrastructure as Code for AWS deployment |
| `aws/glue/` & `aws/step_functions/` | Production Glue PySpark script & Step Functions ASL |
| `monitoring/` | CloudWatch dashboard & alarm definitions |
| `sql/athena/` | DDL (`00_create_tables.sql`) + 8 Athena analytics & reconciliation queries |
| `src/metromart/` | Complete modular Python simulation engine |
| `tests/test_pipeline.py` | Automated `unittest` suite verifying invariants, scale, security & DR |
| `docs/` | Architecture, partitioning/cost, security, DR, scale-test plan & demo guide |

---

## Requirements Coverage

- **Mission A (S3 Data Lake):** Distinct `raw/`, `quarantine/`, `curated/`, `restricted/`, `athena-results/` zones; immutable versioned raw arrivals; SSE-KMS encryption; lifecycle policy; public-access block; ingestion ledger manifest.
- **Mission B (Batch & Streaming):** All 5 CSV sources + 4-shard Kinesis simulator preserving `event_time` & `ingestion_time`, late-event tagging, stable `event_id` replay deduplication, durable checkpoints, and quarantine routing.
- **Mission C (Glue / PySpark ETL):** Column alias mapping, UTC timestamp parsing, channel/status normalization, validation rules, `gross_amount` & `net_amount` enrichment, deterministic business-key dedup, partitioned Snappy Parquet, Glue Catalog registration & Athena queries.
- **Mission D (Incremental & Recovery):** Watermark state, zero double-count proof on batch replay, partial-failure crash recovery from ledger, late-event targeted partition backfill, and `pipeline_runs` audit log.
- **Mission E (Security & Governance):** Separate IAM roles (`Ingestion`, `Transform`, `Analytics`, `Ops`), live Explicit Deny proof, AES-256-GCM KMS encryption & rotation, masked/hashed customer `email` in curated zone with restricted PII isolation, zero hardcoded secrets scan.
- **Mission F (Analytics & Ops):** 8 SQL queries executed & exported, interactive HTML dashboard, operational metrics (`latency p50/p95`, `rejection rate %`, `successful-run %`).
- **Mandatory Failure-Injection Tests:** **6/6** implemented, executed, and evidenced (`evidence/failure_injection_results.json`).
- **Advanced Extensions:** **8/8** (A–H) implemented, executed, and evidenced (`evidence/advanced_extensions_results.json`).

---

## Team Role Mapping (Reference)

- **Member 1:** S3 lake layout, IAM, KMS & security governance (`s3_lake.py`, `security.py`, `security/policies/`)
- **Member 2:** Batch/stream ingestion, checkpointing & ledger (`data_generator.py`, `ingestion.py`, `ledger.py`)
- **Member 3:** Glue/PySpark transformations, contracts & Parquet (`contracts.py`, `transform.py`, `aws/glue/`)
- **Member 4:** Glue Catalog, Athena SQL, dashboard & CloudWatch (`catalog.py`, `analytics.py`, `monitoring.py`, `reporting.py`, `sql/athena/`)
- **Member 5:** Step Functions orchestration, failure tests, DR & IaC (`orchestrator.py`, `failure_tests.py`, `extensions.py`, `infra/`)
