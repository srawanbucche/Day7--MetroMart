# CareBridge – Enterprise Azure Lakehouse, Incremental Integration & Historical Analytics Platform

> **Important Distinction (Local Simulation vs. Live Azure Deployment):**  
> This workspace executes a **100% functional local simulation** using real ACID **Delta Lake** tables (`_delta_log/` via `deltalake` delta-rs), **PySpark 4.3 + Delta Lake 4.5** session support, **DuckDB** analytical SQL serving, **Streamlit + Plotly** executive dashboarding, and local **RBAC/ACL + PII masking** enforcement.  
> Equivalent production **Azure deployment blueprints** (ADF pipelines/linked services/datasets, Databricks PySpark notebook, ADLS Gen2 container/ACL spec, Azure SQL DDL, Key Vault secret inventory, and Bicep IaC) live under [`azure/`](azure/). **No live Azure resources have been deployed from this environment.**

---

## 1. Business Problem & Objectives

CareBridge operates 12 clinics and diagnostic centres across 7 Indian cities. Operational SQL databases, CSV clinic portals, and partner APIs produce inconsistent column names/casing, duplicate registrations, late billing corrections, schema drift, out-of-order CDC streams, and sensitive PII fields (`full_name`, `date_of_birth`).

This platform delivers:
- **Deterministic synthetic healthcare datasets** (44,910+ source records across 7 datasets).
- **Metadata-driven ingestion** driven by [`config/source_config.json`](config/source_config.json) with SHA-256 checksums, ledger tracking, bounded retries, and atomic commit-after-write watermarks.
- **Medallion Delta Lake architecture** (`landing → bronze → silver → gold → quarantine`).
- **ACID Delta `MERGE` upserts, Time Travel & compaction (`OPTIMIZE`).**
- **Deterministic CDC (`INSERT`, `UPDATE`, soft-`DELETE` tombstones)** with duplicate and out-of-order `source_sequence` protection.
- **SCD Type 2 historical dimensions** (`patient_history`, `clinic_history`) with point-in-time SQL lookups and strict single-active-row invariant.
- **Reusable Data Quality & Reconciliation Gate** that **blocks Gold publication** if any critical financial or count check fails.
- **8 standalone analytical SQL queries** executed against DuckDB (`data/gold/carebridge.duckdb`).
- **Least-privilege RBAC/ACL simulator & PII masking** (`INGESTION_ROLE`, `TRANSFORMATION_ROLE`, `ANALYTICS_ROLE`).
- **All 6 mandatory failure-injection scenarios** (+ quality-gate & RBAC tests) with automated JSON/Markdown evidence reports.
- **Interactive 9-section Streamlit Control Center** (`app/dashboard.py`).

---

## 2. System Architecture Diagram

```mermaid
flowchart TD
    subgraph SOURCES["SOURCE SYSTEMS (100% Synthetic)"]
        S1["Patient DB (CSV)"]
        S2["Appointment DB (CSV)"]
        S3["Visit DB (CSV)"]
        S4["Billing DB (CSV)"]
        S5["Payment DB (CSV)"]
        S6["Clinic Master (CSV)"]
        S7["CDC Stream (JSON)"]
    end

    subgraph INGEST["INGESTION LAYER (ADF Blueprint / Local Python Engine)"]
        CFG["source_config.json & Schemas"]
        ADF["Parameterized Ingestion + Bounded Retries"]
        WM["Atomic Watermark Manager (Commit-After-Write)"]
        LED["Ingestion Ledger + SHA-256 Checksums"]
    end

    subgraph ADLS["ADLS GEN2 LAKEHOUSE ZONES (Local Delta Lake Simulation)"]
        LND["LANDING ZONE"]
        BRZ["BRONZE ZONE (Raw + Lineage Metadata)"]
        SLV["SILVER ZONE (Clean, Dedup, MERGE, SCD2)"]
        GLD["GOLD ZONE (Business KPIs, Zero-PII)"]
        QRN["QUARANTINE ZONE (Rejected + Reasons)"]
    end

    subgraph PROC["PROCESSING LAYER (Databricks Blueprint / PySpark + Delta Lake)"]
        DQ["Schema Drift & Data Quality Engine"]
        CDC["CDC Sequence Manager & Processor"]
        SCD["SCD Type 2 Engine (Effective Dates + Tombstones)"]
        GATE["Reconciliation Gate (Blocks Gold on Failure)"]
    end

    subgraph SERVE["SERVING & VISUALIZATION"]
        SQL["Azure SQL Blueprint / DuckDB (8 SQL Queries)"]
        UI["Streamlit Control Center + Plotly (Sections A-I)"]
    end

    subgraph GOV["CROSS-CUTTING GOVERNANCE & OBSERVABILITY"]
        SEC["Entra ID / RBAC / ACL / PII Masking / Audit Log"]
        KV["Azure Key Vault Blueprint (Secrets Design)"]
        MON["Structured JSONL Logs, Metrics & Alerts"]
    end

    SOURCES --> ADF
    CFG --> ADF
    ADF --> LND
    LND --> BRZ
    ADF --> WM
    ADF --> LED
    BRZ --> DQ
    DQ -->|Invalid| QRN
    DQ -->|Valid| SLV
    BRZ --> CDC
    CDC --> SCD
    SCD --> SLV
    SLV --> GATE
    GATE -->|PASS| GLD
    GATE -.->|FAIL: Block| MON
    GLD --> SQL
    SQL --> UI
    SEC -.-> ADLS
    SEC -.-> SQL
    SEC -.-> UI
    KV -.-> INGEST
    MON -.-> PROC
```

---

## 3. Dataset Inventory (Generated Deterministically, Seed = 42)

| Source | Format | Load Type | Watermark Column | Generated Rows | Notes |
| --- | --- | --- | --- | ---: | --- |
| `clinics` | CSV | `full` | — | 12 | 12 clinics across 7 cities (4 regions) |
| `patients` | CSV | `incremental` | `updated_at` | 4,548 | Includes duplicates, null PK, bad TS, future DOB |
| `appointments` | CSV | `incremental` | `updated_at` | 16,885 | Mixed clinic casing/status synonyms, late arrivals, orphan FKs |
| `visits` | CSV | `full` | `visit_datetime` | 11,313 | Encounter records linked to completed appointments |
| `billing` | CSV | `incremental` | `updated_at` | 6,293 | Includes late adjustments, negative bills, `BILL-000001` (1000→800) |
| `payments` | CSV | `incremental` | `payment_datetime` | 5,598 | Paid, Partial, Overpaid, Unpaid, Failed, negative anomaly |
| `cdc_changes` | JSON | `incremental` | `event_timestamp` | 261 | `INSERT`, `UPDATE`, soft-`DELETE`, duplicates, out-of-order seqs |

---

## 4. Verified Results Summary

### End-to-End Pipeline Run
- **Total rows ingested (Landing → Bronze):** `44,910` (plus `1` incremental late billing correction `BILL-000001`)
- **Silver valid records promoted:** `43,934` | **Quarantined:** `15`
- **CDC & SCD Type 2 (`patient_history`):** `4,526` unique patients, `4,731` total versions, `205` expired historical rows, `16` soft-deleted tombstones, **`0` invariant violations**
- **Point-in-time proof (`PAT-00001`, Query 7):**
  - `2024-05-01`: **Mumbai** (v1, `current_flag = False`)
  - `2024-08-01`: **Bengaluru** (v2, `current_flag = False`)
  - `2025-03-01`: **Hyderabad** (v3, `current_flag = True`)
- **Late billing correction proof (`BILL-000001`):**
  - Delta Time Travel `v0`: `net_amount = 1000.00`
  - Latest after Delta `MERGE`: `net_amount = 800.00` (NOT 1800!), `total_paid = 1000.00`, `balance_due = -200.00` → classified **`Overpaid`**
- **Gold KPI Lineage (`total_net_revenue`):** `lineage_consistent = true` (`reports/lineage/kpi_lineage_trace.json`)
- **RBAC Security Suite:** **9/9 PASS** (unauthorized Bronze/PII/write attempts explicitly denied and audit-logged)

### Failure-Injection Test Suite (`reports/failure_tests/failure_test_report.md`)
- **8/8 pytest tests PASSED** in `0.96s` and **7/7 automated evidence scenarios PASS**:
  - `TEST-1` Watermark Failure & Rollback Recovery — **PASS**
  - `TEST-2` Duplicate CDC Delivery Protection — **PASS**
  - `TEST-3` Out-of-Order CDC Update Protection — **PASS**
  - `TEST-4` Schema Drift Detection & Alias Compatibility — **PASS**
  - `TEST-5` Partial Pipeline Failure & Idempotent Restart — **PASS**
  - `TEST-6` Financial Mismatch & Late Billing Correction (1000→800, Time Travel v0 preserved) — **PASS**
  - `TEST-7` Reconciliation Gate Blocks Gold Publication on Variance — **PASS**

---

## 5. Quick Start (Local Simulation)

```bash
# 1. Create virtualenv and install dependencies
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt

# 2. Generate synthetic data & execute full pipeline (+ incremental billing correction)
.venv/bin/python scripts/run_pipeline.py --regenerate --with-correction

# 3. Run all 6 failure-injection tests + quality-gate + RBAC tests & generate reports
.venv/bin/python scripts/run_tests.py

# 4. Launch the interactive Streamlit Executive Dashboard
.venv/bin/streamlit run app/dashboard.py
```

---

## 6. Service Mapping: Simulated vs. Azure Blueprint

| Capability | Local Simulation (Executed Here) | Azure Production Blueprint (`azure/`) |
| --- | --- | --- |
| Lakehouse Storage | Local `data/{landing,bronze,silver,gold,quarantine}/` | ADLS Gen2 (`azure/adls/container_layout.json`, `main.bicep`) |
| Ingestion & Watermarks | `ingestion/*.py` + `source_config.json` | Azure Data Factory (`azure/adf/*.json`) |
| ETL & Delta Lake | `deltalake` (delta-rs) + PySpark session factory | Azure Databricks (`azure/databricks/carebridge_pyspark_delta_job.py`) |
| Analytical SQL Serving | DuckDB (`data/gold/carebridge.duckdb`) | Azure SQL Database / Databricks SQL (`azure/sql/control_schema.sql`) |
| Security & Secrets | `security/masking.py` + `audit_log.jsonl` | Entra ID, RBAC, ADLS ACLs, Unity Catalog, Key Vault (`azure/keyvault/`) |
| Monitoring & Alerts | `monitoring/*.py` JSONL logs/metrics/alerts | Azure Monitor + Log Analytics (`azure/infrastructure/main.bicep`) |

---

## 7. Team Collaboration Plan (4-Member Hackathon Split)

See [`docs/team_collaboration.md`](docs/team_collaboration.md) for branch strategy, module ownership, and integration workflow.
