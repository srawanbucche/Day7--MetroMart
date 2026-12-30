# Team Collaboration & Git Branch Strategy (4-Member Team)

## Ownership Matrix
| Member | Focus Area | Primary Folders |
| --- | --- | --- |
| **Student 1** | ADLS Gen2 zones, Security, RBAC/ACL & Governance | `security/`, `azure/adls/`, `azure/keyvault/`, `config/schemas/` |
| **Student 2** | ADF metadata-driven ingestion, watermarks & ledger | `ingestion/`, `azure/adf/`, `config/source_config.json` |
| **Student 3** | Databricks, PySpark, Delta Lake, CDC & SCD Type 2 | `processing/`, `cdc/`, `dimensions/`, `azure/databricks/` |
| **Student 4** | Azure SQL/DuckDB analytics, Dashboard, Monitoring & Tests | `analytics/`, `app/`, `monitoring/`, `tests/`, `orchestration/` |

## Branch Strategy
- `main`: Protected integration branch (PRs require passing `scripts/run_tests.py`).
- `develop`: Daily integration branch.
- `feat/s1-storage-security`, `feat/s2-adf-ingestion`, `feat/s3-delta-cdc-scd2`, `feat/s4-analytics-dashboard`.

## Integration Checklist
1. Pull latest `develop` and activate `.venv`.
2. Run `.venv/bin/python scripts/run_pipeline.py --regenerate --with-correction`.
3. Run `.venv/bin/python scripts/run_tests.py` — verify `8/8 PASSED`.
4. Launch `.venv/bin/streamlit run app/dashboard.py` and verify all 9 sections load cleanly.
