# Hackathon Live Demonstration Guide (5-Minute Walkthrough)

1. **Show One-Command Execution**
   ```powershell
   python run_pipeline.py all
   ```
   Highlights: 25,000+ orders, 6,000+ stream events, encryption, ledger, 8 Athena SQL queries, 6/6 failure tests, 8/8 advanced extensions.

2. **Open Interactive Offline Dashboard**
   Open `reports/dashboard.html` in any browser:
   - Tab 1: Executive KPIs, Channel & City Net Sales, Top 10 Products.
   - Tab 2: Payment/Order Reconciliation (`UNPAID_ORDER`, `UNMATCHED_PAYMENT`, `AMOUNT_MISMATCH`) & Delivery Ageing.
   - Tab 3: Quarantine Reason Breakdown, CloudWatch Breach Alarms & 5-Min Stream Windows.
   - Tab 4: 6/6 Failure-Injection Tests, Extensions A–H & Athena Cost Optimisation Savings.

3. **Demonstrate Automated Test Suite**
   ```powershell
   python -m unittest discover -s tests -v
   ```
   Confirms zone separation, scale targets, PII masking, Explicit IAM Deny, 6/6 failure tests, 8/8 extensions, and zero hardcoded secrets.

4. **Highlight Key Engineering Evidence Files**
   - `evidence/failure_injection_results.json`
   - `evidence/advanced_extensions_results.json`
   - `evidence/dr_verification.json`
   - `evidence/secret_scan_report.json`
   - `state/ingestion_manifest.json` & `state/glue_catalog_export.json`
   - `aws/glue/metromart_etl_job.py`, `aws/step_functions/metromart_pipeline.asl.json`, `infra/terraform/main.tf`, `infra/cloudformation/metromart-datalake.yaml`
