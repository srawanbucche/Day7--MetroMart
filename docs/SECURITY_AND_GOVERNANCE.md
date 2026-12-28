# Security, Privacy & Governance Model

## Separation of Duties (IAM Least Privilege)

| IAM Role | Allowed Actions | Explicitly Denied |
|---|---|---|
| `MetroMartIngestionRole` | Write immutable `raw/`, write `quarantine/`, consume Kinesis, `kms:Encrypt` / `kms:GenerateDataKey` | Write/delete `curated/` or `restricted/` |
| `MetroMartTransformRole` | Read `raw/`, write `curated/` / `quarantine/` / `restricted/`, update Glue Catalog, `kms:Encrypt` / `kms:Decrypt` | Mutate/delete `raw/` |
| `MetroMartAnalyticsRole` | Read-only `curated/`, run Athena queries to `athena-results/`, read Glue Catalog, `kms:Decrypt` via S3 | **Any** write/delete anywhere; **any** read of `raw/`, `quarantine/`, or `restricted/` |
| `MetroMartOpsRole` | Read `quarantine/` audit summaries, CloudWatch metrics/alarms, trigger Step Functions retries | **Any** access to `restricted/customer_pii/` |

## Sensitive Data Handling (Synthetic PII)
- The synthetic `email` field in `customer_master.csv` is treated as sensitive PII:
  - **Excluded completely** from `curated/customers/` Parquet schema (verified by automated test!).
  - Replaced with `email_masked` (`s***r@example.com`) and deterministic salted SHA-256 `email_hash` for privacy-preserving joins.
  - Original mapping stored strictly inside encrypted `restricted/customer_pii/`, denied to both `MetroMartAnalyticsRole` and `MetroMartOpsRole`.

## KMS Key Ownership & Rotation
- Separate **Key Administrators** (`MetroMartSecurityAdminRole`) from **Key Users** (`Ingestion`, `Transform`, `Analytics`).
- Annual automatic rotation (`rotation_period_days: 365`) enabled in both Terraform/CloudFormation and `LocalKMS`.
- Old key versions remain enabled for decrypting historical data; live rotation + backward decryption is verified in `evidence/dr_verification.json`.

## Glue Catalog & Athena Controls
- Lake Formation column-level grants (`security/policies/lake_formation_permissions.json`) restrict `email` even if accidentally added.
- Athena workgroup `metromart-analytics` enforces:
  - `EnforceWorkGroupConfiguration: true`
  - `BytesScannedCutoffPerQuery: 10 GB` (prevents runaway scan bills)
  - Encrypted query result output to `s3://metromart-datalake-dev/athena-results/`

## Risk Register & Mitigations

| Risk | Impact | Mitigation Implemented |
|---|---|---|
| Public S3 bucket exposure | Full data breach & compliance penalty | All 4 S3 Public Access Block flags `true`; bucket policy denies insecure HTTP |
| Excessive IAM permissions | Accidental raw overwrite / lateral movement | Role separation + explicit `Deny` statements on `raw/` and `restricted/` |
| Accidental PII publication | Exposure of customer email to analysts | Schema-level exclusion + masked/hashed tokens + automated CI assertion |
| Unencrypted data at rest | Exposure from stolen backups/objects | SSE-KMS enforced by bucket policy `DenyUnencryptedUploads` |
| Hardcoded AWS credentials | Account takeover via Git leak | IAM roles only + automated regex secret scanner (`secret_scan_report.json`) |
