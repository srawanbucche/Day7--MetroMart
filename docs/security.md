# Security, Privacy & Governance Summary

> **Training Project Disclaimer:** This project uses exclusively synthetic data and local simulation. It does not claim production healthcare compliance certification.

- **Least-Privilege Roles**: `INGESTION_ROLE`, `TRANSFORMATION_ROLE`, `ANALYTICS_ROLE` (see `security/roles.md`, `security/rbac_design.md`, `security/acl_design.md`).
- **Protected PII Fields**: `full_name` (SHA-256 prefix tokenized) and `date_of_birth` (generalized to `YYYY-XX-XX`) for non-privileged roles; excluded from Gold analytical tables.
- **Audit Trail**: Every RBAC/ACL evaluation logs to `data/metadata/audit_log.jsonl`.
- **Secrets Hygiene**: `.env` is gitignored; `.env.example` holds placeholder names only; Azure Key Vault blueprint (`azure/keyvault/secrets_design.json`) uses Managed Identity.
