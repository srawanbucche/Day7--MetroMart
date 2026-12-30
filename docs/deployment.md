# Azure Deployment Guide (Dev / Test / Prod)

> **Status:** Blueprint only — NOT deployed to live Azure during local execution.

## Prerequisites
- Azure CLI (`az login`)
- Contributor / User Access Admin permissions on target Resource Group

## Provision Infrastructure (Bicep)
```bash
az group create --name rg-carebridge-dev --location centralindia
az deployment group create \
  --resource-group rg-carebridge-dev \
  --template-file azure/infrastructure/main.bicep \
  --parameters environment=dev suffix=001
```

## Post-Deployment Steps
1. Upload `config/source_config.json` to ADLS Gen2 container `carebridge-lakehouse/metadata/`.
2. Assign Entra ID groups (`grp-cb-adf-ingestion`, `grp-cb-databricks-etl`, `grp-cb-analytics-readonly`) per `security/rbac_design.md`.
3. Import `azure/adf/linked_services.json`, `datasets.json`, and `pl_metadata_driven_ingestion.json` into Azure Data Factory.
4. Execute `azure/sql/control_schema.sql` against Azure SQL Database using Entra ID authentication.
5. Import `azure/databricks/carebridge_pyspark_delta_job.py` into Azure Databricks and attach a Unity Catalog enabled cluster.
6. Configure Azure Monitor Action Groups pointing to your operations team webhook.
