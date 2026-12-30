# Architecture Overview — MetroMart Serverless Data Lake

```mermaid
flowchart LR
    subgraph Sources["Synthetic Data Sources"]
        CSV["5 Batch CSV Files\n(Orders, Payments, Inventory,\nDelivery, Customers)"]
        STR["NDJSON Event Stream\n(6,000+ Order/Payment Events)"]
    end

    subgraph Ingest["Ingestion Layer (MetroMartIngestionRole)"]
        BI["Batch Ingestor\n(SHA-256 Dedup)"]
        KIN["Kinesis Simulator\n(4 Shards + Checkpoints)"]
    end

    subgraph S3["Amazon S3 Lake (SSE-KMS + Versioning + Public Access Block)"]
        RAW["raw/\nsource=.../ingest_date=..."]
        QUAR["quarantine/\nReason-Coded Rejects"]
        CUR["curated/\nSnappy Partitioned Parquet"]
        PII["restricted/customer_pii/\nEncrypted PII Only"]
    end

    subgraph Compute["Processing & Governance (MetroMartTransformRole)"]
        GLUE["Glue / PySpark ETL\nContracts · Quality Gates\nDedup · Enrichment"]
        CAT["Glue Data Catalog\nSchemas & Partitions"]
        LEDGER["Ingestion Ledger &\nWatermark Store"]
    end

    subgraph Consume["Analytics & Ops"]
        ATH["Athena SQL Engine\n(MetroMartAnalyticsRole\nRead-Only Curated)"]
        CW["CloudWatch Metrics\n& Alarms"]
        DASH["Offline HTML Dashboard\n& Hackathon Report"]
    end

    CSV --> BI --> RAW
    STR --> KIN --> RAW
    KIN --> QUAR
    BI --> LEDGER
    KIN --> LEDGER
    RAW --> GLUE
    GLUE --> CUR
    GLUE --> QUAR
    GLUE --> PII
    GLUE --> CAT
    GLUE --> LEDGER
    CUR --> ATH
    CAT --> ATH
    ATH --> DASH
    LEDGER --> CW --> DASH
```

## Key Design Decisions & Assumptions

1. **Immutability of `raw/`:** Every source delivery is appended with a unique `run_id` and version ID; checksums are recorded in the ingestion ledger. Exact file duplicates are tagged `DUPLICATE_SKIPPED` so downstream totals are never double-counted.
2. **Monetary Enrichment:** `gross_amount = round(quantity * unit_price, 2)` and `net_amount = round(gross_amount - discount, 2)`. Records where `discount > gross_amount + 0.01`, `quantity <= 0`, or `unit_price < 0` are quarantined.
3. **Deterministic Deduplication:** When multiple rows share a business key (e.g., `order_id`), the winning record is selected by: latest UTC `order_timestamp` → highest `status_rank` (`CANCELLED` > `RETURNED` > `DELIVERED` > `SHIPPED` > `CONFIRMED` > `PLACED`) → highest `net_amount` → ascending `product_id`.
4. **Local Simulation vs AWS Cloud:** The local engine mirrors every AWS service interface cleanly so evaluators can execute everything offline without credentials, while `infra/`, `aws/`, `security/policies/`, `monitoring/`, and `sql/athena/` contain deployable AWS artifacts.
