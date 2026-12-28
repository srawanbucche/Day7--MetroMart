# Partitioning Strategy & Cost Optimisation

## Dataset Partition Keys & Trade-Offs

| Dataset | Partition Key | Approx. Partitions/Month | Rationale & Pruning Benefit |
|---|---|---|---|
| `orders` | `order_date=YYYY-MM-DD` | ~30 | Matches daily sales reporting and reconciliation queries; avoids small-file overhead of hourly partitions. |
| `payments` | `payment_date=YYYY-MM-DD` | ~30 | Aligns directly with daily order/payment joins. |
| `inventory_events` | `event_date=YYYY-MM-DD` | ~30 | Enables rolling stock movement & low-stock checks without scanning history. |
| `delivery_events` | `event_date=YYYY-MM-DD` | ~30 | Supports 72h delivery SLA ageing queries cleanly. |
| `customers` | `city=<city>` | 10 (low cardinality) | Slow-changing dimension; city-level queries prune ~90% of data without partition explosion. |
| `stream_events` | `event_date=YYYY-MM-DD` | 1–30 | Keeps 5-min event-time windowing and late-event partition merges isolated. |

### Why NOT Partition by `channel` or `order_hour`?
- Partitioning `orders` by `order_date/order_hour/channel` creates `30 × 24 × 4 = 2,880` partitions/month — causing excessive Athena `GetPartitions` metadata latency and sub-KB Parquet files that inflate S3 GET requests and slow Presto/Trino splits.
- Instead, keep `order_date` as the single Hive partition key and rely on **Snappy Parquet columnar projection + row-group min/max statistics** for `channel` and `product_id` filtering.

## Small-File Mitigation (Compaction)
- Each partition merge atomically writes **1 compacted Snappy Parquet file** (`part-00000.parquet`) in this prototype.
- In production AWS, run a scheduled Glue compaction job targeting **128 MB–512 MB** Parquet files per partition (or adopt **Apache Iceberg** with `rewriteDataFiles`).
- Live benchmark numbers are generated automatically in `evidence/advanced_extensions_results.json` under `F_small_file_compaction` and `C_cost_optimisation`.

## Lifecycle Cost Tiering (`config/lifecycle_policy.json`)
- `raw/`: Standard → Standard-IA (30d) → Glacier IR (90d) → Deep Archive (365d)
- `quarantine/`: Standard → Standard-IA (30d) → Expire (90d)
- `curated/`: Standard → Intelligent-Tiering (180d)
- `athena-results/`: Expire (14d)
