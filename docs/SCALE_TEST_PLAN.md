# Scale-Test Plan (Beyond Local Prototype)

The local prototype executes at full target hackathon scale (**25,000+ orders**, **24,000+ payments**, **6,000+ inventory events**, **18,000+ delivery events**, **2,500 customers**, **6,000+ stream events** = **~80,000+ total records**).

## Scaling to Production Retail Volumes (10M – 100M+ rows/day)

| Scale Tier | Daily Orders | Local / Cloud Engine | Sizing & Architecture Changes |
|---|---|---|---|
| **Tier 1 (Current)** | 25K | Local Python + PyArrow + SQLite | Single workstation; ~10s end-to-end |
| **Tier 2 (Pilot)** | 1M | AWS Glue 4.0 (G.1X, 4 DPUs) | DynamoDB ledger, Kinesis 4 shards, S3 partitioned Parquet |
| **Tier 3 (Enterprise)** | 50M | AWS Glue / EMR Serverless + Iceberg | Auto-scaling Spark, Kinesis On-Demand (or MSK), Iceberg ACID merge-on-read, compaction job every 6h |

## Load & Benchmark Tests to Run in AWS
1. **Kinesis Burst Test:** Drive 5,000 events/sec via `kinesis:PutRecords` for 15 minutes; verify shard IteratorAge < 5s and zero dropped records.
2. **Glue Skew Test:** Simulate 80% orders in top 2 cities; enable Spark Adaptive Query Execution (`spark.sql.adaptive.skewJoin.enabled=true`).
3. **Athena Concurrency Test:** Run 25 concurrent analytical queries via `metromart-analytics` workgroup; confirm median query time < 4s and zero bytes-scanned cutoff breaches.
4. **Compaction Efficiency Test:** Generate 1,000 small 200 KB Parquet files in one partition; execute compaction and validate >= 4x query speedup.
