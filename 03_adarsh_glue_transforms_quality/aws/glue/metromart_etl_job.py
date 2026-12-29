"""
Production AWS Glue 4.0 / PySpark ETL Job for MetroMart Serverless Data Lake.
Equivalent cloud implementation of src/metromart/transform.py.

Usage in AWS Glue:
  --JOB_NAME metromart-orders-curated-etl
  --SOURCE_BUCKET metromart-datalake-dev
  --INGEST_DATE 2026-12-20
  --CATALOG_DATABASE metromart_curated
  --KMS_KEY_ALIAS alias/metromart-datalake-key
"""

import sys
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "SOURCE_BUCKET", "INGEST_DATE", "CATALOG_DATABASE"],
)

sc = SparkContext()
glue_ctx = GlueContext(sc)
spark = glue_ctx.spark_session
job = Job(glue_ctx)
job.init(args["JOB_NAME"], args)

# Dynamic partition overwrite avoids full historical reloads for late-arriving data
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
spark.conf.set("spark.sql.parquet.compression.codec", "snappy")

bucket = args["SOURCE_BUCKET"]
ingest_date = args["INGEST_DATE"]
catalog_db = args["CATALOG_DATABASE"]

raw_path = f"s3://{bucket}/raw/source=orders/ingest_date={ingest_date}/"
quarantine_path = f"s3://{bucket}/quarantine/source=orders/ingest_date={ingest_date}/"
curated_path = f"s3://{bucket}/curated/orders/"

df_raw = spark.read.option("header", "true").option("mode", "PERMISSIVE").csv(raw_path)

# Canonicalize aliased columns
alias_map = {
    "qty": "quantity",
    "item_price": "unit_price",
    "ord_id": "order_id",
    "cust_id": "customer_id",
    "prod_id": "product_id",
}
for old_col, new_col in alias_map.items():
    if old_col in df_raw.columns and new_col not in df_raw.columns:
        df_raw = df_raw.withColumnRenamed(old_col, new_col)

# Standardize channels, statuses, and mixed timestamps -> UTC
channel_norm = (
    F.when(F.lower(F.trim("channel")).isin("web", "website", "online", "ecom"), "WEB")
    .when(F.lower(F.trim("channel")).isin("mobile", "app", "mobile_app", "mobile app", "ios", "android"), "MOBILE_APP")
    .when(F.lower(F.trim("channel")).isin("store", "pos", "retail", "physical store"), "STORE")
    .when(F.lower(F.trim("channel")).isin("partner", "delivery_partner", "marketplace"), "PARTNER")
    .otherwise(F.upper(F.trim("channel")))
)

status_norm = (
    F.when(F.lower(F.trim("order_status")).isin("placed", "new", "created"), "PLACED")
    .when(F.lower(F.trim("order_status")).isin("confirmed", "paid"), "CONFIRMED")
    .when(F.lower(F.trim("order_status")).isin("shipped", "dispatched", "in_transit"), "SHIPPED")
    .when(F.lower(F.trim("order_status")).isin("delivered", "completed", "complete"), "DELIVERED")
    .when(F.lower(F.trim("order_status")).isin("cancelled", "canceled"), "CANCELLED")
    .when(F.lower(F.trim("order_status")).isin("returned", "refunded"), "RETURNED")
    .otherwise(F.upper(F.trim("order_status")))
)

parsed_ts = F.coalesce(
    F.to_timestamp("order_timestamp", "yyyy-MM-dd'T'HH:mm:ss'Z'"),
    F.to_timestamp("order_timestamp", "yyyy-MM-dd HH:mm:ss"),
    F.to_timestamp("order_timestamp", "dd/MM/yyyy HH:mm"),
    F.to_timestamp("order_timestamp", "yyyy/MM/dd HH:mm:ss"),
)

df_std = (
    df_raw.withColumn("order_id", F.trim("order_id"))
    .withColumn("customer_id", F.trim("customer_id"))
    .withColumn("product_id", F.trim("product_id"))
    .withColumn("channel", channel_norm)
    .withColumn("order_status", status_norm)
    .withColumn("order_ts_utc", parsed_ts)
    .withColumn("quantity", F.col("quantity").cast("int"))
    .withColumn("unit_price", F.col("unit_price").cast("double"))
    .withColumn("discount", F.col("discount").cast("double"))
)

# Data Quality Validation
valid_channels = ["WEB", "MOBILE_APP", "STORE", "PARTNER"]
valid_statuses = ["PLACED", "CONFIRMED", "SHIPPED", "DELIVERED", "CANCELLED", "RETURNED"]

q_reason = (
    F.when(F.col("order_id").isNull() | (F.col("order_id") == ""), F.lit("MISSING_ORDER_ID"))
    .when(F.col("customer_id").isNull() | (F.col("customer_id") == ""), F.lit("MISSING_CUSTOMER_ID"))
    .when(F.col("order_ts_utc").isNull(), F.lit("INVALID_TIMESTAMP"))
    .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), F.lit("INVALID_NON_POSITIVE_QUANTITY"))
    .when(F.col("unit_price").isNull() | (F.col("unit_price") < 0), F.lit("NEGATIVE_UNIT_PRICE"))
    .when(F.col("discount").isNull() | (F.col("discount") < 0), F.lit("NEGATIVE_DISCOUNT"))
    .when(F.col("discount") > (F.col("quantity") * F.col("unit_price") + 0.01), F.lit("DISCOUNT_EXCEEDS_GROSS"))
    .when(~F.col("channel").isin(valid_channels), F.lit("INVALID_CHANNEL"))
    .when(~F.col("order_status").isin(valid_statuses), F.lit("INVALID_ORDER_STATUS"))
    .otherwise(F.lit(None))
)

df_flagged = df_std.withColumn("quarantine_code", q_reason)
df_bad = df_flagged.filter(F.col("quarantine_code").isNotNull())
df_good = df_flagged.filter(F.col("quarantine_code").isNull()).drop("quarantine_code")

# Quarantine rejected rows with reason
if df_bad.limit(1).count() > 0:
    df_bad.write.mode("append").json(quarantine_path)

# Enrich monetary fields & partition column
df_enriched = (
    df_good.withColumn("gross_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
    .withColumn("net_amount", F.round(F.col("gross_amount") - F.col("discount"), 2))
    .withColumn("order_date", F.date_format("order_ts_utc", "yyyy-MM-dd"))
    .withColumn(
        "status_rank",
        F.when(F.col("order_status") == "CANCELLED", 6)
        .when(F.col("order_status") == "RETURNED", 5)
        .when(F.col("order_status") == "DELIVERED", 4)
        .when(F.col("order_status") == "SHIPPED", 3)
        .when(F.col("order_status") == "CONFIRMED", 2)
        .otherwise(1),
    )
)

# Deterministic deduplication by business key order_id
win = Window.partitionBy("order_id").orderBy(
    F.col("order_ts_utc").desc(),
    F.col("status_rank").desc(),
    F.col("net_amount").desc(),
)
df_dedup = (
    df_enriched.withColumn("_rn", F.row_number().over(win))
    .filter(F.col("_rn") == 1)
    .drop("_rn", "status_rank")
)

# Write partitioned Snappy Parquet & update Glue Catalog
(
    df_dedup.write.mode("overwrite")
    .partitionBy("order_date")
    .format("parquet")
    .option("compression", "snappy")
    .save(curated_path)
)

spark.sql(f"MSCK REPAIR TABLE {catalog_db}.orders")
job.commit()
