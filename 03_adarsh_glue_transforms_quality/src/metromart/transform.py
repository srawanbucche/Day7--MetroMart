"""Glue/PySpark-equivalent ETL Engine: standardize, validate, enrich, deduplicate, write partitioned Snappy Parquet."""

from __future__ import annotations

import io
import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from metromart.catalog import GlueDataCatalog
from metromart.contracts import ContractRegistry
from metromart.ledger import IngestionLedger
from metromart.s3_lake import LocalS3Lake
from metromart.security import hash_pii, mask_email


ORDER_STATUS_RANK = {
    "PLACED": 1,
    "CONFIRMED": 2,
    "SHIPPED": 3,
    "DELIVERED": 4,
    "RETURNED": 5,
    "CANCELLED": 6,
}

PAYMENT_STATUS_RANK = {
    "PENDING": 1,
    "FAILED": 2,
    "CAPTURED": 3,
    "REFUNDED": 4,
}


def parse_flexible_timestamp(series: pd.Series) -> pd.Series:
    """Parse mixed retail timestamp formats into timezone-aware UTC pandas datetimes."""
    s = series.astype(str).str.strip()
    out = pd.Series(pd.NaT, index=series.index, dtype="datetime64[ns, UTC]")
    formats = [
        "%Y-%m-%dT%H:%M:%SZ",
        "%Y-%m-%dT%H:%M:%S.%fZ",
        "%Y-%m-%d %H:%M:%S",
        "%d/%m/%Y %H:%M",
        "%d/%m/%Y %H:%M:%S",
        "%Y/%m/%d %H:%M:%S",
        "%Y-%m-%d",
    ]
    for fmt in formats:
        mask = out.isna() & s.ne("") & s.str.lower().ne("nan") & s.str.lower().ne("none")
        if not mask.any():
            break
        parsed = pd.to_datetime(s[mask], format=fmt, errors="coerce", utc=True)
        out.loc[mask] = parsed
    # Final fallback for ISO strings with offsets (suppresses pandas dateutil fallback warning on bad rows)
    mask = out.isna() & s.ne("") & s.str.lower().ne("nan") & s.str.lower().ne("none")
    if mask.any():
        import warnings
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", UserWarning)
            out.loc[mask] = pd.to_datetime(s[mask], errors="coerce", utc=True)
    return out


class MetroMartTransformer:
    """Transforms raw immutable deliveries into governed, partitioned Snappy-compressed Parquet."""

    def __init__(
        self,
        lake: LocalS3Lake,
        ledger: IngestionLedger,
        catalog: GlueDataCatalog,
        contracts: ContractRegistry,
        *,
        pii_salt: str = "metromart-synthetic-salt-do-not-use-in-prod",
        role: str = "MetroMartTransformRole",
        parquet_compression: str = "snappy",
    ):
        self.lake = lake
        self.ledger = ledger
        self.catalog = catalog
        self.contracts = contracts
        self.pii_salt = pii_salt
        self.role = role
        self.compression = parquet_compression

    def _read_csv_from_raw(self, raw_key: str) -> pd.DataFrame:
        data = self.lake.get_object(raw_key, role=self.role)
        return pd.read_csv(io.BytesIO(data), dtype=str, keep_default_na=False)

    def _write_quarantine(self, source: str, df_bad: pd.DataFrame, run_id: str, ingest_date: str) -> str | None:
        if df_bad.empty:
            return None
        key = f"quarantine/source={source}/ingest_date={ingest_date}/run_id={run_id}_rejected.jsonl"
        lines = df_bad.to_dict(orient="records")
        payload = "\n".join(json.dumps(r, default=str) for r in lines).encode("utf-8")
        self.lake.put_object(key, payload, role=self.role, content_type="application/x-ndjson", encrypt=True)
        return key

    def _merge_and_write_partitioned_parquet(
        self,
        table_name: str,
        df_new: pd.DataFrame,
        partition_col: str,
        dedup_keys: list[str],
        sort_cols: list[str],
        *,
        sort_ascending: list[bool] | None = None,
        classification: str = "internal",
        overwrite_table: bool = False,
        target_partitions: set[str] | None = None,
    ) -> dict[str, Any]:
        """Idempotently merge new records into impacted Hive partitions (no full historical reload!)."""
        if df_new.empty:
            return {"table": table_name, "row_count": 0, "size_bytes": 0, "file_count": 0, "partitions_updated": []}

        # Determine which partitions are touched by incoming records
        df_new = df_new.copy()
        df_new[partition_col] = df_new[partition_col].astype(str)
        impacted = sorted(target_partitions) if target_partitions else sorted(df_new[partition_col].unique().tolist())

        table_root = self.lake.curated_dir / table_name
        if overwrite_table and table_root.exists():
            for f in table_root.rglob("*"):
                if f.is_file():
                    f.unlink()

        partitions_meta: list[dict[str, Any]] = []
        total_rows = 0
        total_bytes = 0
        total_files = 0
        updated_parts: list[str] = []

        for pval in impacted:
            part_df = df_new[df_new[partition_col] == pval].copy()
            safe_pval = re.sub(r"[^A-Za-z0-9._-]", "_", pval)
            part_dir = table_root / f"{partition_col}={safe_pval}"
            part_rel_prefix = f"curated/{table_name}/{partition_col}={safe_pval}"

            # Load existing partition data if merging incrementally
            existing_dfs = []
            if not overwrite_table and part_dir.exists():
                for pf in part_dir.glob("*.parquet"):
                    existing_dfs.append(pq.read_table(pf).to_pandas())

            combined = pd.concat(existing_dfs + [part_df], ignore_index=True) if existing_dfs else part_df
            # Deterministic winner rule
            asc = sort_ascending if sort_ascending is not None else [False] * len(sort_cols)
            combined = combined.sort_values(by=sort_cols, ascending=asc, kind="mergesort")
            combined = combined.drop_duplicates(subset=dedup_keys, keep="first")

            # Clean old parquet files in this impacted partition before atomic write
            if part_dir.exists():
                for old_f in part_dir.glob("*"):
                    if old_f.is_file():
                        old_f.unlink()

            # Write single compacted Snappy Parquet file for this partition
            out_table = pa.Table.from_pandas(combined, preserve_index=False)
            buf = io.BytesIO()
            pq.write_table(out_table, buf, compression=self.compression)
            pq_bytes = buf.getvalue()
            obj_key = f"{part_rel_prefix}/part-00000.parquet"
            self.lake.put_plaintext_parquet(obj_key, pq_bytes, role=self.role)
            updated_parts.append(pval)

        # Gather exact stats across ALL partitions on disk for Glue Data Catalog
        if table_root.exists():
            for pdir in sorted(p for p in table_root.iterdir() if p.is_dir() and "=" in p.name):
                pkey, pval = pdir.name.split("=", 1)
                pfiles = sorted(pdir.glob("*.parquet"))
                if not pfiles:
                    continue
                prows = sum(pq.read_metadata(f).num_rows for f in pfiles)
                pbytes = sum(f.stat().st_size for f in pfiles)
                total_rows += prows
                total_bytes += pbytes
                total_files += len(pfiles)
                partitions_meta.append({
                    "partition_key": pkey,
                    "partition_value": pval,
                    "location_uri": f"s3://{self.lake.bucket_name}/curated/{table_name}/{pdir.name}/",
                    "row_count": prows,
                    "size_bytes": pbytes,
                })

        sample_schema = pq.read_schema(next(table_root.rglob("*.parquet")))
        columns = [{"name": field.name, "type": str(field.type)} for field in sample_schema]

        self.catalog.register_table(
            table_name=table_name,
            location_uri=f"s3://{self.lake.bucket_name}/curated/{table_name}/",
            columns=columns,
            partition_keys=[partition_col],
            row_count=total_rows,
            size_bytes=total_bytes,
            file_count=total_files,
            file_format="PARQUET",
            compression=self.compression.upper(),
            classification=classification,
            partitions=partitions_meta,
        )

        return {
            "table": table_name,
            "row_count": total_rows,
            "size_bytes": total_bytes,
            "file_count": total_files,
            "partition_count": len(partitions_meta),
            "partitions_updated": updated_parts,
        }

    def transform_orders(self, raw_key: str, *, run_id: str, ingest_date: str, overwrite: bool = False) -> dict[str, Any]:
        contract = self.contracts.get("orders")
        df_raw = self._read_csv_from_raw(raw_key)
        input_count = len(df_raw)

        col_check = self.contracts.check_and_map_columns("orders", list(df_raw.columns))
        if not col_check["compatible"]:
            q_df = df_raw.copy()
            q_df["quarantine_code"] = "SCHEMA_DRIFT_BREAKING"
            q_df["quarantine_reason"] = f"Missing required columns: {col_check['missing_required']}"
            q_key = self._write_quarantine("orders", q_df, run_id, ingest_date)
            return {
                "source": "orders",
                "status": "QUARANTINED_SCHEMA_DRIFT",
                "schema_check": col_check,
                "quarantine_key": q_key,
                "input_count": input_count,
                "accepted_count": 0,
                "rejected_count": input_count,
                "duplicate_count": 0,
                "late_event_count": 0,
            }

        df = df_raw.rename(columns=col_check["rename_map"]).copy()
        df["order_id"] = df["order_id"].astype(str).str.strip()
        df["customer_id"] = df["customer_id"].astype(str).str.strip()
        df["product_id"] = df["product_id"].astype(str).str.strip()
        df["channel"] = df["channel"].astype(str).str.strip().str.lower().map(contract["channel_normalization"]).fillna(df["channel"].astype(str).str.strip().str.upper())
        df["order_status"] = df["order_status"].astype(str).str.strip().str.lower().map(contract["status_normalization"]).fillna(df["order_status"].astype(str).str.strip().str.upper())
        df["order_ts_utc"] = parse_flexible_timestamp(df["order_timestamp"])
        df["quantity_num"] = pd.to_numeric(df["quantity"], errors="coerce")
        df["unit_price_num"] = pd.to_numeric(df["unit_price"], errors="coerce")
        df["discount_num"] = pd.to_numeric(df["discount"], errors="coerce")

        # Build explicit rejection reasons
        reasons = pd.Series("", index=df.index, dtype=object)
        def flag(mask: pd.Series, msg: str) -> None:
            nonlocal reasons
            reasons = np.where(mask & (reasons == ""), msg, np.where(mask, reasons + "; " + msg, reasons))

        flag(df["order_id"] == "", "MISSING_ORDER_ID")
        flag(df["customer_id"] == "", "MISSING_CUSTOMER_ID")
        flag(df["product_id"] == "", "MISSING_PRODUCT_ID")
        flag(df["order_ts_utc"].isna(), "INVALID_TIMESTAMP")
        flag(df["quantity_num"].isna() | (df["quantity_num"] <= 0), "INVALID_NON_POSITIVE_QUANTITY")
        flag(df["unit_price_num"].isna() | (df["unit_price_num"] < 0), "NEGATIVE_OR_INVALID_UNIT_PRICE")
        flag(df["discount_num"].isna() | (df["discount_num"] < 0), "NEGATIVE_OR_INVALID_DISCOUNT")
        flag(~df["channel"].isin(contract["allowed_values"]["channel"]), "INVALID_CHANNEL")
        flag(~df["order_status"].isin(contract["allowed_values"]["order_status"]), "INVALID_ORDER_STATUS")
        gross_check = df["quantity_num"].fillna(0) * df["unit_price_num"].fillna(0)
        flag(df["discount_num"].fillna(0) > gross_check + 0.01, "DISCOUNT_EXCEEDS_GROSS_AMOUNT")

        df["quarantine_reason"] = reasons
        bad_mask = df["quarantine_reason"] != ""
        df_bad = df[bad_mask][["order_id", "customer_id", "product_id", "channel", "order_timestamp", "quantity", "unit_price", "discount", "order_status", "quarantine_reason"]].copy()
        df_bad["quarantine_code"] = df_bad["quarantine_reason"].str.split(";").str[0]
        q_key = self._write_quarantine("orders", df_bad, run_id, ingest_date)

        df_valid = df[~bad_mask].copy()
        df_valid["quantity"] = df_valid["quantity_num"].astype("int64")
        df_valid["unit_price"] = df_valid["unit_price_num"].round(2)
        df_valid["discount"] = df_valid["discount_num"].round(2)
        df_valid["gross_amount"] = (df_valid["quantity"] * df_valid["unit_price"]).round(2)
        df_valid["net_amount"] = (df_valid["gross_amount"] - df_valid["discount"]).round(2)
        df_valid["order_timestamp"] = df_valid["order_ts_utc"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        df_valid["order_date"] = df_valid["order_ts_utc"].dt.strftime("%Y-%m-%d")
        df_valid["status_rank"] = df_valid["order_status"].map(ORDER_STATUS_RANK).fillna(0).astype("int64")
        df_valid["ingest_run_id"] = run_id

        # Check late arrivals relative to prior watermark
        wm = self.ledger.get_watermark("orders")
        late_count = 0
        if wm and wm.get("last_event_time"):
            wm_dt = pd.to_datetime(wm["last_event_time"], utc=True)
            late_count = int((df_valid["order_ts_utc"] < wm_dt).sum())

        # Deterministic deduplication by business key order_id
        before_dedup = len(df_valid)
        df_valid = df_valid.sort_values(
            by=["order_ts_utc", "status_rank", "net_amount", "product_id"],
            ascending=[False, False, False, True],
            kind="mergesort",
        )
        df_valid = df_valid.drop_duplicates(subset=["order_id"], keep="first")
        dup_count = before_dedup - len(df_valid)

        out_cols = [
            "order_id", "customer_id", "product_id", "channel",
            "order_timestamp", "order_date", "quantity", "unit_price",
            "discount", "gross_amount", "net_amount", "order_status", "ingest_run_id",
        ]
        table_stats = self._merge_and_write_partitioned_parquet(
            "orders",
            df_valid[out_cols],
            partition_col="order_date",
            dedup_keys=["order_id"],
            sort_cols=["order_timestamp", "order_status", "net_amount"],
            sort_ascending=[False, False, False],
            overwrite_table=overwrite,
        )

        if not df_valid.empty:
            max_ts = df_valid["order_ts_utc"].max().strftime("%Y-%m-%dT%H:%M:%SZ")
            self.ledger.set_watermark("orders", last_event_time=max_ts, last_ingest_date=ingest_date, last_run_id=run_id)

        return {
            "source": "orders",
            "status": "SUCCEEDED",
            "schema_check": col_check,
            "quarantine_key": q_key,
            "input_count": input_count,
            "accepted_count": len(df_valid),
            "rejected_count": len(df_bad),
            "duplicate_count": dup_count,
            "late_event_count": late_count,
            "table_stats": table_stats,
        }

    def transform_payments(self, raw_key: str, *, run_id: str, ingest_date: str, overwrite: bool = False) -> dict[str, Any]:
        contract = self.contracts.get("payments")
        df_raw = self._read_csv_from_raw(raw_key)
        input_count = len(df_raw)
        col_check = self.contracts.check_and_map_columns("payments", list(df_raw.columns))
        if not col_check["compatible"]:
            return {"source": "payments", "status": "QUARANTINED_SCHEMA_DRIFT", "schema_check": col_check, "input_count": input_count, "accepted_count": 0, "rejected_count": input_count, "duplicate_count": 0}

        df = df_raw.rename(columns=col_check["rename_map"]).copy()
        df["payment_id"] = df["payment_id"].astype(str).str.strip()
        df["order_id"] = df["order_id"].astype(str).str.strip()
        df["payment_status"] = df["payment_status"].astype(str).str.strip().str.lower().map(contract["status_normalization"]).fillna(df["payment_status"].astype(str).str.strip().str.upper())
        df["payment_method"] = df["payment_method"].astype(str).str.strip().str.lower().map(contract["method_normalization"]).fillna(df["payment_method"].astype(str).str.strip().str.upper())
        df["payment_ts_utc"] = parse_flexible_timestamp(df["payment_timestamp"])
        df["payment_amount_num"] = pd.to_numeric(df["payment_amount"], errors="coerce")

        reasons = pd.Series("", index=df.index, dtype=object)
        def flag(mask: pd.Series, msg: str) -> None:
            nonlocal reasons
            reasons = np.where(mask & (reasons == ""), msg, np.where(mask, reasons + "; " + msg, reasons))

        flag(df["payment_id"] == "", "MISSING_PAYMENT_ID")
        flag(df["order_id"] == "", "MISSING_ORDER_ID")
        flag(df["payment_ts_utc"].isna(), "INVALID_TIMESTAMP")
        flag(df["payment_amount_num"].isna() | (df["payment_amount_num"] < 0), "NEGATIVE_OR_INVALID_AMOUNT")
        flag(~df["payment_status"].isin(contract["allowed_values"]["payment_status"]), "INVALID_PAYMENT_STATUS")
        flag(~df["payment_method"].isin(contract["allowed_values"]["payment_method"]), "INVALID_PAYMENT_METHOD")

        df["quarantine_reason"] = reasons
        bad_mask = df["quarantine_reason"] != ""
        df_bad = df[bad_mask][["payment_id", "order_id", "payment_timestamp", "payment_amount", "payment_status", "payment_method", "quarantine_reason"]].copy()
        df_bad["quarantine_code"] = df_bad["quarantine_reason"].str.split(";").str[0]
        q_key = self._write_quarantine("payments", df_bad, run_id, ingest_date)

        df_valid = df[~bad_mask].copy()
        df_valid["payment_amount"] = df_valid["payment_amount_num"].round(2)
        df_valid["payment_timestamp"] = df_valid["payment_ts_utc"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        df_valid["payment_date"] = df_valid["payment_ts_utc"].dt.strftime("%Y-%m-%d")
        df_valid["status_rank"] = df_valid["payment_status"].map(PAYMENT_STATUS_RANK).fillna(0).astype("int64")
        df_valid["ingest_run_id"] = run_id

        before_dedup = len(df_valid)
        df_valid = df_valid.sort_values(by=["payment_ts_utc", "status_rank", "payment_amount"], ascending=[False, False, False], kind="mergesort")
        df_valid = df_valid.drop_duplicates(subset=["payment_id"], keep="first")
        dup_count = before_dedup - len(df_valid)

        out_cols = ["payment_id", "order_id", "payment_timestamp", "payment_date", "payment_amount", "payment_status", "payment_method", "ingest_run_id"]
        table_stats = self._merge_and_write_partitioned_parquet(
            "payments", df_valid[out_cols], "payment_date", ["payment_id"], ["payment_timestamp", "payment_status"], overwrite_table=overwrite
        )
        if not df_valid.empty:
            self.ledger.set_watermark("payments", last_event_time=df_valid["payment_ts_utc"].max().strftime("%Y-%m-%dT%H:%M:%SZ"), last_ingest_date=ingest_date, last_run_id=run_id)
        return {
            "source": "payments", "status": "SUCCEEDED", "schema_check": col_check, "quarantine_key": q_key,
            "input_count": input_count, "accepted_count": len(df_valid), "rejected_count": len(df_bad),
            "duplicate_count": dup_count, "late_event_count": 0, "table_stats": table_stats,
        }

    def transform_inventory(self, raw_key: str, *, run_id: str, ingest_date: str, overwrite: bool = False) -> dict[str, Any]:
        contract = self.contracts.get("inventory_events")
        df_raw = self._read_csv_from_raw(raw_key)
        input_count = len(df_raw)
        col_check = self.contracts.check_and_map_columns("inventory_events", list(df_raw.columns))
        df = df_raw.rename(columns=col_check["rename_map"]).copy()
        df["event_id"] = df["event_id"].astype(str).str.strip()
        df["product_id"] = df["product_id"].astype(str).str.strip()
        df["location_id"] = df["location_id"].astype(str).str.strip().str.upper()
        df["event_type"] = df["event_type"].astype(str).str.strip().str.lower().map(contract["event_type_normalization"]).fillna(df["event_type"].astype(str).str.strip().str.upper())
        df["event_ts_utc"] = parse_flexible_timestamp(df["event_timestamp"])
        df["stock_change_num"] = pd.to_numeric(df["stock_change"], errors="coerce")

        reasons = pd.Series("", index=df.index, dtype=object)
        def flag(mask: pd.Series, msg: str) -> None:
            nonlocal reasons
            reasons = np.where(mask & (reasons == ""), msg, np.where(mask, reasons + "; " + msg, reasons))

        flag(df["event_id"] == "", "MISSING_EVENT_ID")
        flag(df["product_id"] == "", "MISSING_PRODUCT_ID")
        flag(df["event_ts_utc"].isna(), "INVALID_TIMESTAMP")
        flag(df["stock_change_num"].isna(), "INVALID_STOCK_CHANGE")
        flag(~df["event_type"].isin(contract["allowed_values"]["event_type"]), "INVALID_EVENT_TYPE")

        df["quarantine_reason"] = reasons
        bad_mask = df["quarantine_reason"] != ""
        df_bad = df[bad_mask][["event_id", "product_id", "event_timestamp", "location_id", "stock_change", "event_type", "quarantine_reason"]].copy()
        df_bad["quarantine_code"] = df_bad["quarantine_reason"].str.split(";").str[0]
        q_key = self._write_quarantine("inventory_events", df_bad, run_id, ingest_date)

        df_valid = df[~bad_mask].copy()
        df_valid["stock_change"] = df_valid["stock_change_num"].astype("int64")
        df_valid["event_timestamp"] = df_valid["event_ts_utc"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        df_valid["event_date"] = df_valid["event_ts_utc"].dt.strftime("%Y-%m-%d")
        df_valid["ingest_run_id"] = run_id

        before_dedup = len(df_valid)
        df_valid = df_valid.sort_values(by=["event_ts_utc"], ascending=[False], kind="mergesort").drop_duplicates(subset=["event_id"], keep="first")
        dup_count = before_dedup - len(df_valid)

        out_cols = ["event_id", "product_id", "event_timestamp", "event_date", "location_id", "stock_change", "event_type", "ingest_run_id"]
        table_stats = self._merge_and_write_partitioned_parquet(
            "inventory_events", df_valid[out_cols], "event_date", ["event_id"], ["event_timestamp"], overwrite_table=overwrite
        )
        if not df_valid.empty:
            self.ledger.set_watermark("inventory_events", last_event_time=df_valid["event_ts_utc"].max().strftime("%Y-%m-%dT%H:%M:%SZ"), last_ingest_date=ingest_date, last_run_id=run_id)
        return {
            "source": "inventory_events", "status": "SUCCEEDED", "schema_check": col_check, "quarantine_key": q_key,
            "input_count": input_count, "accepted_count": len(df_valid), "rejected_count": len(df_bad),
            "duplicate_count": dup_count, "late_event_count": 0, "table_stats": table_stats,
        }

    def transform_delivery(self, raw_key: str, *, run_id: str, ingest_date: str, overwrite: bool = False) -> dict[str, Any]:
        contract = self.contracts.get("delivery_events")
        df_raw = self._read_csv_from_raw(raw_key)
        input_count = len(df_raw)
        col_check = self.contracts.check_and_map_columns("delivery_events", list(df_raw.columns))
        df = df_raw.rename(columns=col_check["rename_map"]).copy()
        df["event_id"] = df["event_id"].astype(str).str.strip()
        df["order_id"] = df["order_id"].astype(str).str.strip()
        df["location_id"] = df["location_id"].astype(str).str.strip().str.upper()
        df["delivery_status"] = df["delivery_status"].astype(str).str.strip().str.lower().map(contract["status_normalization"]).fillna(df["delivery_status"].astype(str).str.strip().str.upper())
        df["event_ts_utc"] = parse_flexible_timestamp(df["event_timestamp"])

        reasons = pd.Series("", index=df.index, dtype=object)
        def flag(mask: pd.Series, msg: str) -> None:
            nonlocal reasons
            reasons = np.where(mask & (reasons == ""), msg, np.where(mask, reasons + "; " + msg, reasons))

        flag(df["event_id"] == "", "MISSING_EVENT_ID")
        flag(df["order_id"] == "", "MISSING_ORDER_ID")
        flag(df["event_ts_utc"].isna(), "INVALID_TIMESTAMP")
        flag(~df["delivery_status"].isin(contract["allowed_values"]["delivery_status"]), "INVALID_DELIVERY_STATUS")

        df["quarantine_reason"] = reasons
        bad_mask = df["quarantine_reason"] != ""
        df_bad = df[bad_mask][["event_id", "order_id", "event_timestamp", "delivery_status", "location_id", "quarantine_reason"]].copy()
        df_bad["quarantine_code"] = df_bad["quarantine_reason"].str.split(";").str[0]
        q_key = self._write_quarantine("delivery_events", df_bad, run_id, ingest_date)

        df_valid = df[~bad_mask].copy()
        df_valid["event_timestamp"] = df_valid["event_ts_utc"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        df_valid["event_date"] = df_valid["event_ts_utc"].dt.strftime("%Y-%m-%d")
        df_valid["ingest_run_id"] = run_id

        before_dedup = len(df_valid)
        df_valid = df_valid.sort_values(by=["event_ts_utc"], ascending=[False], kind="mergesort").drop_duplicates(subset=["event_id"], keep="first")
        dup_count = before_dedup - len(df_valid)

        out_cols = ["event_id", "order_id", "event_timestamp", "event_date", "delivery_status", "location_id", "ingest_run_id"]
        table_stats = self._merge_and_write_partitioned_parquet(
            "delivery_events", df_valid[out_cols], "event_date", ["event_id"], ["event_timestamp"], overwrite_table=overwrite
        )
        if not df_valid.empty:
            self.ledger.set_watermark("delivery_events", last_event_time=df_valid["event_ts_utc"].max().strftime("%Y-%m-%dT%H:%M:%SZ"), last_ingest_date=ingest_date, last_run_id=run_id)
        return {
            "source": "delivery_events", "status": "SUCCEEDED", "schema_check": col_check, "quarantine_key": q_key,
            "input_count": input_count, "accepted_count": len(df_valid), "rejected_count": len(df_bad),
            "duplicate_count": dup_count, "late_event_count": 0, "table_stats": table_stats,
        }

    def transform_customers(self, raw_key: str, *, run_id: str, ingest_date: str, overwrite: bool = False) -> dict[str, Any]:
        """Transform customer master, strip raw email from curated zone, store masked/hashed in curated and encrypted PII in restricted."""
        contract = self.contracts.get("customers")
        df_raw = self._read_csv_from_raw(raw_key)
        input_count = len(df_raw)
        col_check = self.contracts.check_and_map_columns("customers", list(df_raw.columns))
        df = df_raw.rename(columns=col_check["rename_map"]).copy()
        df["customer_id"] = df["customer_id"].astype(str).str.strip()
        df["city"] = df["city"].astype(str).str.strip().str.title()
        df["customer_segment"] = df["customer_segment"].astype(str).str.strip().str.lower().map(contract["segment_normalization"]).fillna(df["customer_segment"].astype(str).str.strip().str.upper())
        df["email"] = df["email"].astype(str).str.strip().str.lower()

        reasons = pd.Series("", index=df.index, dtype=object)
        reasons = np.where(df["customer_id"] == "", "MISSING_CUSTOMER_ID", reasons)
        reasons = np.where((reasons == "") & (~df["customer_segment"].isin(contract["allowed_values"]["customer_segment"])), "INVALID_SEGMENT", reasons)
        df["quarantine_reason"] = reasons
        bad_mask = df["quarantine_reason"] != ""
        df_bad = df[bad_mask][["customer_id", "city", "customer_segment", "quarantine_reason"]].copy()
        df_bad["quarantine_code"] = df_bad["quarantine_reason"]
        q_key = self._write_quarantine("customers", df_bad, run_id, ingest_date)

        df_valid = df[~bad_mask].copy()
        before_dedup = len(df_valid)
        df_valid = df_valid.drop_duplicates(subset=["customer_id"], keep="last")
        dup_count = before_dedup - len(df_valid)

        # Save raw PII strictly inside encrypted restricted zone (blocked from analytics role!)
        pii_payload = df_valid[["customer_id", "email"]].to_json(orient="records").encode("utf-8")
        self.lake.put_object(
            f"restricted/customer_pii/customer_pii_{ingest_date}.json",
            pii_payload,
            role=self.role,
            content_type="application/json",
            encrypt=True,
        )

        # General analytics curated table: NO raw email column! Only masked + salted hash token
        df_valid["email_masked"] = df_valid["email"].map(mask_email)
        df_valid["email_hash"] = df_valid["email"].map(lambda e: hash_pii(e, self.pii_salt))
        df_valid["ingest_run_id"] = run_id

        out_cols = ["customer_id", "city", "customer_segment", "email_masked", "email_hash", "ingest_run_id"]
        table_stats = self._merge_and_write_partitioned_parquet(
            "customers",
            df_valid[out_cols],
            partition_col="city",
            dedup_keys=["customer_id"],
            sort_cols=["customer_segment"],
            classification="masked_non_pii",
            overwrite_table=overwrite,
        )
        return {
            "source": "customers", "status": "SUCCEEDED", "schema_check": col_check, "quarantine_key": q_key,
            "input_count": input_count, "accepted_count": len(df_valid), "rejected_count": len(df_bad),
            "duplicate_count": dup_count, "late_event_count": 0, "table_stats": table_stats,
        }

    def transform_stream_events(self, accepted_events: list[dict[str, Any]], *, run_id: str, ingest_date: str, overwrite: bool = False) -> dict[str, Any]:
        if not accepted_events:
            return {"source": "stream_events", "status": "SUCCEEDED", "accepted_count": 0, "table_stats": {}}
        df = pd.DataFrame(accepted_events)
        table_stats = self._merge_and_write_partitioned_parquet(
            "stream_events",
            df,
            partition_col="event_date",
            dedup_keys=["event_id"],
            sort_cols=["ingestion_time", "sequence_number"],
            sort_ascending=[False, False],
            overwrite_table=overwrite,
        )
        self.ledger.set_watermark(
            "stream_events",
            last_event_time=df["event_time"].max(),
            last_ingest_date=ingest_date,
            last_sequence_number=str(df["sequence_number"].max()),
            last_run_id=run_id,
        )
        return {"source": "stream_events", "status": "SUCCEEDED", "accepted_count": len(df), "table_stats": table_stats}
