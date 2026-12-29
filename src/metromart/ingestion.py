"""Batch CSV ingestion & Kinesis streaming simulator with checkpointing, dedup, late-event tagging & quarantine."""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from metromart.ledger import IngestionLedger
from metromart.s3_lake import LocalS3Lake


SOURCE_FILE_MAP = {
    "orders": "orders_batch.csv",
    "payments": "payments_batch.csv",
    "inventory_events": "inventory_events.csv",
    "delivery_events": "delivery_events.csv",
    "customers": "customer_master.csv",
}

ALLOWED_STREAM_EVENT_TYPES = {
    "ORDER_CREATED",
    "ORDER_UPDATED",
    "ORDER_CANCELLED",
    "PAYMENT_CAPTURED",
    "PAYMENT_FAILED",
}


def parse_iso_timestamp(value: str | None) -> datetime | None:
    if not value or not isinstance(value, str):
        return None
    val = value.strip()
    for fmt in ("%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%S.%fZ", "%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%d %H:%M:%S"):
        try:
            dt = datetime.strptime(val, fmt)
            return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    try:
        dt = datetime.fromisoformat(val.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


class BatchIngestor:
    """Ingests batch CSV deliveries into the immutable raw S3 zone with checksum tracking."""

    def __init__(self, lake: LocalS3Lake, ledger: IngestionLedger, role: str = "MetroMartIngestionRole"):
        self.lake = lake
        self.ledger = ledger
        self.role = role

    def ingest_file(
        self,
        source: str,
        file_path: Path,
        *,
        run_id: str,
        ingest_date: str | None = None,
        allow_duplicate_landing: bool = False,
    ) -> dict[str, Any]:
        ingest_dt = ingest_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
        data = file_path.read_bytes()
        checksum = self.lake.sha256_bytes(data)
        line_count = max(len(data.splitlines()) - 1, 0)

        existing = self.ledger.has_checksum(source, checksum, states=("SUCCEEDED", "LANDED"))
        raw_key = f"raw/source={source}/ingest_date={ingest_dt}/run_id={run_id}/{file_path.name}"

        if existing and not allow_duplicate_landing:
            # Record duplicate delivery audit entry without re-triggering downstream double-count
            version_record = self.lake.put_object(
                raw_key,
                data,
                role=self.role,
                content_type="text/csv",
                encrypt=True,
                immutable=True,
                metadata={"source": source, "run_id": run_id, "duplicate_of": existing["object_key"]},
            )
            self.ledger.register_arrival(
                object_key=version_record["object_key"],
                version_id=version_record["version_id"],
                source=source,
                ingest_date=ingest_dt,
                run_id=run_id,
                checksum_sha256=checksum,
                size_bytes=version_record["size_bytes"],
                record_count=line_count,
                state="DUPLICATE_SKIPPED",
                encryption_key_id=version_record["kms_key_id"],
                notes=f"Exact SHA-256 duplicate of {existing['object_key']} ({existing['state']})",
            )
            return {
                "source": source,
                "status": "DUPLICATE_SKIPPED",
                "object_key": version_record["object_key"],
                "version_id": version_record["version_id"],
                "checksum_sha256": checksum,
                "record_count": line_count,
                "duplicate_of": existing["object_key"],
            }

        version_record = self.lake.put_object(
            raw_key,
            data,
            role=self.role,
            content_type="text/csv",
            encrypt=True,
            immutable=True,
            metadata={"source": source, "run_id": run_id},
        )
        self.ledger.register_arrival(
            object_key=version_record["object_key"],
            version_id=version_record["version_id"],
            source=source,
            ingest_date=ingest_dt,
            run_id=run_id,
            checksum_sha256=checksum,
            size_bytes=version_record["size_bytes"],
            record_count=line_count,
            state="LANDED",
            encryption_key_id=version_record["kms_key_id"],
            notes="Immutable raw delivery landed and encrypted with SSE-KMS",
        )
        return {
            "source": source,
            "status": "LANDED",
            "object_key": version_record["object_key"],
            "version_id": version_record["version_id"],
            "checksum_sha256": checksum,
            "record_count": line_count,
            "kms_key_id": version_record["kms_key_id"],
        }


class KinesisStreamSimulator:
    """Reproducible Amazon Kinesis Data Streams simulator with shards, sequence IDs & durable checkpointing."""

    def __init__(
        self,
        lake: LocalS3Lake,
        ledger: IngestionLedger,
        checkpoints_file: Path,
        *,
        stream_name: str = "metromart-order-payment-events",
        shard_count: int = 4,
        late_threshold_minutes: int = 120,
        checkpoint_batch_size: int = 250,
        role: str = "MetroMartIngestionRole",
    ):
        self.lake = lake
        self.ledger = ledger
        self.checkpoints_file = checkpoints_file
        self.stream_name = stream_name
        self.shard_count = shard_count
        self.late_threshold_minutes = late_threshold_minutes
        self.checkpoint_batch_size = checkpoint_batch_size
        self.role = role
        self.checkpoints_file.parent.mkdir(parents=True, exist_ok=True)
        if not self.checkpoints_file.exists():
            self._save_checkpoint(self._default_checkpoint())

    def _default_checkpoint(self) -> dict[str, Any]:
        return {
            "stream_name": self.stream_name,
            "shard_count": self.shard_count,
            "shards": {f"shardId-{i:012d}": {"last_sequence_number": 0, "records_processed": 0} for i in range(self.shard_count)},
            "seen_event_ids_count": 0,
            "seen_event_ids_digest": [],
            "watermark_event_time": None,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }

    def _load_checkpoint(self) -> dict[str, Any]:
        return json.loads(self.checkpoints_file.read_text(encoding="utf-8"))

    def _save_checkpoint(self, state: dict[str, Any]) -> None:
        state["updated_at"] = datetime.now(timezone.utc).isoformat()
        self.checkpoints_file.write_text(json.dumps(state, indent=2), encoding="utf-8")

    def _assign_shard(self, partition_key: str) -> str:
        digest = int(hashlib.md5(partition_key.encode("utf-8"), usedforsecurity=False).hexdigest(), 16)
        return f"shardId-{digest % self.shard_count:012d}"

    def ingest_stream_file(self, stream_file: Path, *, run_id: str, ingest_date: str | None = None) -> dict[str, Any]:
        ingest_dt_str = ingest_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
        raw_bytes = stream_file.read_bytes()
        checksum = self.lake.sha256_bytes(raw_bytes)
        raw_key = f"raw/source=stream_events/ingest_date={ingest_dt_str}/run_id={run_id}/{stream_file.name}"

        raw_ver = self.lake.put_object(
            raw_key,
            raw_bytes,
            role=self.role,
            content_type="application/x-ndjson",
            encrypt=True,
            immutable=True,
            metadata={"source": "stream_events", "stream_name": self.stream_name, "run_id": run_id},
        )

        checkpoint = self._load_checkpoint()
        seen_ids: set[str] = set(checkpoint.get("seen_event_ids_digest", []))
        watermark_dt = parse_iso_timestamp(checkpoint.get("watermark_event_time"))

        accepted: list[dict[str, Any]] = []
        quarantined: list[dict[str, Any]] = []
        duplicates = 0
        late_events = 0
        latencies_sec: list[float] = []
        lines = raw_bytes.decode("utf-8", errors="replace").splitlines()
        max_event_dt = watermark_dt

        for idx, line in enumerate(lines, start=1):
            if not line.strip():
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError as exc:
                quarantined.append({
                    "line_number": idx,
                    "quarantine_code": "MALFORMED_JSON",
                    "quarantine_reason": f"JSON parse error: {exc.msg}",
                    "raw_record": line[:300],
                    "run_id": run_id,
                })
                continue

            if not isinstance(event, dict):
                quarantined.append({
                    "line_number": idx,
                    "quarantine_code": "INVALID_ENVELOPE",
                    "quarantine_reason": "Event record must be a JSON object",
                    "raw_record": str(event)[:300],
                    "run_id": run_id,
                })
                continue

            event_id = str(event.get("event_id") or "").strip()
            event_type = str(event.get("event_type") or "").strip().upper()
            payload = event.get("payload")
            event_dt = parse_iso_timestamp(event.get("event_time"))
            ingest_dt = parse_iso_timestamp(event.get("ingestion_time"))

            if not event_id:
                quarantined.append({
                    "line_number": idx,
                    "quarantine_code": "MISSING_IDENTIFIER",
                    "quarantine_reason": "Missing required event_id",
                    "raw_record": line[:300],
                    "run_id": run_id,
                })
                continue

            if event_type not in ALLOWED_STREAM_EVENT_TYPES:
                quarantined.append({
                    "line_number": idx,
                    "event_id": event_id,
                    "quarantine_code": "UNKNOWN_EVENT_TYPE",
                    "quarantine_reason": f"Unknown event_type '{event_type}'",
                    "raw_record": line[:300],
                    "run_id": run_id,
                })
                continue

            if event_dt is None or ingest_dt is None:
                quarantined.append({
                    "line_number": idx,
                    "event_id": event_id,
                    "quarantine_code": "INVALID_TIMESTAMP",
                    "quarantine_reason": "Invalid or missing event_time/ingestion_time",
                    "raw_record": line[:300],
                    "run_id": run_id,
                })
                continue

            if not isinstance(payload, dict) or not str(payload.get("order_id") or "").strip():
                quarantined.append({
                    "line_number": idx,
                    "event_id": event_id,
                    "quarantine_code": "MISSING_PAYLOAD_KEY",
                    "quarantine_reason": "Missing payload object or payload.order_id",
                    "raw_record": line[:300],
                    "run_id": run_id,
                })
                continue

            # Idempotent replay deduplication using stable event_id
            if event_id in seen_ids:
                duplicates += 1
                continue
            seen_ids.add(event_id)

            # Assign Kinesis shard & monotonic sequence number
            shard_id = self._assign_shard(str(payload["order_id"]))
            shard_state = checkpoint["shards"][shard_id]
            shard_state["last_sequence_number"] += 1
            shard_state["records_processed"] += 1
            seq_num = f"{shard_state['last_sequence_number']:020d}"

            lag_sec = max((ingest_dt - event_dt).total_seconds(), 0.0)
            latencies_sec.append(lag_sec)
            is_late = lag_sec > (self.late_threshold_minutes * 60)
            if watermark_dt is not None and event_dt < watermark_dt:
                is_late = True
            if is_late:
                late_events += 1

            if max_event_dt is None or event_dt > max_event_dt:
                max_event_dt = event_dt

            accepted.append({
                "event_id": event_id,
                "event_type": event_type,
                "event_time": event_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "ingestion_time": ingest_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "event_date": event_dt.strftime("%Y-%m-%d"),
                "ingestion_lag_sec": round(lag_sec, 2),
                "is_late_event": is_late,
                "shard_id": shard_id,
                "sequence_number": seq_num,
                "order_id": str(payload.get("order_id", "")),
                "customer_id": str(payload.get("customer_id", "")),
                "channel": str(payload.get("channel", "UNKNOWN")).upper(),
                "amount": float(payload.get("amount", 0.0)),
                "currency": str(payload.get("currency", "INR")),
                "payment_method": str(payload.get("payment_method", "UNKNOWN")).upper(),
                "run_id": run_id,
            })

            # Periodic durable checkpoint flush
            if len(accepted) % self.checkpoint_batch_size == 0:
                checkpoint["seen_event_ids_digest"] = sorted(seen_ids)
                checkpoint["seen_event_ids_count"] = len(seen_ids)
                checkpoint["watermark_event_time"] = max_event_dt.strftime("%Y-%m-%dT%H:%M:%SZ") if max_event_dt else None
                self._save_checkpoint(checkpoint)

        # Final durable checkpoint flush
        checkpoint["seen_event_ids_digest"] = sorted(seen_ids)
        checkpoint["seen_event_ids_count"] = len(seen_ids)
        checkpoint["watermark_event_time"] = max_event_dt.strftime("%Y-%m-%dT%H:%M:%SZ") if max_event_dt else None
        self._save_checkpoint(checkpoint)

        # Persist quarantined stream events
        quarantine_key = None
        if quarantined:
            quarantine_key = f"quarantine/source=stream_events/ingest_date={ingest_dt_str}/run_id={run_id}_quarantine.jsonl"
            q_bytes = "\n".join(json.dumps(q) for q in quarantined).encode("utf-8")
            self.lake.put_object(quarantine_key, q_bytes, role=self.role, content_type="application/x-ndjson", encrypt=True)

        self.ledger.register_arrival(
            object_key=raw_ver["object_key"],
            version_id=raw_ver["version_id"],
            source="stream_events",
            ingest_date=ingest_dt_str,
            run_id=run_id,
            checksum_sha256=checksum,
            size_bytes=raw_ver["size_bytes"],
            record_count=len(lines),
            state="LANDED",
            encryption_key_id=raw_ver["kms_key_id"],
            notes=f"Kinesis stream simulated across {self.shard_count} shards",
        )

        # Latency percentiles
        lat_sorted = sorted(latencies_sec)
        p50 = lat_sorted[int(0.50 * (len(lat_sorted) - 1))] if lat_sorted else 0.0
        p95 = lat_sorted[int(0.95 * (len(lat_sorted) - 1))] if lat_sorted else 0.0
        pmax = lat_sorted[-1] if lat_sorted else 0.0

        return {
            "source": "stream_events",
            "raw_object_key": raw_ver["object_key"],
            "raw_version_id": raw_ver["version_id"],
            "quarantine_key": quarantine_key,
            "input_count": len([ln for ln in lines if ln.strip()]),
            "accepted_count": len(accepted),
            "rejected_count": len(quarantined),
            "duplicate_count": duplicates,
            "late_event_count": late_events,
            "ingestion_latency_p50_sec": round(p50, 2),
            "ingestion_latency_p95_sec": round(p95, 2),
            "ingestion_latency_max_sec": round(pmax, 2),
            "watermark_event_time": checkpoint["watermark_event_time"],
            "shards": checkpoint["shards"],
            "accepted_events": accepted,
            "quarantined_events": quarantined,
        }
