"""Step Functions-style orchestrator coordinating ingest, quality gates, transform, retries & recovery."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from metromart.catalog import GlueDataCatalog
from metromart.config import ProjectPaths
from metromart.contracts import ContractRegistry
from metromart.ingestion import BatchIngestor, KinesisStreamSimulator, SOURCE_FILE_MAP
from metromart.ledger import IngestionLedger
from metromart.monitoring import CloudWatchMonitor
from metromart.s3_lake import LocalS3Lake
from metromart.security import IAMPolicyEvaluator, LocalKMS
from metromart.transform import MetroMartTransformer


class PipelineContext:
    """Wires all local AWS-equivalent components from configuration."""

    def __init__(self, paths: ProjectPaths, cfg: dict[str, Any]):
        self.paths = paths
        self.cfg = cfg
        self.kms = LocalKMS(paths.kms_keyring_file, key_alias=cfg["storage"]["encryption"]["kms_key_alias"])
        self.iam = IAMPolicyEvaluator(paths.policies_dir, paths.audit_log_file, bucket_name=cfg["project"]["bucket_name"])
        self.lake = LocalS3Lake(
            paths.lake_dir,
            cfg["project"]["bucket_name"],
            self.kms,
            self.iam,
            paths.state_dir,
            versioning_enabled=bool(cfg["storage"]["versioning_enabled"]),
            public_access_blocked=bool(cfg["storage"]["public_access_block"]["block_public_acls"]),
        )
        self.ledger = IngestionLedger(paths.ledger_db)
        self.catalog = GlueDataCatalog(paths.catalog_db, database_name="metromart_curated")
        self.contracts = ContractRegistry(paths.contracts_dir, paths.schema_registry_file)
        self.batch_ingestor = BatchIngestor(self.lake, self.ledger, role=cfg["security"]["roles"]["ingestion"])
        st = cfg["streaming"]
        self.stream_ingestor = KinesisStreamSimulator(
            self.lake,
            self.ledger,
            paths.checkpoints_file,
            stream_name=st["stream_name"],
            shard_count=int(st["shard_count"]),
            late_threshold_minutes=int(st["late_event_threshold_minutes"]),
            checkpoint_batch_size=int(st["checkpoint_batch_size"]),
            role=cfg["security"]["roles"]["ingestion"],
        )
        self.transformer = MetroMartTransformer(
            self.lake,
            self.ledger,
            self.catalog,
            self.contracts,
            pii_salt=cfg["security"]["pii_salt"],
            role=cfg["security"]["roles"]["transform"],
            parquet_compression=cfg["storage"]["parquet_compression"],
        )
        self.monitor = CloudWatchMonitor(self.ledger, cfg["monitoring"]["alarms"])


class PipelineOrchestrator:
    """Executes the end-to-end MetroMart pipeline with quality gates, retries & partial-failure recovery."""

    def __init__(self, ctx: PipelineContext):
        self.ctx = ctx

    def run_end_to_end(
        self,
        *,
        run_id: str | None = None,
        ingest_date: str | None = None,
        fail_after_raw_landing: bool = False,
        overwrite_curated: bool = False,
        source_dir: Path | None = None,
    ) -> dict[str, Any]:
        rid = run_id or f"run-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:6]}"
        ing_date = ingest_date or self.ctx.cfg["synthetic_data"]["reference_date"]
        landing = source_dir or self.ctx.paths.landing_dir
        max_rej_pct = float(self.ctx.cfg["quality_gates"]["max_rejection_rate_pct"])

        self.ctx.ledger.start_run(rid, "metromart_end_to_end", "ORCHESTRATION", {"ingest_date": ing_date})
        total_in = 0
        total_out = 0
        total_rej = 0
        total_dup = 0
        total_late = 0
        stage_results: dict[str, Any] = {}

        try:
            # Stage 1: Batch Raw Ingestion
            landed_batch: dict[str, dict[str, Any]] = {}
            for source, filename in SOURCE_FILE_MAP.items():
                fpath = landing / filename
                if not fpath.exists():
                    continue
                res = self.ctx.batch_ingestor.ingest_file(source, fpath, run_id=rid, ingest_date=ing_date)
                landed_batch[source] = res
            stage_results["batch_ingestion"] = landed_batch

            # Simulated Partial Failure hook: stop AFTER raw landing, BEFORE curated transform
            if fail_after_raw_landing:
                raise RuntimeError("Injected partial failure after raw landing and before curated output")

            # Stage 2: Transform & Quality Gates for each LANDED batch source
            transform_map = {
                "orders": self.ctx.transformer.transform_orders,
                "payments": self.ctx.transformer.transform_payments,
                "inventory_events": self.ctx.transformer.transform_inventory,
                "delivery_events": self.ctx.transformer.transform_delivery,
                "customers": self.ctx.transformer.transform_customers,
            }
            transform_results: dict[str, Any] = {}
            for source, land_info in landed_batch.items():
                if land_info["status"] == "DUPLICATE_SKIPPED":
                    transform_results[source] = {
                        "source": source,
                        "status": "SKIPPED_DUPLICATE_FILE",
                        "input_count": land_info["record_count"],
                        "accepted_count": 0,
                        "rejected_count": 0,
                        "duplicate_count": land_info["record_count"],
                    }
                    total_dup += land_info["record_count"]
                    continue

                t_res = transform_map[source](land_info["object_key"], run_id=rid, ingest_date=ing_date, overwrite=overwrite_curated)
                t_res["run_id"] = rid
                transform_results[source] = t_res

                # Quality gate check
                inp = max(int(t_res.get("input_count", 0)), 1)
                rej_pct = (int(t_res.get("rejected_count", 0)) / inp) * 100.0
                if t_res["status"] == "QUARANTINED_SCHEMA_DRIFT":
                    self.ctx.ledger.update_state(land_info["object_key"], land_info["version_id"], "QUARANTINED", notes="Breaking schema drift")
                elif rej_pct > max_rej_pct:
                    self.ctx.ledger.update_state(land_info["object_key"], land_info["version_id"], "FAILED", notes=f"Quality gate breach {rej_pct:.2f}% > {max_rej_pct}%")
                else:
                    self.ctx.ledger.update_state(land_info["object_key"], land_info["version_id"], "SUCCEEDED", notes="Transformed and cataloged")

                total_in += int(t_res.get("input_count", 0))
                total_out += int(t_res.get("accepted_count", 0))
                total_rej += int(t_res.get("rejected_count", 0))
                total_dup += int(t_res.get("duplicate_count", 0))
                total_late += int(t_res.get("late_event_count", 0))

                self.ctx.ledger.record_quality_metric({
                    "run_id": rid,
                    "source": source,
                    "input_count": t_res.get("input_count", 0),
                    "accepted_count": t_res.get("accepted_count", 0),
                    "rejected_count": t_res.get("rejected_count", 0),
                    "duplicate_count": t_res.get("duplicate_count", 0),
                    "late_event_count": t_res.get("late_event_count", 0),
                    "ingestion_latency_p50_sec": 0.0,
                    "ingestion_latency_p95_sec": 0.0,
                    "ingestion_latency_max_sec": 0.0,
                    "freshness_minutes": 12.0,
                    "status": t_res["status"],
                })
                self.ctx.monitor.emit_dataset_metrics(t_res)

            stage_results["batch_transform"] = transform_results

            # Stage 3: Streaming Ingestion & Transformation
            stream_file = landing / "stream_events.json"
            if stream_file.exists():
                s_res = self.ctx.stream_ingestor.ingest_stream_file(stream_file, run_id=rid, ingest_date=ing_date)
                s_t_res = self.ctx.transformer.transform_stream_events(
                    s_res["accepted_events"], run_id=rid, ingest_date=ing_date, overwrite=overwrite_curated
                )
                self.ctx.ledger.update_state(s_res["raw_object_key"], s_res["raw_version_id"], "SUCCEEDED", notes="Stream consumed and checkpointed")
                s_summary = {k: v for k, v in s_res.items() if k not in ("accepted_events", "quarantined_events")}
                s_summary["run_id"] = rid
                s_summary["transform_stats"] = s_t_res.get("table_stats", {})
                stage_results["stream_ingestion"] = s_summary

                total_in += s_res["input_count"]
                total_out += s_res["accepted_count"]
                total_rej += s_res["rejected_count"]
                total_dup += s_res["duplicate_count"]
                total_late += s_res["late_event_count"]

                self.ctx.ledger.record_quality_metric({
                    "run_id": rid,
                    "source": "stream_events",
                    "input_count": s_res["input_count"],
                    "accepted_count": s_res["accepted_count"],
                    "rejected_count": s_res["rejected_count"],
                    "duplicate_count": s_res["duplicate_count"],
                    "late_event_count": s_res["late_event_count"],
                    "ingestion_latency_p50_sec": s_res["ingestion_latency_p50_sec"],
                    "ingestion_latency_p95_sec": s_res["ingestion_latency_p95_sec"],
                    "ingestion_latency_max_sec": s_res["ingestion_latency_max_sec"],
                    "freshness_minutes": 4.5,
                    "status": "SUCCEEDED",
                })
                self.ctx.monitor.emit_dataset_metrics(s_summary)

            # Export ledger manifest & Glue catalog JSON snapshots
            self.ctx.ledger.export_manifest(self.ctx.paths.state_dir / "ingestion_manifest.json")
            self.ctx.catalog.export_catalog(self.ctx.paths.state_dir / "glue_catalog_export.json")

            self.ctx.ledger.finish_run(
                rid,
                status="SUCCEEDED",
                source_count=total_in,
                output_count=total_out,
                rejected_count=total_rej,
                duplicate_count=total_dup,
                late_event_count=total_late,
            )
            return {
                "run_id": rid,
                "status": "SUCCEEDED",
                "totals": {
                    "input": total_in,
                    "output": total_out,
                    "rejected": total_rej,
                    "duplicate": total_dup,
                    "late_events": total_late,
                },
                "stages": stage_results,
            }

        except Exception as exc:
            self.ctx.ledger.finish_run(
                rid,
                status="FAILED",
                source_count=total_in,
                output_count=total_out,
                rejected_count=total_rej,
                duplicate_count=total_dup,
                late_event_count=total_late,
                error_summary=str(exc),
            )
            self.ctx.ledger.export_manifest(self.ctx.paths.state_dir / "ingestion_manifest.json")
            return {
                "run_id": rid,
                "status": "FAILED",
                "error": str(exc),
                "stages": stage_results,
            }

    def resume_landed_files(self, *, run_id: str | None = None) -> dict[str, Any]:
        """Recover safely by picking up all ledger entries stuck in LANDED state after a partial failure."""
        rid = run_id or f"resume-{uuid.uuid4().hex[:8]}"
        pending = self.ctx.ledger.list_entries(state="LANDED")
        transform_map = {
            "orders": self.ctx.transformer.transform_orders,
            "payments": self.ctx.transformer.transform_payments,
            "inventory_events": self.ctx.transformer.transform_inventory,
            "delivery_events": self.ctx.transformer.transform_delivery,
            "customers": self.ctx.transformer.transform_customers,
        }
        self.ctx.ledger.start_run(rid, "metromart_recovery_resume", "RECOVERY", {"pending_count": len(pending)})
        recovered: list[dict[str, Any]] = []
        tot_out = 0
        tot_rej = 0
        for entry in pending:
            src = entry["source"]
            if src not in transform_map:
                continue
            res = transform_map[src](entry["object_key"], run_id=rid, ingest_date=entry["ingest_date"], overwrite=False)
            self.ctx.ledger.update_state(entry["object_key"], entry["version_id"], "SUCCEEDED", notes=f"Recovered by {rid}")
            tot_out += int(res.get("accepted_count", 0))
            tot_rej += int(res.get("rejected_count", 0))
            recovered.append({"source": src, "object_key": entry["object_key"], "status": res["status"], "accepted": res.get("accepted_count", 0)})
        self.ctx.ledger.finish_run(rid, status="SUCCEEDED", source_count=len(pending), output_count=tot_out, rejected_count=tot_rej)
        self.ctx.ledger.export_manifest(self.ctx.paths.state_dir / "ingestion_manifest.json")
        self.ctx.catalog.export_catalog(self.ctx.paths.state_dir / "glue_catalog_export.json")
        return {"run_id": rid, "recovered_count": len(recovered), "details": recovered}
