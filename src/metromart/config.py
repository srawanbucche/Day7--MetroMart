"""Configuration loader and canonical directory paths."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml


PROJECT_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class ProjectPaths:
    root: Path
    config_file: Path
    contracts_dir: Path
    policies_dir: Path
    sql_dir: Path
    landing_dir: Path
    lake_dir: Path
    raw_dir: Path
    quarantine_dir: Path
    curated_dir: Path
    restricted_dir: Path
    athena_results_dir: Path
    state_dir: Path
    evidence_dir: Path
    reports_dir: Path
    query_outputs_dir: Path
    ledger_db: Path
    catalog_db: Path
    checkpoints_file: Path
    kms_keyring_file: Path
    schema_registry_file: Path
    audit_log_file: Path

    def ensure_dirs(self) -> None:
        for d in (
            self.landing_dir,
            self.lake_dir,
            self.raw_dir,
            self.quarantine_dir,
            self.curated_dir,
            self.restricted_dir,
            self.athena_results_dir,
            self.state_dir,
            self.evidence_dir,
            self.reports_dir,
            self.query_outputs_dir,
        ):
            d.mkdir(parents=True, exist_ok=True)


def load_config(config_path: Path | None = None) -> dict[str, Any]:
    path = config_path or (PROJECT_ROOT / "config" / "pipeline_config.yaml")
    with path.open("r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def get_paths(base_root: Path | None = None, config: dict[str, Any] | None = None) -> ProjectPaths:
    root = (base_root or PROJECT_ROOT).resolve()
    cfg = config or load_config(PROJECT_ROOT / "config" / "pipeline_config.yaml")
    storage = cfg["storage"]
    zones = storage["zones"]

    lake_dir = root / storage["lake_root"]
    state_dir = root / storage["state_root"]
    reports_dir = root / storage["reports_root"]

    paths = ProjectPaths(
        root=root,
        config_file=PROJECT_ROOT / "config" / "pipeline_config.yaml",
        contracts_dir=PROJECT_ROOT / "contracts",
        policies_dir=PROJECT_ROOT / "security" / "policies",
        sql_dir=PROJECT_ROOT / "sql" / "athena",
        landing_dir=root / storage["landing_root"],
        lake_dir=lake_dir,
        raw_dir=lake_dir / zones["raw"],
        quarantine_dir=lake_dir / zones["quarantine"],
        curated_dir=lake_dir / zones["curated"],
        restricted_dir=lake_dir / zones["restricted"],
        athena_results_dir=lake_dir / zones["athena_results"],
        state_dir=state_dir,
        evidence_dir=root / storage["evidence_root"],
        reports_dir=reports_dir,
        query_outputs_dir=reports_dir / "query_outputs",
        ledger_db=state_dir / "ingestion_ledger.sqlite",
        catalog_db=state_dir / "glue_catalog.sqlite",
        checkpoints_file=state_dir / "kinesis_checkpoints.json",
        kms_keyring_file=state_dir / "kms_keyring.json",
        schema_registry_file=state_dir / "schema_registry.json",
        audit_log_file=state_dir / "audit_events.jsonl",
    )
    paths.ensure_dirs()
    return paths
