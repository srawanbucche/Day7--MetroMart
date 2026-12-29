"""Machine-readable data contracts and versioned schema registry / evolution engine."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml


class ContractRegistry:
    """Loads YAML data contracts and maintains a versioned schema registry."""

    CONTRACT_FILES = {
        "orders": "orders_contract.yaml",
        "payments": "payments_contract.yaml",
        "inventory_events": "inventory_contract.yaml",
        "delivery_events": "delivery_contract.yaml",
        "customers": "customer_contract.yaml",
        "stream_events": "stream_events_contract.yaml",
    }

    def __init__(self, contracts_dir: Path, registry_file: Path):
        self.contracts_dir = contracts_dir
        self.registry_file = registry_file
        self.contracts: dict[str, dict[str, Any]] = {}
        self._load_contracts()
        self.registry_file.parent.mkdir(parents=True, exist_ok=True)
        if not self.registry_file.exists():
            self._init_registry()

    def _load_contracts(self) -> None:
        for dataset, filename in self.CONTRACT_FILES.items():
            path = self.contracts_dir / filename
            if path.exists():
                self.contracts[dataset] = yaml.safe_load(path.read_text(encoding="utf-8"))

    def _init_registry(self) -> None:
        reg: dict[str, Any] = {}
        now = datetime.now(timezone.utc).isoformat()
        for dataset, contract in self.contracts.items():
            reg[dataset] = {
                "compatibility_mode": contract.get("compatibility_mode", "BACKWARD"),
                "active_version": 1,
                "versions": [
                    {
                        "version": 1,
                        "registered_at": now,
                        "schema": dict(contract.get("types", {})),
                        "required_columns": list(contract.get("required_columns", [])),
                        "notes": "Initial baseline contract v1.0.0",
                    }
                ],
            }
        self.registry_file.write_text(json.dumps(reg, indent=2), encoding="utf-8")

    def get(self, dataset: str) -> dict[str, Any]:
        if dataset not in self.contracts:
            raise KeyError(f"No data contract found for dataset '{dataset}'")
        return self.contracts[dataset]

    def _load_registry(self) -> dict[str, Any]:
        return json.loads(self.registry_file.read_text(encoding="utf-8"))

    def _save_registry(self, reg: dict[str, Any]) -> None:
        self.registry_file.write_text(json.dumps(reg, indent=2), encoding="utf-8")

    def check_and_map_columns(self, dataset: str, incoming_columns: list[str]) -> dict[str, Any]:
        """Map aliased/cased incoming columns to canonical contract names and detect schema drift."""
        contract = self.get(dataset)
        required = list(contract["required_columns"])
        aliases = contract.get("column_aliases", {})

        alias_lookup: dict[str, str] = {}
        for canonical in required:
            alias_lookup[canonical.lower()] = canonical
            for a in aliases.get(canonical, []):
                alias_lookup[a.lower()] = canonical

        rename_map: dict[str, str] = {}
        mapped_aliases: list[dict[str, str]] = []
        extra_columns: list[str] = []

        for raw_col in incoming_columns:
            norm = raw_col.strip().lower().replace(" ", "_").replace("-", "_")
            if norm in alias_lookup:
                canonical = alias_lookup[norm]
                rename_map[raw_col] = canonical
                if raw_col != canonical:
                    mapped_aliases.append({"incoming": raw_col, "canonical": canonical})
            else:
                extra_columns.append(raw_col)

        resolved_cols = set(rename_map.values())
        missing_required = [c for c in required if c not in resolved_cols]

        drift_detected = bool(missing_required or extra_columns or mapped_aliases)
        severity = "BREAKING" if missing_required else ("NON_BREAKING" if (extra_columns or mapped_aliases) else "NONE")

        return {
            "dataset": dataset,
            "rename_map": rename_map,
            "mapped_aliases": mapped_aliases,
            "extra_columns": extra_columns,
            "missing_required": missing_required,
            "drift_detected": drift_detected,
            "severity": severity,
            "compatible": len(missing_required) == 0,
        }

    def evolve_schema(self, dataset: str, new_schema: dict[str, str], required_columns: list[str], notes: str = "") -> dict[str, Any]:
        """Evaluate BACKWARD compatibility and register a new schema version if safe."""
        reg = self._load_registry()
        entry = reg[dataset]
        latest = entry["versions"][-1]
        old_schema: dict[str, str] = latest["schema"]
        old_required = set(latest["required_columns"])

        added = {k: v for k, v in new_schema.items() if k not in old_schema}
        removed = {k: v for k, v in old_schema.items() if k not in new_schema}
        type_changed = {
            k: {"from": old_schema[k], "to": new_schema[k]}
            for k in old_schema
            if k in new_schema and old_schema[k] != new_schema[k]
        }
        new_required_without_old = [c for c in added if c in required_columns]

        breaking_reasons: list[str] = []
        if removed:
            breaking_reasons.append(f"Removed columns: {sorted(removed.keys())}")
        if type_changed:
            breaking_reasons.append(f"Incompatible type changes: {type_changed}")
        if new_required_without_old:
            breaking_reasons.append(f"Added required columns (breaks old readers/writers): {new_required_without_old}")

        compatible = len(breaking_reasons) == 0
        if compatible:
            new_ver = int(entry["active_version"]) + 1
            entry["active_version"] = new_ver
            entry["versions"].append({
                "version": new_ver,
                "registered_at": datetime.now(timezone.utc).isoformat(),
                "schema": new_schema,
                "required_columns": required_columns,
                "notes": notes or "Backward-compatible schema evolution",
            })
            self._save_registry(reg)
            action = f"REGISTERED_V{new_ver}"
        else:
            action = "REJECTED_INCOMPATIBLE"

        return {
            "dataset": dataset,
            "compatibility_mode": entry["compatibility_mode"],
            "previous_version": latest["version"],
            "active_version": entry["active_version"],
            "compatible": compatible,
            "action": action,
            "added_columns": added,
            "removed_columns": removed,
            "type_changes": type_changed,
            "breaking_reasons": breaking_reasons,
        }
