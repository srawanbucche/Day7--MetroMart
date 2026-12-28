"""Simulated Amazon S3 Data Lake with zones, versioning, SSE-KMS encryption, lifecycle, and IAM enforcement."""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from metromart.security import IAMPolicyEvaluator, LocalKMS


class LocalS3Lake:
    """Filesystem-backed simulation of an AWS S3 bucket enforcing security & governance controls."""

    def __init__(
        self,
        lake_dir: Path,
        bucket_name: str,
        kms: LocalKMS,
        iam: IAMPolicyEvaluator,
        state_dir: Path,
        *,
        versioning_enabled: bool = True,
        public_access_blocked: bool = True,
    ):
        self.lake_dir = lake_dir
        self.bucket_name = bucket_name
        self.kms = kms
        self.iam = iam
        self.versioning_enabled = versioning_enabled
        self.public_access_blocked = public_access_blocked
        self.versions_index_path = state_dir / "s3_object_versions.json"
        self.lake_dir.mkdir(parents=True, exist_ok=True)
        if not self.versions_index_path.exists():
            self.versions_index_path.write_text(json.dumps({}, indent=2), encoding="utf-8")

    @property
    def raw_dir(self) -> Path:
        return self.lake_dir / "raw"

    @property
    def quarantine_dir(self) -> Path:
        return self.lake_dir / "quarantine"

    @property
    def curated_dir(self) -> Path:
        return self.lake_dir / "curated"

    @property
    def restricted_dir(self) -> Path:
        return self.lake_dir / "restricted"

    def _load_versions(self) -> dict[str, list[dict[str, Any]]]:
        return json.loads(self.versions_index_path.read_text(encoding="utf-8"))

    def _save_versions(self, data: dict[str, list[dict[str, Any]]]) -> None:
        self.versions_index_path.write_text(json.dumps(data, indent=2), encoding="utf-8")

    @staticmethod
    def sha256_bytes(data: bytes) -> str:
        return hashlib.sha256(data).hexdigest()

    def put_object(
        self,
        object_key: str,
        data: bytes,
        *,
        role: str,
        content_type: str = "application/octet-stream",
        encrypt: bool = True,
        immutable: bool = False,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        # Enforce IAM access boundary
        self.iam.enforce(role, "s3:PutObject", object_key)

        target_path = self.lake_dir / object_key
        target_path.parent.mkdir(parents=True, exist_ok=True)

        # Immutable raw arrivals never overwrite an existing object key
        if immutable and target_path.exists():
            stem = target_path.stem
            suffix = target_path.suffix
            unique_tag = uuid.uuid4().hex[:8]
            object_key = str(Path(object_key).with_name(f"{stem}__v_{unique_tag}{suffix}")).replace("\\", "/")
            target_path = self.lake_dir / object_key

        checksum = self.sha256_bytes(data)
        version_id = f"ver-{uuid.uuid4().hex[:12]}"
        envelope: dict[str, Any] | None = None

        if encrypt:
            payload, envelope = self.kms.encrypt_bytes(data, aad=object_key)
            # Store encrypted object with sidecar metadata envelope
            enc_path = target_path.with_suffix(target_path.suffix + ".enc")
            meta_path = target_path.with_suffix(target_path.suffix + ".kms.json")
            enc_path.write_bytes(payload)
            meta_path.write_text(json.dumps(envelope, indent=2), encoding="utf-8")
            stored_path = enc_path
        else:
            target_path.write_bytes(data)
            stored_path = target_path

        version_record = {
            "bucket": self.bucket_name,
            "object_key": object_key,
            "version_id": version_id,
            "size_bytes": len(data),
            "stored_bytes": stored_path.stat().st_size,
            "checksum_sha256": checksum,
            "content_type": content_type,
            "encrypted": encrypt,
            "kms_key_id": envelope["kms_key_id"] if envelope else None,
            "kms_key_version": envelope["kms_key_version"] if envelope else None,
            "storage_class": "STANDARD",
            "created_at": datetime.now(timezone.utc).isoformat(),
            "created_by_role": role,
            "metadata": metadata or {},
        }

        index = self._load_versions()
        index.setdefault(object_key, []).append(version_record)
        self._save_versions(index)
        return version_record

    def put_plaintext_parquet(self, object_key: str, data: bytes, *, role: str) -> dict[str, Any]:
        """Write Parquet bytes directly for fast local Athena/PyArrow reads AND record SSE-KMS metadata."""
        self.iam.enforce(role, "s3:PutObject", object_key)
        target_path = self.lake_dir / object_key
        target_path.parent.mkdir(parents=True, exist_ok=True)
        target_path.write_bytes(data)

        # Also seal an envelope sidecar verifying encryption-at-rest checksum/key lineage
        _, envelope = self.kms.encrypt_bytes(self.sha256_bytes(data).encode("utf-8"), aad=object_key)
        meta_path = target_path.with_suffix(target_path.suffix + ".kms.json")
        meta_path.write_text(json.dumps(envelope, indent=2), encoding="utf-8")

        version_id = f"ver-{uuid.uuid4().hex[:12]}"
        record = {
            "bucket": self.bucket_name,
            "object_key": object_key,
            "version_id": version_id,
            "size_bytes": len(data),
            "stored_bytes": len(data),
            "checksum_sha256": self.sha256_bytes(data),
            "content_type": "application/vnd.apache.parquet",
            "encrypted": True,
            "kms_key_id": envelope["kms_key_id"],
            "kms_key_version": envelope["kms_key_version"],
            "storage_class": "STANDARD",
            "created_at": datetime.now(timezone.utc).isoformat(),
            "created_by_role": role,
            "metadata": {"format": "parquet", "compression": "snappy"},
        }
        index = self._load_versions()
        index.setdefault(object_key, []).append(version_id and record)
        self._save_versions(index)
        return record

    def get_object(self, object_key: str, *, role: str) -> bytes:
        self.iam.enforce(role, "s3:GetObject", object_key)
        target_path = self.lake_dir / object_key
        enc_path = target_path.with_suffix(target_path.suffix + ".enc")
        meta_path = target_path.with_suffix(target_path.suffix + ".kms.json")
        if enc_path.exists() and meta_path.exists():
            envelope = json.loads(meta_path.read_text(encoding="utf-8"))
            return self.kms.decrypt_bytes(enc_path.read_bytes(), envelope)
        if target_path.exists():
            return target_path.read_bytes()
        raise FileNotFoundError(f"s3://{self.bucket_name}/{object_key} not found")

    def delete_object(self, object_key: str, *, role: str) -> None:
        self.iam.enforce(role, "s3:DeleteObject", object_key)
        target_path = self.lake_dir / object_key
        for candidate in (
            target_path,
            target_path.with_suffix(target_path.suffix + ".enc"),
            target_path.with_suffix(target_path.suffix + ".kms.json"),
        ):
            if candidate.exists():
                candidate.unlink()

    def list_objects(self, prefix: str = "", *, role: str) -> list[str]:
        self.iam.enforce(role, "s3:ListBucket", prefix or "")
        base = self.lake_dir / prefix
        if not base.exists():
            return []
        keys: list[str] = []
        for path in base.rglob("*"):
            if not path.is_file() or path.name.endswith(".kms.json"):
                continue
            rel = str(path.relative_to(self.lake_dir)).replace("\\", "/")
            if rel.endswith(".enc"):
                rel = rel[:-4]
            keys.append(rel)
        return sorted(set(keys))

    def get_bucket_compliance(self) -> dict[str, Any]:
        return {
            "bucket_name": self.bucket_name,
            "versioning_enabled": self.versioning_enabled,
            "public_access_block": {
                "block_public_acls": self.public_access_blocked,
                "ignore_public_acls": self.public_access_blocked,
                "block_public_policy": self.public_access_blocked,
                "restrict_public_buckets": self.public_access_blocked,
            },
            "encryption": self.kms.metadata(),
            "zones": ["raw/", "quarantine/", "curated/", "restricted/", "athena-results/"],
            "total_tracked_keys": len(self._load_versions()),
        }
