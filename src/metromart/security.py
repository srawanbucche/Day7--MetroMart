"""Security & Governance layer: KMS envelope encryption, IAM policy evaluation, PII masking, secret scanning."""

from __future__ import annotations

import base64
import fnmatch
import hashlib
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from cryptography.hazmat.primitives.ciphers.aead import AESGCM


class PermissionDeniedError(PermissionError):
    """Raised when an IAM/S3/KMS policy denies an action."""

    def __init__(self, message: str, evaluation: dict[str, Any]):
        super().__init__(message)
        self.evaluation = evaluation


class LocalKMS:
    """Simulates AWS KMS SSE-KMS encryption at rest using real AES-256-GCM and key rotation."""

    def __init__(self, keyring_file: Path, key_alias: str = "alias/metromart-datalake-key"):
        self.keyring_file = keyring_file
        self.key_alias = key_alias
        self.keyring_file.parent.mkdir(parents=True, exist_ok=True)
        if not self.keyring_file.exists():
            self._init_keyring()

    def _init_keyring(self) -> None:
        key_bytes = os.urandom(32)
        now = datetime.now(timezone.utc).isoformat()
        state = {
            "key_alias": self.key_alias,
            "rotation_enabled": True,
            "rotation_period_days": 365,
            "active_version": 1,
            "versions": {
                "1": {
                    "key_id": "kms-v1-metromart",
                    "created_at": now,
                    "status": "ENABLED",
                    "algorithm": "AES-256-GCM",
                    "material_b64": base64.b64encode(key_bytes).decode("ascii"),
                }
            },
        }
        self._save(state)

    def _load(self) -> dict[str, Any]:
        return json.loads(self.keyring_file.read_text(encoding="utf-8"))

    def _save(self, state: dict[str, Any]) -> None:
        self.keyring_file.write_text(json.dumps(state, indent=2), encoding="utf-8")

    def rotate_key(self) -> dict[str, Any]:
        """Simulates annual KMS key rotation while preserving old versions for decryption."""
        state = self._load()
        new_version = int(state["active_version"]) + 1
        key_bytes = os.urandom(32)
        now = datetime.now(timezone.utc).isoformat()
        state["active_version"] = new_version
        state["versions"][str(new_version)] = {
            "key_id": f"kms-v{new_version}-metromart",
            "created_at": now,
            "status": "ENABLED",
            "algorithm": "AES-256-GCM",
            "material_b64": base64.b64encode(key_bytes).decode("ascii"),
        }
        self._save(state)
        return {
            "key_alias": self.key_alias,
            "active_version": new_version,
            "key_id": f"kms-v{new_version}-metromart",
            "rotated_at": now,
            "total_versions": len(state["versions"]),
        }

    def metadata(self) -> dict[str, Any]:
        state = self._load()
        active = state["versions"][str(state["active_version"])]
        return {
            "key_alias": state["key_alias"],
            "active_version": state["active_version"],
            "active_key_id": active["key_id"],
            "algorithm": active["algorithm"],
            "rotation_enabled": state["rotation_enabled"],
            "rotation_period_days": state["rotation_period_days"],
            "total_versions": len(state["versions"]),
        }

    def encrypt_bytes(self, plaintext: bytes, aad: str = "") -> tuple[bytes, dict[str, Any]]:
        """Encrypt bytes using AES-256-GCM envelope with active KMS key version."""
        state = self._load()
        version = str(state["active_version"])
        key_info = state["versions"][version]
        key = base64.b64decode(key_info["material_b64"])
        nonce = os.urandom(12)
        aesgcm = AESGCM(key)
        ciphertext = aesgcm.encrypt(nonce, plaintext, aad.encode("utf-8") if aad else None)
        envelope = {
            "sse_algorithm": "aws:kms",
            "kms_key_alias": self.key_alias,
            "kms_key_id": key_info["key_id"],
            "kms_key_version": int(version),
            "cipher": "AES-256-GCM",
            "nonce_b64": base64.b64encode(nonce).decode("ascii"),
            "aad": aad,
        }
        return ciphertext, envelope

    def decrypt_bytes(self, ciphertext: bytes, envelope: dict[str, Any]) -> bytes:
        """Decrypt bytes using the KMS key version recorded in the object envelope."""
        state = self._load()
        version = str(envelope["kms_key_version"])
        key_info = state["versions"][version]
        key = base64.b64decode(key_info["material_b64"])
        nonce = base64.b64decode(envelope["nonce_b64"])
        aad = envelope.get("aad", "")
        aesgcm = AESGCM(key)
        return aesgcm.decrypt(nonce, ciphertext, aad.encode("utf-8") if aad else None)


class IAMPolicyEvaluator:
    """Evaluates IAM JSON policies (Explicit Deny > Allow > Implicit Deny) with audit logging."""

    ROLE_POLICY_FILES = {
        "MetroMartIngestionRole": "iam_ingestion_role.json",
        "MetroMartTransformRole": "iam_transform_role.json",
        "MetroMartAnalyticsRole": "iam_analytics_role.json",
        "MetroMartOpsRole": "iam_ops_role.json",
    }

    def __init__(self, policies_dir: Path, audit_log_file: Path, bucket_name: str = "metromart-datalake-dev"):
        self.policies_dir = policies_dir
        self.audit_log_file = audit_log_file
        self.bucket_name = bucket_name
        self.audit_log_file.parent.mkdir(parents=True, exist_ok=True)
        self._policies: dict[str, dict[str, Any]] = {}
        self._load_all()

    def _load_all(self) -> None:
        for role, filename in self.ROLE_POLICY_FILES.items():
            p = self.policies_dir / filename
            if p.exists():
                self._policies[role] = json.loads(p.read_text(encoding="utf-8"))

    @staticmethod
    def _matches(pattern: str, value: str) -> bool:
        return fnmatch.fnmatchcase(value, pattern)

    @classmethod
    def _action_matches(cls, stmt_actions: str | list[str], requested_action: str) -> bool:
        actions = [stmt_actions] if isinstance(stmt_actions, str) else stmt_actions
        return any(cls._matches(a.lower(), requested_action.lower()) for a in actions)

    @classmethod
    def _resource_matches(cls, stmt_resources: str | list[str], requested_resource: str) -> bool:
        resources = [stmt_resources] if isinstance(stmt_resources, str) else stmt_resources
        return any(cls._matches(r, requested_resource) for r in resources)

    def evaluate(self, role: str, action: str, object_key: str, *, log: bool = True) -> dict[str, Any]:
        resource_arn = f"arn:aws:s3:::{self.bucket_name}/{object_key.lstrip('/')}" if not object_key.startswith("arn:") else object_key
        policy = self._policies.get(role)
        decision = "IMPLICIT_DENY"
        matched_sid = None
        reason = f"No Allow statement found for role={role}, action={action}, resource={resource_arn}"

        if policy is None:
            decision = "IMPLICIT_DENY"
            reason = f"Unknown IAM role: {role}"
        else:
            statements = policy.get("Statement", [])
            # Explicit Deny always wins
            for stmt in statements:
                if stmt.get("Effect") == "Deny":
                    if self._action_matches(stmt.get("Action", []), action) and self._resource_matches(stmt.get("Resource", []), resource_arn):
                        decision = "EXPLICIT_DENY"
                        matched_sid = stmt.get("Sid")
                        reason = f"Explicitly denied by IAM policy statement '{matched_sid}'"
                        break
            if decision != "EXPLICIT_DENY":
                for stmt in statements:
                    if stmt.get("Effect") == "Allow":
                        if self._action_matches(stmt.get("Action", []), action) and self._resource_matches(stmt.get("Resource", []), resource_arn):
                            decision = "ALLOW"
                            matched_sid = stmt.get("Sid")
                            reason = f"Allowed by IAM policy statement '{matched_sid}'"
                            break

        result = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "role": role,
            "action": action,
            "resource": resource_arn,
            "decision": decision,
            "allowed": decision == "ALLOW",
            "matched_sid": matched_sid,
            "reason": reason,
        }
        if log:
            with self.audit_log_file.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(result) + "\n")
        return result

    def enforce(self, role: str, action: str, object_key: str) -> dict[str, Any]:
        result = self.evaluate(role, action, object_key, log=True)
        if not result["allowed"]:
            raise PermissionDeniedError(
                f"AccessDenied: {role} is not authorized to perform {action} on {result['resource']} ({result['decision']}: {result['matched_sid']})",
                evaluation=result,
            )
        return result


def mask_email(email: str | None) -> str:
    """Mask email for general analytics exposure (e.g., a***t@example.com)."""
    if not email or "@" not in str(email):
        return "***"
    local, domain = str(email).strip().split("@", 1)
    if len(local) <= 2:
        masked_local = local[0] + "***"
    else:
        masked_local = f"{local[0]}***{local[-1]}"
    return f"{masked_local}@{domain}"


def hash_pii(value: str | None, salt: str) -> str:
    """Deterministic salted SHA-256 token for privacy-preserving joins."""
    if not value:
        return ""
    return hashlib.sha256(f"{salt}:{str(value).strip().lower()}".encode("utf-8")).hexdigest()[:24]


def scan_for_hardcoded_secrets(project_root: Path) -> dict[str, Any]:
    """Verify repository contains no AWS access keys, private keys, or hardcoded secrets."""
    patterns = {
        "aws_access_key_id": re.compile(r"AKIA[0-9A-Z]{16}"),
        "aws_secret_assignment": re.compile(r"aws_secret_access_key\s*=\s*['\"][^'\"]{16,}['\"]", re.I),
        "private_key_block": re.compile(r"-----BEGIN (?:RSA|EC|DSA|OPENSSH) PRIVATE KEY-----"),
    }
    findings: list[dict[str, Any]] = []
    scanned_files = 0
    skip_dirs = {".git", "__pycache__", "lake", "landing", "state", "evidence", "reports", ".pytest_cache"}
    include_exts = {".py", ".yaml", ".yml", ".json", ".sql", ".tf", ".md", ".txt", ".toml"}

    for path in project_root.rglob("*"):
        if any(part in skip_dirs for part in path.parts):
            continue
        if not path.is_file() or path.suffix.lower() not in include_exts:
            continue
        scanned_files += 1
        try:
            text = path.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue
        for rule_name, regex in patterns.items():
            for match in regex.finditer(text):
                findings.append({
                    "file": str(path.relative_to(project_root)),
                    "rule": rule_name,
                    "snippet": match.group(0)[:20] + "...",
                })

    return {
        "scanned_at": datetime.now(timezone.utc).isoformat(),
        "scanned_files": scanned_files,
        "findings_count": len(findings),
        "status": "PASS" if len(findings) == 0 else "FAIL",
        "findings": findings,
    }
