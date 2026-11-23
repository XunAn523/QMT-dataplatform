"""Sealed ACK contract shared by Linux publisher and Windows consumer."""
from __future__ import annotations

import hashlib
import json
from typing import Mapping


ACK_CONTRACT = "qmt_daily_ack_v2"


def canonical_sha256(value: Mapping[str, object]) -> str:
    payload = json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def build_ack(record: Mapping[str, object], generated_at: str) -> dict[str, object]:
    evidence = record.get("audit_evidence")
    if not isinstance(evidence, Mapping):
        raise ValueError("ACK_READY record has no audit evidence")
    if (record.get("status") != "ACK_READY"
            or evidence.get("status") != "PASS"
            or evidence.get("ack_state") != "ACK_READY"
            or evidence.get("ack_eligible") is not True
            or evidence.get("run_id") != record.get("run_id")):
        raise ValueError("ACK_READY audit evidence is inconsistent")
    evidence_value = dict(evidence)
    return {
        "schema_version": 2,
        "contract": ACK_CONTRACT,
        "run_id": record["run_id"],
        "target_trade_date": record["target_trade_date"],
        "manifest_sha256": record["manifest_sha256"],
        "published_state": "PUBLISHED",
        "audit_status": "PASS",
        "ack_state": "ACK_READY",
        "audit_evidence_sha256": canonical_sha256(evidence_value),
        "audit_evidence": evidence_value,
        "generated_at": generated_at,
    }


def validate_ack(
    ack: Mapping[str, object], *, run_id: str,
    target_trade_date: str, manifest_sha256: str,
) -> None:
    evidence = ack.get("audit_evidence")
    if (ack.get("schema_version") != 2
            or ack.get("contract") != ACK_CONTRACT
            or ack.get("run_id") != run_id
            or ack.get("target_trade_date") != target_trade_date
            or ack.get("manifest_sha256") != manifest_sha256
            or ack.get("published_state") != "PUBLISHED"
            or ack.get("audit_status") != "PASS"
            or ack.get("ack_state") != "ACK_READY"
            or not isinstance(evidence, Mapping)
            or ack.get("audit_evidence_sha256") != canonical_sha256(dict(evidence))
            or evidence.get("run_id") != run_id
            or evidence.get("status") != "PASS"
            or evidence.get("ack_state") != "ACK_READY"
            or evidence.get("ack_eligible") is not True):
        raise ValueError("sealed ACK identity or audit evidence mismatch")
