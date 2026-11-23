"""Seal one immutable G00-G13 PASS receipt from reviewed local evidence.

The tool is deliberately offline.  It neither infers nor invents sign-off and
refuses to seal partial, unverified, uncovered, or unsealed executions.
"""
from __future__ import annotations

import argparse
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
from typing import Any

from scripts.verify.serial_acceptance import (
    FULL_SHA,
    MAX_DOCUMENT_BYTES,
    SHANGHAI,
    STAGES,
    StageGateError,
    canonical_bytes,
    digest,
)


def read_document(path: Path, *, schema: str | None = None) -> tuple[dict[str, Any], bytes]:
    try:
        if not 0 < path.stat().st_size <= MAX_DOCUMENT_BYTES:
            raise StageGateError("seal_document_size")
        payload = path.read_bytes()
        value = json.loads(payload)
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise StageGateError("seal_document_unreadable") from exc
    if not isinstance(value, dict):
        raise StageGateError("seal_document_object")
    if schema is not None and value.get("schema") != schema:
        raise StageGateError("seal_document_schema")
    return value, payload


def read_evidence_payload(path: Path, *, limit: int = 1024 * 1024) -> bytes:
    """Hash a bounded evidence file without assuming JSON versus JSONL format."""
    try:
        size = path.stat().st_size
        if not 0 < size <= limit:
            raise StageGateError("seal_evidence_size")
        return path.read_bytes()
    except OSError as exc:
        raise StageGateError("seal_evidence_unreadable") from exc


def _execution_passed(stage_id: str, result: dict[str, Any]) -> None:
    if result.get("execution_status") != "PASS" or result.get("evidence_sealed") is not True:
        raise StageGateError("execution_not_pass")
    if result.get("coverage_complete") is not True:
        raise StageGateError("coverage_not_complete")
    if result.get("market_correctness") != "PASS":
        raise StageGateError("market_correctness_not_pass")
    stated = result.get("stage_id")
    if stated not in (None, stage_id):
        raise StageGateError("result_stage_scope")
    stage_status = result.get("stage_status", result.get("g00_stage_status") if stage_id == "G00" else None)
    if stage_status != "PASS":
        raise StageGateError("stage_status_not_pass")
    if result.get("unpersisted_frames_lower_bound", 0) != 0:
        raise StageGateError("unpersisted_evidence")
    if result.get("errors") not in ({}, [], None):
        raise StageGateError("execution_errors")
    if stage_id == "G00" and result.get("g01_to_g14_authorized") is not True:
        raise StageGateError("g00_does_not_authorize_g01")


def build_receipt(
    *,
    stage_id: str,
    profile: dict[str, Any],
    result: dict[str, Any],
    case_report: dict[str, Any],
    signoffs: dict[str, Any],
    evidence_manifest_payload: bytes,
    protection_baseline_payload: bytes,
) -> dict[str, Any]:
    spec = STAGES.get(stage_id)
    if spec is None or spec.next_stage is None:
        raise StageGateError("receipt_stage_not_sealable")
    if profile.get("stage_id") != stage_id and not (
            stage_id == "G00" and profile.get("schema") == "acceptance_g00.v1"):
        raise StageGateError("profile_stage_scope")
    trade_date = profile.get("trade_date")
    if not isinstance(trade_date, str):
        raise StageGateError("profile_trade_date")
    _execution_passed(stage_id, result)
    canonical_profile_sha = digest(profile)
    legacy_g00_profile_sha = hashlib.sha256(
        json.dumps(profile, sort_keys=True).encode()
    ).hexdigest()
    if result.get("profile_sha256") not in {canonical_profile_sha, legacy_g00_profile_sha}:
        raise StageGateError("result_profile_digest")
    if case_report.get("stage_id") != stage_id or case_report.get("trade_date") != trade_date:
        raise StageGateError("case_report_scope")
    cases = case_report.get("required_case_results")
    if not isinstance(cases, dict) or set(cases) != set(spec.required_cases):
        raise StageGateError("case_report_cases")
    if any(value != "PASS" for value in cases.values()):
        raise StageGateError("case_report_not_pass")
    if signoffs.get("stage_id") != stage_id or signoffs.get("trade_date") != trade_date:
        raise StageGateError("signoff_scope")
    values = signoffs.get("signoffs")
    if not isinstance(values, dict) or set(values) != {"developer", "tester", "platform_owner"}:
        raise StageGateError("signoff_roles")
    if any(not isinstance(value, str) or not value.strip() for value in values.values()):
        raise StageGateError("signoff_references")
    completed = result.get("ended_at")
    if not isinstance(completed, str):
        raise StageGateError("result_completed_at")
    try:
        completed_at = datetime.fromisoformat(completed.replace("Z", "+00:00"))
    except ValueError as exc:
        raise StageGateError("result_completed_at") from exc
    if completed_at.tzinfo is None:
        raise StageGateError("result_completed_at")
    receipt = {
        "schema": "serial_acceptance_receipt.v1",
        "stage_id": stage_id,
        "trade_date": trade_date,
        "status": "PASS",
        "passed": True,
        "next_stage": spec.next_stage,
        "invalidated": False,
        "completed_at": completed_at.astimezone(SHANGHAI).isoformat(),
        "profile_sha256": canonical_profile_sha,
        "evidence_manifest_sha256": hashlib.sha256(evidence_manifest_payload).hexdigest(),
        "protection_baseline_sha256": hashlib.sha256(protection_baseline_payload).hexdigest(),
        "required_case_results": dict(cases),
        "signoffs": dict(values),
    }
    if spec.predecessor is not None:
        predecessor_sha = profile.get("predecessor_receipt_sha256")
        if not isinstance(predecessor_sha, str) or FULL_SHA.fullmatch(predecessor_sha) is None:
            raise StageGateError("profile_predecessor_receipt_sha256")
        receipt["predecessor_receipt_sha256"] = predecessor_sha
    return receipt


def write_receipt(path: Path, receipt: dict[str, Any]) -> str:
    sidecar = path.with_suffix(path.suffix + ".sha256")
    if path.exists() or sidecar.exists():
        raise StageGateError("receipt_refuse_overwrite")
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = canonical_bytes(receipt)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary_sidecar = sidecar.with_suffix(sidecar.suffix + ".tmp")
    digest_value = hashlib.sha256(payload).hexdigest()
    try:
        with temporary.open("xb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        with temporary_sidecar.open("x", encoding="ascii") as handle:
            handle.write(f"{digest_value}  {path.name}\n")
            handle.flush()
            os.fsync(handle.fileno())
        temporary.replace(path)
        temporary_sidecar.replace(sidecar)
    except Exception:
        temporary.unlink(missing_ok=True)
        temporary_sidecar.unlink(missing_ok=True)
        raise
    return digest_value


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", choices=tuple(STAGES), required=True)
    parser.add_argument("--profile", type=Path, required=True)
    parser.add_argument("--result", type=Path, required=True)
    parser.add_argument("--case-report", type=Path, required=True)
    parser.add_argument("--signoffs", type=Path, required=True)
    parser.add_argument("--evidence-manifest", type=Path, required=True)
    parser.add_argument("--protection-baseline", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    profile, _ = read_document(args.profile)
    result, _ = read_document(args.result)
    case_report, _ = read_document(args.case_report, schema="serial_acceptance_case_report.v1")
    signoffs, _ = read_document(args.signoffs, schema="serial_acceptance_signoffs.v1")
    manifest_payload = read_evidence_payload(args.evidence_manifest)
    baseline_payload = read_evidence_payload(args.protection_baseline)
    receipt = build_receipt(
        stage_id=args.stage,
        profile=profile,
        result=result,
        case_report=case_report,
        signoffs=signoffs,
        evidence_manifest_payload=manifest_payload,
        protection_baseline_payload=baseline_payload,
    )
    sha256 = write_receipt(args.output, receipt)
    print(json.dumps({"stage_id": args.stage, "status": "PASS", "next_stage": receipt["next_stage"],
                      "receipt": str(args.output), "receipt_sha256": sha256}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
