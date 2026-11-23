from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from scripts.verify import seal_serial_acceptance_stage as seal
from scripts.verify import serial_acceptance as s


def inputs(stage_id="G00"):
    spec = s.STAGES[stage_id]
    profile = {
        "schema": "acceptance_g00.v1" if stage_id == "G00" else "serial_acceptance_profile.v1",
        "stage_id": stage_id,
        "trade_date": "2026-10-19",
        "scope": "fixture",
    }
    if spec.predecessor is not None:
        profile["predecessor_receipt_sha256"] = "9" * 64
    result = {
        "stage_id": stage_id,
        "execution_status": "PASS",
        "evidence_sealed": True,
        "coverage_complete": True,
        "market_correctness": "PASS",
        "stage_status": "PASS",
        "g00_stage_status": "PASS",
        "g01_to_g14_authorized": True,
        "unpersisted_frames_lower_bound": 0,
        "errors": {},
        "ended_at": "2026-10-19T03:31:00+00:00",
        "profile_sha256": s.digest(profile),
    }
    cases = {
        "schema": "serial_acceptance_case_report.v1",
        "stage_id": stage_id,
        "trade_date": "2026-10-19",
        "required_case_results": {case: "PASS" for case in spec.required_cases},
    }
    signoffs = {
        "schema": "serial_acceptance_signoffs.v1",
        "stage_id": stage_id,
        "trade_date": "2026-10-19",
        "signoffs": {"developer": "dev-42", "tester": "test-42", "platform_owner": "owner-42"},
    }
    return profile, result, cases, signoffs


def build(stage_id="G00"):
    profile, result, cases, signoffs = inputs(stage_id)
    return seal.build_receipt(
        stage_id=stage_id,
        profile=profile,
        result=result,
        case_report=cases,
        signoffs=signoffs,
        evidence_manifest_payload=b'{"manifest":true}\n',
        protection_baseline_payload=b'{"protected":true}\n',
    )


def test_pass_receipt_round_trips_through_next_stage_gate(tmp_path):
    receipt = build("G00")
    path = tmp_path / "g00-pass.json"
    sha = seal.write_receipt(path, receipt)
    checked = s.verify_receipt(path, stage_id="G00", expected_sha256=sha)
    assert checked["next_stage"] == "G01"
    assert checked["completed_at"] == "2026-10-19T11:31:00+08:00"


@pytest.mark.parametrize("field,value,error", [
    ("execution_status", "FAIL", "execution_not_pass"),
    ("evidence_sealed", False, "execution_not_pass"),
    ("coverage_complete", False, "coverage_not_complete"),
    ("market_correctness", "UNVERIFIED", "market_correctness_not_pass"),
    ("stage_status", "UNVERIFIED", "stage_status_not_pass"),
    ("unpersisted_frames_lower_bound", 1, "unpersisted_evidence"),
    ("errors", {"route": 1}, "execution_errors"),
    ("g01_to_g14_authorized", False, "g00_does_not_authorize_g01"),
])
def test_partial_or_unverified_g00_cannot_be_sealed(field, value, error):
    profile, result, cases, signoffs = inputs()
    result[field] = value
    with pytest.raises(s.StageGateError, match=error):
        seal.build_receipt(stage_id="G00", profile=profile, result=result,
                           case_report=cases, signoffs=signoffs,
                           evidence_manifest_payload=b"{}", protection_baseline_payload=b"{}")


def test_missing_case_and_fake_signoff_are_rejected():
    profile, result, cases, signoffs = inputs()
    cases["required_case_results"].pop("real_market_capacity")
    with pytest.raises(s.StageGateError, match="case_report_cases"):
        seal.build_receipt(stage_id="G00", profile=profile, result=result,
                           case_report=cases, signoffs=signoffs,
                           evidence_manifest_payload=b"{}", protection_baseline_payload=b"{}")
    profile, result, cases, signoffs = inputs()
    signoffs["signoffs"]["tester"] = ""
    with pytest.raises(s.StageGateError, match="signoff_references"):
        seal.build_receipt(stage_id="G00", profile=profile, result=result,
                           case_report=cases, signoffs=signoffs,
                           evidence_manifest_payload=b"{}", protection_baseline_payload=b"{}")


def test_profile_digest_mismatch_and_overwrite_are_rejected(tmp_path):
    profile, result, cases, signoffs = inputs()
    result["profile_sha256"] = "f" * 64
    with pytest.raises(s.StageGateError, match="result_profile_digest"):
        seal.build_receipt(stage_id="G00", profile=profile, result=result,
                           case_report=cases, signoffs=signoffs,
                           evidence_manifest_payload=b"{}", protection_baseline_payload=b"{}")
    path = tmp_path / "receipt.json"
    seal.write_receipt(path, build())
    with pytest.raises(s.StageGateError, match="receipt_refuse_overwrite"):
        seal.write_receipt(path, build())


def test_main_reads_only_bounded_local_documents(tmp_path, capsys):
    profile, result, cases, signoffs = inputs()
    values = {
        "profile.json": profile,
        "result.json": result,
        "cases.json": cases,
        "signoffs.json": signoffs,
        "manifest.json": {"manifest": True},
        "baseline.json": {"protected": True},
    }
    for name, value in values.items():
        (tmp_path / name).write_text(json.dumps(value), encoding="utf-8")
    output = tmp_path / "receipt.json"
    assert seal.main([
        "--stage", "G00", "--profile", str(tmp_path / "profile.json"),
        "--result", str(tmp_path / "result.json"), "--case-report", str(tmp_path / "cases.json"),
        "--signoffs", str(tmp_path / "signoffs.json"),
        "--evidence-manifest", str(tmp_path / "manifest.json"),
        "--protection-baseline", str(tmp_path / "baseline.json"), "--output", str(output),
    ]) == 0
    assert json.loads(capsys.readouterr().out)["next_stage"] == "G01"
    assert output.exists() and output.with_suffix(".json.sha256").exists()


def test_jsonl_manifest_and_legacy_g00_profile_hash_are_supported(tmp_path):
    profile, result, cases, signoffs = inputs()
    result["profile_sha256"] = hashlib.sha256(
        json.dumps(profile, sort_keys=True).encode()
    ).hexdigest()
    manifest = tmp_path / "manifest.jsonl"
    manifest.write_text('{"shard":1}\n{"shard":2}\n', encoding="utf-8")
    receipt = seal.build_receipt(stage_id="G00", profile=profile, result=result,
                                 case_report=cases, signoffs=signoffs,
                                 evidence_manifest_payload=seal.read_evidence_payload(manifest),
                                 protection_baseline_payload=b"{}")
    assert receipt["profile_sha256"] == s.digest(profile)


def test_non_g00_receipt_binds_exact_predecessor():
    receipt = build("G01")
    assert receipt["predecessor_receipt_sha256"] == "9" * 64
    profile, result, cases, signoffs = inputs("G01")
    profile["predecessor_receipt_sha256"] = "missing"
    result["profile_sha256"] = s.digest(profile)
    with pytest.raises(s.StageGateError, match="profile_predecessor_receipt_sha256"):
        seal.build_receipt(stage_id="G01", profile=profile, result=result,
                           case_report=cases, signoffs=signoffs,
                           evidence_manifest_payload=b"{}", protection_baseline_payload=b"{}")
