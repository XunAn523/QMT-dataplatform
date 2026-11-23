from __future__ import annotations

from dataclasses import asdict
from datetime import datetime
import hashlib
import json
from pathlib import Path

import pytest

from scripts.verify import serial_acceptance as s


def write_json(path: Path, value: dict) -> str:
    payload = s.canonical_bytes(value)
    path.write_bytes(payload)
    digest = hashlib.sha256(payload).hexdigest()
    path.with_suffix(path.suffix + ".sha256").write_text(f"{digest}  {path.name}\n", encoding="ascii")
    return digest


def receipt(stage_id="G00"):
    spec = s.STAGES[stage_id]
    value = {
        "schema": "serial_acceptance_receipt.v1",
        "stage_id": stage_id,
        "trade_date": "2026-10-19",
        "status": "PASS",
        "passed": True,
        "next_stage": spec.next_stage,
        "invalidated": False,
        "completed_at": "2026-10-19T11:31:00+08:00",
        "profile_sha256": "1" * 64,
        "evidence_manifest_sha256": "2" * 64,
        "protection_baseline_sha256": "3" * 64,
        "required_case_results": {name: "PASS" for name in spec.required_cases},
        "signoffs": {"developer": "dev-record", "tester": "test-record", "platform_owner": "owner-record"},
    }
    if spec.predecessor is not None:
        value["predecessor_receipt_sha256"] = "9" * 64
    return value


def profile(predecessor_sha: str, stage_id="G01"):
    value = s.profile_template(stage_id)
    value.update(
        trade_date="2026-10-19",
        approval_reference="ticket-accepted",
        start="2026-10-19T09:15:00+08:00",
        end="2026-10-19T11:30:00+08:00",
        predecessor_receipt_sha256=predecessor_sha,
    )
    return value


def test_stage_chain_is_complete_and_strictly_serial():
    assert list(s.STAGES) == [f"G{index:02d}" for index in range(15)]
    for index, spec in enumerate(s.STAGES.values()):
        assert spec.predecessor == (None if index == 0 else f"G{index - 1:02d}")
        assert spec.next_stage == (None if index == 14 else f"G{index + 1:02d}")
        assert 1 <= spec.max_connections <= 4
        assert spec.required_cases


def test_template_is_no_authority_and_hash_binds_stage_definition(tmp_path):
    value = s.profile_template("G01")
    assert value["approval_reference"] == "FILL-BEFORE-EXECUTION"
    assert value["production_mutations"] is False and value["read_only"] is True
    assert value["contract"]["stage_spec_sha256"] == s.digest(asdict(s.STAGES["G01"]))
    target = tmp_path / "g01.json"
    assert s.main(["--stage", "G01", "--write-template", str(target)]) == 0
    with pytest.raises(s.StageGateError, match="refuse_overwrite"):
        s.main(["--stage", "G01", "--write-template", str(target)])


def test_g01_requires_exact_g00_pass_receipt(tmp_path):
    predecessor = tmp_path / "g00-receipt.json"
    receipt_sha = write_json(predecessor, receipt())
    profile_path = tmp_path / "g01-profile.json"
    profile_path.write_text(json.dumps(profile(receipt_sha)), encoding="utf-8")
    value = s.validate_profile(profile_path, stage_id="G01", predecessor_receipt=predecessor,
                               execute=True, now=datetime.fromisoformat("2026-10-19T09:15:00+08:00"))
    assert value["predecessor_receipt"]["receipt_sha256"] == receipt_sha
    assert value["profile_sha256"] == s.digest(profile(receipt_sha))


@pytest.mark.parametrize("mutation,error", [
    (lambda value: value.update(status="UNVERIFIED", passed=False), "predecessor_not_pass"),
    (lambda value: value["required_case_results"].update(real_market_capacity="UNVERIFIED"),
     "receipt_cases_not_pass"),
    (lambda value: value.update(next_stage="G02"), "receipt_transition"),
    (lambda value: value.update(invalidated=True), "receipt_transition"),
    (lambda value: value["signoffs"].update(tester=""), "receipt_signoffs"),
])
def test_receipt_fails_closed(tmp_path, mutation, error):
    value = receipt()
    mutation(value)
    path = tmp_path / "receipt.json"
    sha = write_json(path, value)
    with pytest.raises(s.StageGateError, match=error):
        s.verify_receipt(path, stage_id="G00", expected_sha256=sha)


def test_tampered_receipt_and_wrong_digest_are_rejected(tmp_path):
    path = tmp_path / "receipt.json"
    sha = write_json(path, receipt())
    path.write_bytes(path.read_bytes() + b" ")
    with pytest.raises(s.StageGateError, match="receipt_sidecar"):
        s.verify_receipt(path, stage_id="G00", expected_sha256=sha)
    path.unlink(); path.with_suffix(".json.sha256").unlink()
    write_json(path, receipt())
    with pytest.raises(s.StageGateError, match="predecessor_digest_mismatch"):
        s.verify_receipt(path, stage_id="G00", expected_sha256="f" * 64)


@pytest.mark.parametrize("change,error", [
    ({"read_only": False}, "profile_safety"),
    ({"production_mutations": True}, "profile_approval"),
    ({"symbols": ["688008.SH"]}, "profile_symbols"),
    ({"symbols": ["601318.SH", "601318.SH"]}, "profile_symbols"),
])
def test_profile_rejects_unsafe_scope(tmp_path, change, error):
    predecessor = tmp_path / "receipt.json"
    sha = write_json(predecessor, receipt())
    value = profile(sha); value.update(change)
    path = tmp_path / "profile.json"; path.write_text(json.dumps(value), encoding="utf-8")
    with pytest.raises(s.StageGateError, match=error):
        s.validate_profile(path, stage_id="G01", predecessor_receipt=predecessor, execute=False)


def test_profile_rejects_skip_and_outside_window(tmp_path):
    predecessor = tmp_path / "receipt.json"
    sha = write_json(predecessor, receipt("G01"))
    value = profile(sha, "G02")
    path = tmp_path / "profile.json"; path.write_text(json.dumps(value), encoding="utf-8")
    with pytest.raises(s.StageGateError, match="outside_approved_window"):
        s.validate_profile(path, stage_id="G02", predecessor_receipt=predecessor, execute=True,
                           now=datetime.fromisoformat("2026-10-19T12:00:00+08:00"))
    with pytest.raises(s.StageGateError, match="profile_scope"):
        s.validate_profile(path, stage_id="G01", predecessor_receipt=predecessor, execute=False)


def test_plan_mode_does_not_read_files_or_network(capsys):
    assert s.main(["--stage", "G14"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["mode"] == "PLAN_NO_NETWORK"
    assert result["next_stage"] is None


def test_full_receipt_chain_is_digest_linked(tmp_path):
    paths = []
    previous_sha = None
    for stage_id in ("G00", "G01", "G02"):
        value = receipt(stage_id)
        if previous_sha is not None:
            value["predecessor_receipt_sha256"] = previous_sha
        path = tmp_path / f"{stage_id}.json"
        previous_sha = write_json(path, value)
        paths.append(path)
    checked = s.verify_receipt_chain(paths, final_stage="G02")
    assert [value["stage_id"] for value in checked] == ["G00", "G01", "G02"]
    bad = json.loads(paths[-1].read_text())
    bad["predecessor_receipt_sha256"] = "f" * 64
    write_json(paths[-1], bad)
    with pytest.raises(s.StageGateError, match="receipt_chain_link"):
        s.verify_receipt_chain(paths, final_stage="G02")
