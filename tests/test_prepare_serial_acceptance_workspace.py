import hashlib
import json

import pytest

from scripts.verify import prepare_serial_acceptance_workspace as prepare
from scripts.verify import serial_acceptance as serial


def test_workspace_contains_all_post_g00_stages_and_hashes(tmp_path):
    output = tmp_path / "prepared"
    plan = prepare.build_workspace(output)
    assert [item["stage_id"] for item in plan["stages"]] == [f"G{n:02d}" for n in range(1, 15)]
    assert plan["first_executable_after_g00_pass"] == "G01"
    assert plan["production_mutations"] is False
    for item in plan["stages"]:
        payload = (output / item["profile_template"]).read_bytes()
        assert hashlib.sha256(payload).hexdigest() == item["profile_template_sha256"]
        profile = json.loads(payload)
        assert profile["stage_id"] == item["stage_id"]
        assert profile["predecessor_receipt_sha256"] == "FILL-64-HEX-SHA256"
        assert item["execute_authorized"] is False
    plan_payload = (output / "plan.json").read_bytes()
    assert (output / "plan.json.sha256").read_text().split()[0] == hashlib.sha256(plan_payload).hexdigest()


def test_only_g01_to_g05_claim_dedicated_collector(tmp_path):
    stages = prepare.build_workspace(tmp_path / "prepared")["stages"]
    assert [item["stage_id"] for item in stages if item["preparation_status"] == "collector_prepared"] == [
        "G01", "G02", "G03", "G04", "G05",
    ]
    assert all(item["preparation_status"] == "profile_and_gate_prepared" for item in stages[5:])


def test_workspace_refuses_overwrite(tmp_path):
    output = tmp_path / "prepared"
    prepare.build_workspace(output)
    with pytest.raises(FileExistsError, match="refusing to overwrite"):
        prepare.build_workspace(output)


def test_main_is_local_only(capsys, tmp_path):
    output = tmp_path / "prepared"
    assert prepare.main(["--output", str(output)]) == 0
    value = json.loads(capsys.readouterr().out)
    assert value["mode"] == "PREPARED_NO_NETWORK_NO_AUTHORITY"
    assert value["collector_prepared"] == ["G01", "G02", "G03", "G04", "G05"]
    assert value["execute_authorized"] is False


def test_stage_definitions_are_the_profile_source_of_truth(tmp_path):
    stages = prepare.build_workspace(tmp_path / "prepared")["stages"]
    for item in stages:
        spec = serial.STAGES[item["stage_id"]]
        assert item["predecessor"] == spec.predecessor
        assert item["next_stage"] == spec.next_stage
