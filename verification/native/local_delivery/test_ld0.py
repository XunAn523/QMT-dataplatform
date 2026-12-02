import copy
import hashlib
import json
import struct
from pathlib import Path

import pytest

from verification.native.local_delivery.reference import FIXED, encode, golden
from verification.native.local_delivery.verify import digest, validate

HERE = Path(__file__).parent


def test_abi():
    contract = json.loads((HERE/"contract.json").read_text())
    frame = encode(golden())
    assert contract["fixed_bytes"] == FIXED == 896
    assert frame[:4].hex() == contract["magic_hex"].lower()
    assert struct.unpack_from("<I", frame, 8)[0] == len(frame)
    assert int.from_bytes(frame[88:104], "little") == (1 << 64)-1
    assert int.from_bytes(frame[104:120], "little") == (1 << 65)+3
    assert struct.unpack_from("<d", frame, 232)[0] == 10.25
    assert struct.unpack_from("<I", frame, 240)[0] == 2
    assert encode(golden()) == frame


def test_targets():
    targets = json.loads((HERE/"targets.json").read_text())
    assert targets["symbols"] == 100 and targets["consumers"] == 1
    assert targets["archive_required"] and targets["repeats"] == 3
    assert targets["required_backends"] == ["inproc_spsc", "win_shm_spsc"]
    assert "two_hour_soak" in targets["deferred"]
    assert set(targets["required_zero"]) == {"missing", "duplicates", "reordered", "torn", "sample_loss", "archive_loss"}


@pytest.mark.parametrize("change", ["bool", "depth", "sequence", "too_wide"])
def test_bad_values(change):
    book = golden()
    if change == "bool": book["bids"][0]["price"] = True
    if change == "depth": book["asks"] *= 11
    if change == "sequence": book["source_generation"] = 0
    if change == "too_wide": book["book_sequence"] = 1 << 128
    with pytest.raises(ValueError): encode(book)


@pytest.mark.parametrize("mutation", ["ok", "empty", "duplicate", "missing", "failed", "skip", "zero", "identity", "target", "plan", "tampered", "negative", "missing_samples", "nan"])
def test_verifier(tmp_path, mutation):
    artifact = tmp_path/"case.txt"
    artifact.write_text("actual output")
    plan = dict(stage="LD0", scope="contract", required_cases=["abi"], candidate_hash="a"*64, targets_hash="b"*64, input_hash="c"*64)
    evidence = {key: plan[key] for key in ("candidate_hash", "targets_hash", "input_hash")}
    evidence["plan_hash"] = hashlib.sha256(json.dumps(plan, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    evidence["cases"] = [dict(id="abi", status="PASS", executed=1, artifacts=[dict(path="case.txt", sha256=digest(artifact))])]
    evidence["latency"] = [dict(samples=10, expected=10, sample_loss=0, p50=1, p99=2, p999=3, maximum=4)]
    if mutation == "empty": plan["required_cases"] = []
    if mutation == "duplicate": evidence["cases"] *= 2
    if mutation == "missing": evidence["cases"] = []
    if mutation in ("failed", "skip"): evidence["cases"][0]["status"] = mutation.upper()
    if mutation == "zero": evidence["cases"][0]["executed"] = 0
    if mutation == "identity": evidence["candidate_hash"] = "d"*64
    if mutation == "target": evidence["targets_hash"] = "d"*64
    if mutation == "plan": plan["scope"] = "changed"
    if mutation == "tampered": artifact.write_text("changed")
    if mutation == "negative": evidence["latency"][0]["p99"] = -1
    if mutation == "missing_samples": evidence["latency"][0]["samples"] = 9
    if mutation == "nan": evidence["latency"][0]["p99"] = float("nan")
    if mutation == "ok": assert validate(plan, evidence, tmp_path)["status"] == "PASS"
    else:
        with pytest.raises(ValueError): validate(plan, evidence, tmp_path)
