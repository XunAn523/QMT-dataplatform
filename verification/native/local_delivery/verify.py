"""Strict local-delivery evidence validation. Missing evidence never becomes PASS."""
import hashlib
import json
import math
from pathlib import Path


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def save(path, value):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False)+"\n", encoding="utf-8")


def validate(plan, evidence, root):
    required = plan["required_cases"]
    if not required or len(set(required)) != len(required):
        raise ValueError("nonempty unique required cases")
    for key in ("candidate_hash", "targets_hash", "input_hash"):
        value = plan.get(key)
        if not isinstance(value, str) or len(value) != 64 or any(c not in "0123456789abcdef" for c in value):
            raise ValueError("missing frozen identity")
        if evidence.get(key) != value:
            raise ValueError("identity mismatch")
    expected_plan = hashlib.sha256(json.dumps(plan, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    if evidence.get("plan_hash") != expected_plan:
        raise ValueError("plan changed")
    cases = evidence["cases"]
    if len(cases) != len(required) or {c["id"] for c in cases} != set(required):
        raise ValueError("missing or duplicate cases")
    for case in cases:
        if case["status"] != "PASS" or type(case["executed"]) is not int or case["executed"] <= 0:
            raise ValueError("case not executed successfully")
        if not case.get("artifacts"):
            raise ValueError("missing evidence")
        for artifact in case["artifacts"]:
            path = (Path(root)/artifact["path"]).resolve()
            if not path.is_relative_to(Path(root).resolve()) or not path.is_file() or digest(path) != artifact["sha256"]:
                raise ValueError("artifact mismatch")
    for metric in evidence.get("latency", []):
        if metric["samples"] <= 0 or metric["samples"] != metric["expected"] or metric["sample_loss"]:
            raise ValueError("incomplete latency samples")
        values = [metric[k] for k in ("p50", "p99", "p999", "maximum")]
        if any(type(v) not in (int, float) or not math.isfinite(v) or v < 0 for v in values) or values != sorted(values):
            raise ValueError("invalid latency distribution")
    return {"status": "PASS", "scope": plan["scope"], "stage": plan["stage"], "required": len(required)}
