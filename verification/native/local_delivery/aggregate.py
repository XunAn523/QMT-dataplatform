"""Validate the complete accepted stage chain without relabeling old samples."""
import json
from pathlib import Path

from verification.native.local_delivery.verify import digest, validate


def chain(reports):
    expected={f"LD{i}" for i in range(5)}
    if set(reports)!=expected:raise ValueError("LD0 through LD4 are all required")
    result={}
    for stage,directory in reports.items():
        directory=Path(directory)
        plan=json.loads((directory/"plan.json").read_text(encoding="utf-8"))
        evidence=json.loads((directory/"evidence.json").read_text(encoding="utf-8"))
        outcome=json.loads((directory/(stage+".result.json")).read_text(encoding="utf-8"))
        if plan.get("stage")!=stage or outcome.get("stage")!=stage:
            raise ValueError("stage identity mismatch")
        validated=validate(plan,evidence,directory)
        if outcome.get("status")!="PASS" or outcome.get("candidate_hash")!=plan["candidate_hash"]:
            raise ValueError("unaccepted stage")
        result[stage]=dict(status=validated["status"],scope=plan["scope"],
            candidate_hash=plan["candidate_hash"],result_sha256=digest(directory/(stage+".result.json")),
            plan_sha256=digest(directory/"plan.json"),evidence_sha256=digest(directory/"evidence.json"))
    return result

