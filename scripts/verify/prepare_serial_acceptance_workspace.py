"""Materialize immutable local templates for the G01-G14 serial plan.

No template is an approval and this tool performs no network or production I/O.
G01-G05 have dedicated collectors; G06-G14 are deliberately limited to frozen
profiles and predecessor preflight until their stage-specific adapters are
reviewed after the original-four hard gate passes.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

from scripts.verify.accept_g01_original_quote import g01_profile_template
from scripts.verify.accept_g02_g04_original_feeds import STAGES as ORIGINAL_STAGES, stage_profile_template
from scripts.verify.accept_g05_original_joint_gate import g05_profile_template
from scripts.verify.serial_acceptance import STAGES, canonical_bytes, profile_template


def _template(stage_id: str) -> dict:
    if stage_id == "G01":
        return g01_profile_template(profile_template(stage_id))
    if stage_id in ORIGINAL_STAGES:
        return stage_profile_template(ORIGINAL_STAGES[stage_id])
    if stage_id == "G05":
        return g05_profile_template()
    return profile_template(stage_id)


def _entrypoint(stage_id: str) -> tuple[str, str]:
    if stage_id == "G01":
        return "collector_prepared", "python -m scripts.verify.accept_g01_original_quote"
    if stage_id in ORIGINAL_STAGES:
        return "collector_prepared", (
            f"python -m scripts.verify.accept_g02_g04_original_feeds --stage {stage_id}"
        )
    if stage_id == "G05":
        return "collector_prepared", "python -m scripts.verify.accept_g05_original_joint_gate"
    return "profile_and_gate_prepared", (
        f"python -m scripts.verify.serial_acceptance --stage {stage_id} --check-profile <profile> "
        "--predecessor-receipt <receipt>"
    )


def build_workspace(output: Path) -> dict:
    if output.exists():
        raise FileExistsError("refusing to overwrite serial acceptance workspace")
    output.mkdir(parents=True, mode=0o700)
    entries = []
    for number in range(1, 15):
        stage_id = f"G{number:02d}"
        document = _template(stage_id)
        payload = canonical_bytes(document)
        filename = f"{stage_id.lower()}-profile.template.json"
        (output / filename).write_bytes(payload)
        status, entrypoint = _entrypoint(stage_id)
        entries.append({
            "stage_id": stage_id,
            "predecessor": STAGES[stage_id].predecessor,
            "next_stage": STAGES[stage_id].next_stage,
            "preparation_status": status,
            "profile_template": filename,
            "profile_template_sha256": hashlib.sha256(payload).hexdigest(),
            "entrypoint": entrypoint,
            "execute_authorized": False,
        })
    plan = {
        "schema": "serial_acceptance_workspace.v1",
        "mode": "PREPARED_NO_NETWORK_NO_AUTHORITY",
        "first_executable_after_g00_pass": "G01",
        "strict_order": True,
        "production_mutations": False,
        "stages": entries,
    }
    payload = canonical_bytes(plan)
    (output / "plan.json").write_bytes(payload)
    (output / "plan.json.sha256").write_text(
        f"{hashlib.sha256(payload).hexdigest()}  plan.json\n", encoding="ascii"
    )
    return plan


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    plan = build_workspace(args.output)
    print(json.dumps({"mode": plan["mode"], "output": str(args.output),
                      "stage_count": len(plan["stages"]),
                      "collector_prepared": [item["stage_id"] for item in plan["stages"]
                                             if item["preparation_status"] == "collector_prepared"],
                      "execute_authorized": False}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
