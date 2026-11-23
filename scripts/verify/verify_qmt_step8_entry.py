"""Verify the frozen QMT development evidence required before controlled Step 8."""

from __future__ import annotations

import ast
import hashlib
import json
from pathlib import Path

from verify_qmt_process_topology import verify as verify_process_topology


ROOT = Path(__file__).resolve().parents[2]
MANIFEST = ROOT / "deploy" / "realtime" / "acceptance" / "qmt-step8-entry.json"


def verify() -> None:
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    if manifest.get("version") != "qmt_step8_entry.v2":
        raise SystemExit("QMT Step 8 entry manifest version is invalid")
    if manifest.get("source_id") != "qmt" or manifest.get("production_enabled") is not False:
        raise SystemExit("QMT Step 8 entry must remain production-disabled")
    if manifest.get("status") != "stage7_wall_clock_passed":
        raise SystemExit(
            "QMT Step 8 entry is blocked: Stage 7 24-hour/5-day evidence is pending"
        )
    stage7_path = (ROOT / str(manifest["stage7_final_report_path"])).resolve()
    if ROOT not in stage7_path.parents or not stage7_path.is_file():
        raise SystemExit("QMT Stage 7 final report is missing")
    stage7_payload = stage7_path.read_bytes()
    if hashlib.sha256(stage7_payload).hexdigest() != manifest.get(
        "stage7_final_report_sha256"
    ):
        raise SystemExit("QMT Stage 7 final report SHA-256 does not match")
    stage7 = json.loads(stage7_payload)
    if stage7.get("sdk_invoked") is not False or stage7.get("step8_eligible") is not True:
        raise SystemExit("QMT Stage 7 final report has not passed the Step 8 gate")
    report_path = (ROOT / str(manifest["report_path"])).resolve()
    if ROOT not in report_path.parents:
        raise SystemExit("QMT Step 8 report path escapes the repository")
    report_payload = report_path.read_bytes()
    if hashlib.sha256(report_payload).hexdigest() != manifest.get("report_sha256"):
        raise SystemExit("QMT Step 8 report SHA-256 does not match the frozen manifest")
    report = json.loads(report_payload)
    acceptance = report.get("acceptance", {})
    integrity = report.get("integrity", {})
    if (
        report.get("source_id") != "qmt"
        or report.get("sdk_invoked") is not False
        or report.get("sdk_modules_loaded") != []
        or acceptance.get("passed") is not True
        or acceptance.get("profile") != manifest.get("profile")
        or acceptance.get("minimum_throughput_callbacks_per_second")
        != manifest.get("minimum_throughput_callbacks_per_second")
        or acceptance.get("maximum_public_path_p99_ns")
        != manifest.get("maximum_public_path_p99_ns")
        or integrity.get("sequence_errors") != 0
        or integrity.get("accepted") != integrity.get("raw_frames")
        or integrity.get("accepted") != integrity.get("derived_offset")
        or integrity.get("accepted") != integrity.get("archived_records")
        or not all(item.get("passed") is True for item in report.get("fault_matrix", {}).values())
    ):
        raise SystemExit("QMT Step 8 capacity/fault evidence does not satisfy the frozen gate")
    _verify_no_vendor_sdk_imports()
    qmt_env = (ROOT / "deploy" / "realtime" / "env" / "qmt.env.example").read_text(
        encoding="utf-8"
    )
    if "DATA_PLATFORM_QMT_BINDING_MODULE=\n" not in qmt_env.replace("\r\n", "\n"):
        raise SystemExit("QMT binding example must remain empty before controlled Step 8")
    verify_process_topology()
    print("QMT_STEP8_ENTRY=PASS")
    print("production_enabled=false")
    print("sdk_invoked=false")


def _verify_no_vendor_sdk_imports() -> None:
    offenders: list[str] = []
    realtime_root = ROOT / "realtime"
    for path in realtime_root.rglob("*.py"):
        relative = path.relative_to(realtime_root).as_posix()
        if relative.startswith("providers/qmt/") or relative == "providers/sdk_client.py":
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            modules: tuple[str, ...] = ()
            if isinstance(node, ast.Import):
                modules = tuple(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                modules = (node.module,)
            if any(name.startswith(("xtquant", "qmt_sdk")) for name in modules):
                offenders.append(relative)
    if offenders:
        raise SystemExit(f"vendor SDK import escaped QMT provider boundary: {offenders}")


if __name__ == "__main__":
    verify()
