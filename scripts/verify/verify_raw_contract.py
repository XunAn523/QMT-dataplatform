#!/usr/bin/env python3
"""Pre-acceptance verifier for versioned realtime raw-fact contracts."""

from __future__ import annotations

import argparse
import base64
import datetime as dt
import json
import re
import sys
from pathlib import Path
from typing import Any

from blake3 import blake3
from jsonschema import Draft202012Validator, FormatChecker


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
CONTRACT_ROOT = REPOSITORY_ROOT / "contracts" / "realtime"
DEFAULT_FIXTURE_ROOT = REPOSITORY_ROOT / "realtime" / "tests" / "fixtures" / "raw_contract"
LANES = frozenset(("l1tick", "l2quote", "l2order", "l2transaction"))
LOWER_HEX_64 = re.compile(r"^[0-9a-f]{64}$")

SCHEMA_FILES = {
    "raw_frame": "raw_frame.v1.schema.json",
    "raw_gap": "raw_gap.v1.schema.json",
    "raw_replay_manifest": "raw_replay_manifest.v1.schema.json",
}
VALID_FIXTURES = {
    "raw_frame": "raw_frame.json",
    "raw_gap": "raw_gap.json",
    "raw_replay_manifest": "raw_replay_manifest.json",
}
INVALID_FIXTURES = {
    "raw_frame": ("raw_frame_bad_hash.json", "raw_frame_unknown_lane.json"),
    "raw_gap": ("raw_gap_bad_range.json",),
    "raw_replay_manifest": ("raw_replay_manifest_duplicate_lane.json",),
}


def load_json(path: Path) -> Any:
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def schema_validator(kind: str) -> Draft202012Validator:
    schema = load_json(CONTRACT_ROOT / SCHEMA_FILES[kind])
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema, format_checker=FormatChecker())


def validate_schema(kind: str, document: Any) -> list[str]:
    errors = sorted(
        schema_validator(kind).iter_errors(document),
        key=lambda error: list(error.absolute_path),
    )
    return [
        f"schema {kind} at {'/'.join(map(str, error.absolute_path)) or '<root>'}: {error.message}"
        for error in errors
    ]


def validate_raw_frame(document: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    if document["record_index"] >= document["callback_batch_size"]:
        errors.append("record_index must be smaller than callback_batch_size")
    try:
        dt.date.fromisoformat(document["trade_date"])
    except ValueError:
        errors.append("trade_date must be a real ISO calendar date")
    try:
        payload = base64.b64decode(document["raw_payload_base64"], validate=True)
    except (ValueError, TypeError):
        errors.append("raw_payload_base64 is not valid base64")
    else:
        actual_hash = blake3(payload).hexdigest()
        if actual_hash != document["payload_hash_blake3"]:
            errors.append("payload_hash_blake3 does not match decoded raw payload")
    return errors


def validate_raw_gap(document: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    if document["callback_seq_start"] > document["callback_seq_end"]:
        errors.append("callback sequence range is inverted")
    if document["lane_seq_start"] > document["lane_seq_end"]:
        errors.append("lane sequence range is inverted")
    expected_upper_bound = document["lane_seq_end"] - document["lane_seq_start"] + 1
    if document["lost_record_upper_bound"] > expected_upper_bound:
        errors.append("lost_record_upper_bound exceeds the stated lane sequence range")
    return errors


def is_safe_relative_path(value: str) -> bool:
    path = Path(value)
    return not path.is_absolute() and ".." not in path.parts and "\\" not in value


def validate_raw_replay_manifest(document: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    try:
        dt.date.fromisoformat(document["trade_date"])
    except ValueError:
        errors.append("trade_date must be a real ISO calendar date")
    lanes = [entry["lane"] for entry in document["inputs"]]
    if set(lanes) != LANES or len(lanes) != len(set(lanes)):
        errors.append("manifest must contain exactly one input for each required lane")
    for index, entry in enumerate(document["inputs"]):
        prefix = f"inputs[{index}]"
        if not is_safe_relative_path(entry["relative_path"]):
            errors.append(f"{prefix}.relative_path must be a safe POSIX relative path")
        if not LOWER_HEX_64.fullmatch(entry["source_file_sha256"]):
            errors.append(f"{prefix}.source_file_sha256 must be lowercase SHA-256")
        if entry["callback_seq_start"] > entry["callback_seq_end"]:
            errors.append(f"{prefix}.callback sequence range is inverted")
        if entry["lane_seq_start"] > entry["lane_seq_end"]:
            errors.append(f"{prefix}.lane sequence range is inverted")
    return errors


def validate_document(kind: str, document: Any) -> list[str]:
    errors = validate_schema(kind, document)
    if errors:
        return errors
    if kind == "raw_frame":
        return validate_raw_frame(document)
    if kind == "raw_gap":
        return validate_raw_gap(document)
    if kind == "raw_replay_manifest":
        return validate_raw_replay_manifest(document)
    raise ValueError(f"unknown contract kind: {kind}")


def run_fixture_suite(fixture_root: Path) -> list[str]:
    errors: list[str] = []
    for kind, filename in VALID_FIXTURES.items():
        result = validate_document(kind, load_json(fixture_root / "valid" / filename))
        if result:
            errors.extend(f"valid/{filename}: {error}" for error in result)
    for kind, filenames in INVALID_FIXTURES.items():
        for filename in filenames:
            result = validate_document(kind, load_json(fixture_root / "invalid" / filename))
            if not result:
                errors.append(f"invalid/{filename}: fixture was accepted")
    return errors


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--fixtures",
        type=Path,
        default=DEFAULT_FIXTURE_ROOT,
        help="fixture root containing valid/ and invalid/ directories",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    errors = run_fixture_suite(args.fixtures.resolve())
    if errors:
        print("RAW_CONTRACT_PRECHECK=FAIL")
        for error in errors:
            print(f"- {error}")
        return 1
    print("RAW_CONTRACT_PRECHECK=PASS")
    print("valid_fixtures=3 invalid_fixtures=4")
    return 0


if __name__ == "__main__":
    sys.exit(main())
