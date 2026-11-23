#!/usr/bin/env python3
"""Build one immutable replay manifest from four explicitly named sealed JSONL files."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from realtime.poller_owner.replay_callback_adapter import (  # noqa: E402
    LANE_ORDER,
    ReplayValidationError,
    _load_jsonl,
    _validate_input_records,
    load_subscription_parity_manifest,
    resolve_explicit_input,
    sha256_file,
    validate_replay_manifest,
)


def parse_input_spec(value: str) -> tuple[str, str]:
    lane, separator, relative_path = value.partition("=")
    if separator != "=" or not lane or not relative_path:
        raise argparse.ArgumentTypeError("input must use lane=relative/path.jsonl")
    if lane not in LANE_ORDER:
        raise argparse.ArgumentTypeError(f"unknown lane: {lane}")
    return lane, relative_path


def build_manifest_document(
    *,
    input_root: Path,
    subscription_parity_manifest_path: Path,
    trade_date: str,
    manifest_id: str,
    created_at_utc: str,
    input_specs: dict[str, str],
) -> dict[str, Any]:
    if set(input_specs) != set(LANE_ORDER):
        raise ReplayValidationError("exactly one explicit input is required for every lane")
    parity_manifest = load_subscription_parity_manifest(subscription_parity_manifest_path)
    inputs: list[dict[str, Any]] = []
    for lane in LANE_ORDER:
        relative_path = input_specs[lane]
        source_path = resolve_explicit_input(input_root, relative_path)
        records = _load_jsonl(source_path)
        entry = {
            "lane": lane,
            "relative_path": relative_path,
            "source_file_sha256": sha256_file(source_path),
            "record_count": len(records),
            "generation": records[0]["generation"],
            "callback_seq_start": min(record["callback_seq"] for record in records),
            "callback_seq_end": max(record["callback_seq"] for record in records),
            "lane_seq_start": min(record["lane_seq"] for record in records),
            "lane_seq_end": max(record["lane_seq"] for record in records),
        }
        errors = _validate_input_records(entry, records, parity_manifest, trade_date)
        if errors:
            raise ReplayValidationError("; ".join(errors))
        inputs.append(entry)
    document = {
        "contract_version": "raw_replay_manifest.v2",
        "manifest_id": manifest_id,
        "created_at_utc": created_at_utc,
        "mode": "replay",
        "trade_date": trade_date,
        "subscription_parity_manifest_sha256": sha256_file(subscription_parity_manifest_path),
        "subscription_config_hash": parity_manifest["subscription_config_hash"],
        "schema_versions": {"raw_frame": "raw_frame.v1", "raw_gap": "raw_gap.v1"},
        "inputs": inputs,
    }
    errors = validate_replay_manifest(document)
    if errors:
        raise ReplayValidationError("; ".join(errors))
    return document


def write_immutable_manifest(document: dict[str, Any], output_path: Path, input_root: Path) -> None:
    output = output_path.resolve()
    if output.is_relative_to(input_root.resolve()):
        raise ReplayValidationError("replay manifest output must not be placed in sealed input root")
    if not output.parent.is_dir():
        raise ReplayValidationError("replay manifest output parent does not exist")
    serialized = json.dumps(document, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
    with output.open("x", encoding="utf-8", newline="\n") as handle:
        handle.write(serialized)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-root", type=Path, required=True)
    parser.add_argument("--subscription-parity", type=Path, required=True)
    parser.add_argument("--trade-date", required=True)
    parser.add_argument("--manifest-id", required=True)
    parser.add_argument("--created-at-utc", required=True)
    parser.add_argument("--input", action="append", type=parse_input_spec, required=True)
    parser.add_argument("--output", type=Path, required=True)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    input_specs: dict[str, str] = {}
    for lane, relative_path in args.input:
        if lane in input_specs:
            print(f"duplicate explicit input lane: {lane}", file=sys.stderr)
            return 2
        input_specs[lane] = relative_path
    try:
        document = build_manifest_document(
            input_root=args.input_root,
            subscription_parity_manifest_path=args.subscription_parity,
            trade_date=args.trade_date,
            manifest_id=args.manifest_id,
            created_at_utc=args.created_at_utc,
            input_specs=input_specs,
        )
        write_immutable_manifest(document, args.output, args.input_root)
    except (OSError, ReplayValidationError) as error:
        print(f"RAW_REPLAY_MANIFEST_BUILD=FAIL: {error}", file=sys.stderr)
        return 1
    print("RAW_REPLAY_MANIFEST_BUILD=PASS")
    print(f"manifest_id={document['manifest_id']}")
    print("inputs=4")
    return 0


if __name__ == "__main__":
    sys.exit(main())
