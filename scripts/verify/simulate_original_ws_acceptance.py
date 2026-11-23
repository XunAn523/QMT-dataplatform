"""Offline contract replay for sealed captures of the four original WS routes.

This tool never opens a socket and never creates a serial-acceptance receipt.
It verifies the capture manifest and per-frame hashes before replaying stored
JSON messages through the frozen G01-G04 contract validators.  A successful
result proves only that the selected evidence is intact and contract-shaped;
coverage and independent market correctness remain UNVERIFIED.
"""
from __future__ import annotations

import argparse
import base64
import binascii
from collections import Counter
from datetime import datetime, timezone
import gzip
import hashlib
import json
from pathlib import Path
import re
from typing import Any, BinaryIO, Iterator

from scripts.verify.accept_g05_original_joint_gate import ROUTES, _validate
from scripts.verify.accept_g01_original_quote import SYMBOL
from scripts.verify.monitor_acceptance_window import strict_json


MAX_MANIFEST_BYTES = 1024 * 1024
MAX_CONTROL_BYTES = 256 * 1024
MAX_JSON_LINE_BYTES = 8 * 1024 * 1024
MAX_REPORTED_ERRORS = 200
SHA256_RE = re.compile(r"[0-9a-f]{64}")
STAGE_BY_ROUTE = {
    "/ws/quote": "G01",
    "/ws/poller/l2/quote": "G02",
    "/ws/poller/l2/order": "G03",
    "/ws/poller/l2/transaction": "G04",
}
BUSINESS_BY_ROUTE = {
    "/ws/quote": "quote_snapshot",
    "/ws/poller/l2/quote": "l2_snapshot",
    "/ws/poller/l2/order": "l2_order_batch",
    "/ws/poller/l2/transaction": "l2_transaction_batch",
}


class EvidenceError(ValueError):
    """Raised for malformed or unsafe offline evidence inputs."""


def _read_small_json(path: Path, limit: int = MAX_CONTROL_BYTES) -> dict[str, Any]:
    if not path.is_file() or path.stat().st_size > limit:
        raise EvidenceError(f"control_file_missing_or_oversize:{path.name}")
    value = strict_json(path.read_bytes())
    if not isinstance(value, dict):
        raise EvidenceError(f"control_file_object:{path.name}")
    return value


def _load_manifest(root: Path) -> tuple[list[dict[str, Any]], str]:
    path = root / "manifest.jsonl"
    if not path.is_file() or path.stat().st_size > MAX_MANIFEST_BYTES:
        raise EvidenceError("manifest_missing_or_oversize")
    raw = path.read_bytes()
    entries: list[dict[str, Any]] = []
    for line_number, line in enumerate(raw.splitlines(), 1):
        if not line or len(line) > MAX_CONTROL_BYTES:
            raise EvidenceError(f"manifest_line_size:{line_number}")
        value = strict_json(line)
        if not isinstance(value, dict):
            raise EvidenceError(f"manifest_line_object:{line_number}")
        shard = value.get("shard")
        size = value.get("bytes")
        digest = value.get("sha256")
        if (type(shard) is not int or shard != line_number or type(size) is not int or size < 0
                or not isinstance(digest, str) or SHA256_RE.fullmatch(digest) is None):
            raise EvidenceError(f"manifest_entry:{line_number}")
        compression = value.get("compression")
        if compression not in {None, "gzip"}:
            raise EvidenceError(f"manifest_compression:{line_number}")
        entries.append(value)
    if not entries:
        raise EvidenceError("manifest_empty")
    return entries, hashlib.sha256(raw).hexdigest()


def _capture_path(root: Path, entry: dict[str, Any]) -> tuple[Path, bool]:
    shard = entry["shard"]
    compressed = entry.get("compression") == "gzip"
    preferred = root / f"capture-{shard:04d}.jsonl{'.gz' if compressed else ''}"
    if preferred.is_file():
        return preferred, compressed
    alternatives = [
        (root / f"capture-{shard:04d}.jsonl", False),
        (root / f"capture-{shard:04d}.jsonl.gz", True),
    ]
    found = [(path, is_gzip) for path, is_gzip in alternatives if path.is_file()]
    if len(found) != 1:
        raise EvidenceError(f"capture_missing_or_ambiguous:{shard}")
    if compressed != found[0][1] and entry.get("compression") is not None:
        raise EvidenceError(f"capture_compression_mismatch:{shard}")
    return found[0]


def _hash_file(path: Path) -> tuple[int, str]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as handle:
        while True:
            block = handle.read(1024 * 1024)
            if not block:
                break
            size += len(block)
            digest.update(block)
    return size, digest.hexdigest()


def _bounded_lines(handle: BinaryIO) -> Iterator[tuple[int, bytes]]:
    for line_number, line in enumerate(handle, 1):
        if len(line) > MAX_JSON_LINE_BYTES:
            raise EvidenceError(f"capture_line_oversize:{line_number}")
        yield line_number, line


def _error(target: list[dict[str, Any]], *, category: str, message: str,
           shard: int | None = None, line: int | None = None,
           route: str | None = None, frame_sha256: str | None = None) -> None:
    if len(target) >= MAX_REPORTED_ERRORS:
        return
    value: dict[str, Any] = {"category": category, "message": message}
    for key, item in (("shard", shard), ("line", line), ("route", route),
                      ("frame_sha256", frame_sha256)):
        if item is not None:
            value[key] = item
    target.append(value)


def _new_route_state() -> dict[str, Any]:
    return {
        "connections": 0,
        "disconnects": 0,
        "frames": 0,
        "wire_bytes": 0,
        "event_counts": Counter(),
        "first_recv_wall_ns": None,
        "last_recv_wall_ns": None,
        "first_business_frame": None,
        "first_business_identity": None,
        "last_business_frame": None,
        "active": False,
        "first_pending": False,
        "last_selection_seq": None,
        "contract_errors": [],
    }


def _business_identity(
    route: str,
    event: dict[str, Any],
    row: dict[str, Any],
) -> dict[str, Any]:
    nested: dict[str, Any] = {}
    data = event.get("data")
    if isinstance(data, dict) and isinstance(data.get(SYMBOL), dict):
        nested = data[SYMBOL]
    identity: dict[str, Any] = {
        "capture_recv_wall_ns": row.get("recv_wall_ns"),
        "capture_recv_monotonic_ns": row.get("recv_monotonic_ns"),
    }
    for name in (
        "producer_epoch",
        "event_seq",
        "selection_seq",
        "native_callback_seq",
        "period_callback_seq",
        "symbol_period_seq",
        "qmt_callback_received_ts_ns",
        "server_received_ts_ns",
        "server_send_ts_ns",
        "source_ts_first_ms",
        "source_ts_last_ms",
    ):
        value = event.get(name, nested.get(name))
        if isinstance(value, (str, int)) and not isinstance(value, bool):
            identity[name] = value
    identity["route"] = route
    return identity


def _consume_original_record(row: object, *, shard: int, line: int,
                             states: dict[str, dict[str, Any]],
                             evidence_errors: list[dict[str, Any]]) -> None:
    if not isinstance(row, dict):
        _error(evidence_errors, category="record", message="record_not_object",
               shard=shard, line=line)
        return
    route = row.get("route")
    if route not in states:
        return
    state = states[route]
    kind = row.get("kind")
    if kind == "connected":
        if state["active"]:
            _error(state["contract_errors"], category="connection",
                   message="duplicate_connected", shard=shard, line=line, route=route)
        state["connections"] += 1
        state["active"] = True
        state["first_pending"] = True
        state["last_selection_seq"] = None
        return
    if kind == "disconnected":
        if not state["active"]:
            _error(state["contract_errors"], category="connection",
                   message="disconnect_without_connection", shard=shard, line=line, route=route)
        if state["first_pending"]:
            _error(state["contract_errors"], category="connection",
                   message="connection_without_frame", shard=shard, line=line, route=route)
        state["disconnects"] += 1
        state["active"] = False
        state["first_pending"] = False
        return
    if kind != "frame":
        return
    frame_sha256 = row.get("sha256")
    if not state["active"]:
        _error(state["contract_errors"], category="connection",
               message="frame_outside_connection", shard=shard, line=line, route=route,
               frame_sha256=frame_sha256 if isinstance(frame_sha256, str) else None)
    if row.get("wire_type") != "text":
        _error(state["contract_errors"], category="wire", message="binary_original_frame",
               shard=shard, line=line, route=route,
               frame_sha256=frame_sha256 if isinstance(frame_sha256, str) else None)
        return
    encoded = row.get("frame_b64")
    wire_length = row.get("wire_length")
    if (not isinstance(encoded, str) or type(wire_length) is not int or wire_length < 0
            or not isinstance(frame_sha256, str)
            or SHA256_RE.fullmatch(frame_sha256) is None):
        _error(evidence_errors, category="frame", message="frame_metadata",
               shard=shard, line=line, route=route)
        return
    try:
        wire = base64.b64decode(encoded, validate=True)
    except (binascii.Error, ValueError):
        _error(evidence_errors, category="frame", message="frame_base64",
               shard=shard, line=line, route=route, frame_sha256=frame_sha256)
        return
    if len(wire) != wire_length or hashlib.sha256(wire).hexdigest() != frame_sha256:
        _error(evidence_errors, category="frame", message="frame_length_or_sha256",
               shard=shard, line=line, route=route, frame_sha256=frame_sha256)
        return
    state["frames"] += 1
    state["wire_bytes"] += wire_length
    received = row.get("recv_wall_ns")
    if type(received) is int and received > 0:
        if state["first_recv_wall_ns"] is None:
            state["first_recv_wall_ns"] = received
        state["last_recv_wall_ns"] = received
    first = bool(state["first_pending"])
    try:
        event = strict_json(wire)
        event_kind = _validate(route, event, first=first)
        if route == "/ws/quote" and event_kind == "quote_snapshot":
            sequence = event["data"][SYMBOL]["selection_seq"]
            previous = state["last_selection_seq"]
            if previous is not None and sequence < previous:
                raise ValueError("selection_seq_regressed")
            state["last_selection_seq"] = sequence
        state["event_counts"][event_kind] += 1
        if event_kind == BUSINESS_BY_ROUTE[route]:
            location = {"shard": shard, "line": line, "frame_sha256": frame_sha256}
            if state["first_business_frame"] is None:
                state["first_business_frame"] = location
                state["first_business_identity"] = _business_identity(
                    route, event, row
                )
            state["last_business_frame"] = location
    except Exception as exc:
        _error(state["contract_errors"], category="contract",
               message=f"{type(exc).__name__}:{exc}", shard=shard, line=line,
               route=route, frame_sha256=frame_sha256)
    state["first_pending"] = False


def _source_context(root: Path) -> dict[str, Any]:
    final_path = root / "final.json"
    if not final_path.is_file():
        return {"final_present": False}
    final = _read_small_json(final_path)
    return {
        "final_present": True,
        "run_id": final.get("run_id"),
        "started_at": final.get("started_at"),
        "ended_at": final.get("ended_at"),
        "stop_reason": final.get("stop_reason"),
        "source_frames": final.get("frames"),
        "source_bytes": final.get("bytes"),
        "source_coverage_complete": final.get("coverage_complete"),
        "source_market_correctness": final.get("market_correctness"),
        "final_sha256": hashlib.sha256(final_path.read_bytes()).hexdigest(),
    }


def simulate(evidence_root: Path, *, max_shard: int | None = None) -> dict[str, Any]:
    root = evidence_root.resolve(strict=True)
    entries, manifest_sha256 = _load_manifest(root)
    if max_shard is not None:
        if max_shard < 1 or max_shard > len(entries):
            raise EvidenceError("max_shard_out_of_range")
        selected = entries[:max_shard]
    else:
        selected = entries
    states = {route: _new_route_state() for route in ROUTES}
    evidence_errors: list[dict[str, Any]] = []
    shard_results: list[dict[str, Any]] = []
    route_needles = tuple(route.encode("utf-8") for route in ROUTES)
    total_capture_bytes = 0
    total_lines = 0
    for entry in selected:
        shard = entry["shard"]
        try:
            path, compressed = _capture_path(root, entry)
            size, digest = _hash_file(path)
            total_capture_bytes += size
            if size != entry["bytes"] or digest != entry["sha256"]:
                raise EvidenceError(f"capture_size_or_sha256:{shard}")
            line_count = 0
            opener = gzip.open if compressed else open
            with opener(path, "rb") as handle:
                for line_number, line in _bounded_lines(handle):
                    line_count = line_number
                    if any(needle in line for needle in route_needles):
                        try:
                            row = strict_json(line)
                        except Exception as exc:
                            _error(evidence_errors, category="record",
                                   message=f"{type(exc).__name__}:{exc}",
                                   shard=shard, line=line_number)
                            continue
                        _consume_original_record(row, shard=shard, line=line_number,
                                                 states=states,
                                                 evidence_errors=evidence_errors)
            total_lines += line_count
            shard_results.append({
                "shard": shard, "file": path.name, "bytes": size,
                "sha256": digest, "lines": line_count, "integrity": "PASS",
            })
        except Exception as exc:
            _error(evidence_errors, category="shard",
                   message=f"{type(exc).__name__}:{exc}", shard=shard)
            shard_results.append({"shard": shard, "integrity": "FAIL",
                                  "error": f"{type(exc).__name__}:{exc}"})
            break
    route_results: dict[str, dict[str, Any]] = {}
    for route, state in states.items():
        business_type = BUSINESS_BY_ROUTE[route]
        reasons: list[str] = []
        if not state["connections"]:
            reasons.append("no_connection_record")
        if not state["frames"]:
            reasons.append("no_frames")
        if not state["event_counts"][business_type]:
            reasons.append(f"missing_business_event:{business_type}")
        if state["contract_errors"]:
            reasons.append("contract_errors")
        status = "PASS" if not reasons and not evidence_errors else "FAIL"
        route_results[route] = {
            "stage_id": STAGE_BY_ROUTE[route],
            "contract_replay": status,
            "reasons": reasons,
            "connections": state["connections"],
            "disconnects": state["disconnects"],
            "frames": state["frames"],
            "wire_bytes": state["wire_bytes"],
            "event_counts": dict(state["event_counts"]),
            "first_recv_wall_ns": state["first_recv_wall_ns"],
            "last_recv_wall_ns": state["last_recv_wall_ns"],
            "first_business_frame": state["first_business_frame"],
            "first_business_identity": state["first_business_identity"],
            "last_business_frame": state["last_business_frame"],
            "contract_errors": state["contract_errors"],
        }
    integrity = "PASS" if not evidence_errors and len(shard_results) == len(selected) else "FAIL"
    joint = "PASS" if integrity == "PASS" and all(
        value["contract_replay"] == "PASS" for value in route_results.values()
    ) else "FAIL"
    return {
        "schema": "original_ws_offline_simulation.v1",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "mode": "OFFLINE_STUB_REPLAY_NO_NETWORK",
        "evidence_root": str(root),
        "manifest_sha256": manifest_sha256,
        "source_context": _source_context(root),
        "selected_shards": len(selected),
        "manifest_shards": len(entries),
        "evidence_subset": len(selected) != len(entries),
        "capture_bytes_verified": total_capture_bytes,
        "capture_lines_scanned": total_lines,
        "shards": shard_results,
        "evidence_integrity": integrity,
        "evidence_errors": evidence_errors,
        "routes": route_results,
        "joint_contract_replay": joint,
        "simulation_result": "OFFLINE_SIMULATION_PASS" if joint == "PASS" else "OFFLINE_SIMULATION_FAIL",
        "coverage_complete": False,
        "market_correctness": "UNVERIFIED",
        "independent_correctness": "UNVERIFIED",
        "serial_stage_status": "UNVERIFIED",
        "stage_pass_receipt_created": False,
        "limitations": [
            "stored frames cannot prove current production health",
            "periodic probe evidence cannot prove continuous route coverage",
            "no independent L2 initial state or unit contract was supplied",
            "no independent external bar reference was supplied",
            "offline replay cannot validate replica identity or current release",
        ],
    }


def validate_fixture(result: dict[str, Any], fixture: dict[str, Any]) -> dict[str, Any]:
    """Fail closed when a sealed fixture descriptor drifts from its source."""

    if fixture.get("schema") != "sealed_original_ws_fixture.v1":
        raise EvidenceError("fixture_schema")
    if fixture.get("manifest_sha256") != result.get("manifest_sha256"):
        raise EvidenceError("fixture_manifest_sha256")
    source = result.get("source_context")
    if not isinstance(source, dict):
        raise EvidenceError("fixture_source_context")
    if fixture.get("source_run_id") != source.get("run_id"):
        raise EvidenceError("fixture_source_run_id")
    if fixture.get("source_final_sha256") != source.get("final_sha256"):
        raise EvidenceError("fixture_source_final_sha256")
    expected_shards = fixture.get("shards")
    if expected_shards != result.get("shards"):
        raise EvidenceError("fixture_shards")
    expected_routes = fixture.get("routes")
    actual_routes = result.get("routes")
    if not isinstance(expected_routes, dict) or not isinstance(actual_routes, dict):
        raise EvidenceError("fixture_routes")
    if set(expected_routes) != set(ROUTES):
        raise EvidenceError("fixture_route_set")
    for route, expected in expected_routes.items():
        actual = actual_routes.get(route)
        if not isinstance(expected, dict) or not isinstance(actual, dict):
            raise EvidenceError(f"fixture_route:{route}")
        for name, value in expected.items():
            if actual.get(name) != value:
                raise EvidenceError(f"fixture_route_field:{route}:{name}")
    return {
        "status": "PASS",
        "schema": fixture["schema"],
        "source_run_id": fixture["source_run_id"],
        "selected_shards": len(expected_shards),
        "routes": list(ROUTES),
    }


def _write_exclusive(path: Path, value: dict[str, Any]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    with path.open("xb") as handle:
        handle.write(payload)
    return hashlib.sha256(payload).hexdigest()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--max-shard", type=int)
    parser.add_argument("--fixture", type=Path)
    args = parser.parse_args(argv)
    evidence = args.evidence.resolve(strict=True)
    output = args.output.resolve(strict=False)
    if output == evidence or evidence in output.parents:
        raise EvidenceError("output_must_not_modify_source_evidence")
    result = simulate(evidence, max_shard=args.max_shard)
    if args.fixture is not None:
        fixture_path = args.fixture.resolve(strict=True)
        fixture = _read_small_json(fixture_path)
        result["fixture_sha256"] = hashlib.sha256(
            fixture_path.read_bytes()
        ).hexdigest()
        result["fixture_validation"] = validate_fixture(result, fixture)
    result["report_sha256"] = _write_exclusive(output, result)
    print(json.dumps({
        "mode": result["mode"],
        "simulation_result": result["simulation_result"],
        "evidence_integrity": result["evidence_integrity"],
        "joint_contract_replay": result["joint_contract_replay"],
        "stage_status": result["serial_stage_status"],
        "stage_pass_receipt_created": result["stage_pass_receipt_created"],
        "fixture_validation": result.get("fixture_validation"),
        "output": str(output),
        "report_sha256": result["report_sha256"],
    }, ensure_ascii=False))
    return 0 if result["simulation_result"] == "OFFLINE_SIMULATION_PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
