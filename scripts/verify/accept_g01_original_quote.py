"""Bounded read-only G01 collector for the original selected-quote route.

The collector is intended to run on the production host after an immutable G00
PASS receipt has unlocked G01.  It opens the approved quote targets serially,
sends no WebSocket messages, preserves every received wire frame, and never
claims G01 PASS.  Independent reference analysis and human sign-off must seal a
separate stage receipt after the capture.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import time
from typing import Any, Callable
from urllib.parse import parse_qs, urlsplit

from scripts.verify.acceptance_snapshot import collect as production_snapshot
from scripts.verify.monitor_acceptance_window import (
    BudgetStop,
    MAX_FRAME,
    RESERVE,
    Sink,
    TZ,
    gates,
    strict_json,
    utc,
)
from scripts.verify.serial_acceptance import (
    StageGateError,
    validate_profile,
)
from scripts.verify.verify_g00_postclose import private_directory, task_lock


ROOT = Path(__file__).resolve().parents[2]
ROUTE = "/ws/quote"
SYMBOL = "601318.SH"
REPLICA_UNITS = {
    "replica-0": "data-platform-original-quote-0.service",
    "replica-1": "data-platform-original-quote-1.service",
}
TARGET_ROLES = frozenset((*REPLICA_UNITS, "public-entry"))
SUCCESS_REASON = "g01_capture_finished"


def _integer(value: object, minimum: int = 0) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= minimum


def validate_quote_event(event: object, symbol: str, *, first: bool) -> str:
    """Validate only the frozen wire contract; correctness is a later analysis."""
    if not isinstance(event, dict):
        raise ValueError("event_object")
    kind = event.get("type", event.get("event_type"))
    if kind == "heartbeat":
        if first:
            raise ValueError("first_frame_heartbeat")
        return "heartbeat"
    if kind in {
        "control.resync_required",
        "control.rejected",
        "control.subscription_ended",
        "transport_degraded",
        "raw.gap",
    }:
        raise ValueError("explicit_gap_or_degradation")
    if kind != "quote_snapshot":
        raise ValueError("unexpected_event_type")
    if first and event.get("partial") is not False:
        raise ValueError("initial_snapshot_partial")
    if not isinstance(event.get("partial"), bool):
        raise ValueError("partial_type")
    data = event.get("data")
    if not isinstance(data, dict) or set(data) != {symbol}:
        raise ValueError("snapshot_symbol_scope")
    quote = data[symbol]
    if not isinstance(quote, dict):
        raise ValueError("quote_object")
    if quote.get("contract_version") != "selected_quote.v1" or quote.get("schema_version") != 2:
        raise ValueError("selected_quote_contract")
    if not _integer(quote.get("selection_seq"), 0):
        raise ValueError("selection_seq")
    ttl = quote.get("freshness_ttl_ms")
    if not _integer(ttl, 0):
        raise ValueError("freshness_ttl_ms")
    if not isinstance(quote.get("book_fresh"), bool) or not isinstance(quote.get("price_fresh"), bool):
        raise ValueError("freshness_flags")
    if quote.get("selected_source") not in {"L1", "L2", "NONE"}:
        raise ValueError("selected_source")
    if not isinstance(quote.get("market_phase"), str) or not quote["market_phase"]:
        raise ValueError("market_phase")
    if not isinstance(quote.get("stale"), bool):
        raise ValueError("stale_flag")
    if ((quote["selected_source"] in {"L1", "L2"} and ttl == 0)
            or (ttl == 0 and (quote["selected_source"] != "NONE"
                              or quote["book_fresh"] or quote["price_fresh"]
                              or quote["stale"] is not True))):
        raise ValueError("freshness_ttl_ms")
    for field in ("bids", "asks"):
        levels = quote.get(field)
        if not isinstance(levels, list):
            raise ValueError(f"{field}_levels")
        for level in levels:
            if (not isinstance(level, dict)
                    or not isinstance(level.get("price"), (int, float))
                    or isinstance(level.get("price"), bool)
                    or not isinstance(level.get("volume"), (int, float))
                    or isinstance(level.get("volume"), bool)):
                raise ValueError(f"{field}_level")
    return "quote_snapshot"


def validate_g01_targets(profile: dict[str, Any]) -> tuple[dict[str, Any], ...]:
    if profile["limits"]["max_connections"] != 1:
        raise StageGateError("g01_requires_one_connection")
    if profile["symbols"] != [SYMBOL]:
        raise StageGateError("g01_single_symbol_scope")
    targets = profile.get("targets")
    if not isinstance(targets, list) or len(targets) != 3:
        raise StageGateError("g01_targets")
    by_role: dict[str, dict[str, Any]] = {}
    total_seconds = 0
    urls: set[str] = set()
    for target in targets:
        if not isinstance(target, dict) or target.get("role") not in TARGET_ROLES:
            raise StageGateError("g01_target_role")
        role = target["role"]
        if role in by_role:
            raise StageGateError("g01_target_role")
        url = target.get("url")
        if not isinstance(url, str) or url in urls:
            raise StageGateError("g01_target_url")
        parsed = urlsplit(url)
        if (parsed.scheme not in {"ws", "wss"} or parsed.username is not None
                or parsed.password is not None or parsed.fragment or parsed.path != ROUTE):
            raise StageGateError("g01_target_url")
        if parse_qs(parsed.query, strict_parsing=True) != {"symbols": [SYMBOL]}:
            raise StageGateError("g01_target_query")
        if role in REPLICA_UNITS:
            if parsed.hostname not in {"127.0.0.1", "localhost", "::1"}:
                raise StageGateError("g01_replica_must_be_loopback")
            if target.get("unit") != REPLICA_UNITS[role]:
                raise StageGateError("g01_replica_unit")
            if (not isinstance(target.get("expected_release"), str)
                    or re.fullmatch(r"[0-9a-f]{40}", target["expected_release"]) is None):
                raise StageGateError("g01_expected_release")
        elif target.get("unit") is not None:
            raise StageGateError("g01_public_unit")
        seconds = target.get("duration_seconds")
        if type(seconds) is not int or not 60 <= seconds <= 3600:
            raise StageGateError("g01_target_duration")
        total_seconds += seconds
        urls.add(url)
        by_role[role] = target
    if set(by_role) != TARGET_ROLES or total_seconds > profile["limits"]["max_wall_seconds"]:
        raise StageGateError("g01_targets")
    contract = profile.get("contract", {})
    if (contract.get("selected_quote_contract_version") != "selected_quote.v1"
            or contract.get("selected_quote_schema_version") != 2
            or type(contract.get("freshness_ttl_ms")) is not int
            or contract["freshness_ttl_ms"] <= 0):
        raise StageGateError("g01_contract")
    return tuple(by_role[role] for role in ("replica-0", "replica-1", "public-entry"))


def g01_profile_template(base: dict[str, Any]) -> dict[str, Any]:
    value = json.loads(json.dumps(base))
    value["limits"].update(max_connections=1, max_bytes=512 * 1024**2,
                           min_free_bytes=RESERVE, max_wall_seconds=1800)
    value["contract"].update(
        selected_quote_contract_version="selected_quote.v1",
        selected_quote_schema_version=2,
        freshness_ttl_ms=6000,
        source_selection="L2_PRIMARY_L1_FALLBACK",
    )
    value["targets"] = [
        {
            "role": "replica-0",
            "unit": REPLICA_UNITS["replica-0"],
            "url": f"ws://127.0.0.1:28801{ROUTE}?symbols={SYMBOL}",
            "expected_release": "FILL-40-HEX-GIT-SHA",
            "duration_seconds": 300,
        },
        {
            "role": "replica-1",
            "unit": REPLICA_UNITS["replica-1"],
            "url": f"ws://127.0.0.1:28802{ROUTE}?symbols={SYMBOL}",
            "expected_release": "FILL-40-HEX-GIT-SHA",
            "duration_seconds": 300,
        },
        {
            "role": "public-entry",
            "unit": None,
            "url": f"wss://FILL-APPROVED-HOST{ROUTE}?symbols={SYMBOL}",
            "duration_seconds": 300,
        },
    ]
    value["reference_materials"] = [
        {"kind": "selected_quote_unit_contract", "path": "FILL", "sha256": "FILL"},
        {"kind": "independent_quote_witness", "path": "FILL", "sha256": "FILL"},
        {"kind": "public_entry_configuration", "path": "FILL", "sha256": "FILL"},
    ]
    return value


def _verify_releases(snapshot: dict[str, Any], targets: tuple[dict[str, Any], ...]) -> None:
    states = snapshot.get("states")
    if not isinstance(states, dict):
        raise BudgetStop("g01_snapshot_states")
    for target in targets:
        unit = target.get("unit")
        if unit is None:
            continue
        state = states.get(unit)
        if not isinstance(state, dict) or state.get("release") != target["expected_release"]:
            raise BudgetStop("g01_replica_release")


def _capture_target(
    sink: Sink,
    target: dict[str, Any],
    end_monotonic: float,
    *,
    connector: Callable[..., Any] | None = None,
) -> dict[str, int]:
    from websockets.sync.client import connect

    counts: Counter[str] = Counter()
    first = True
    open_timeout = min(5, max(0.1, end_monotonic - time.monotonic()))
    with (connector or connect)(target["url"], proxy=None, open_timeout=open_timeout,
                                close_timeout=1, max_size=MAX_FRAME, max_queue=4,
                                ping_interval=None) as websocket:
        sink.write("connected", stage_id="G01", target_role=target["role"],
                   unit=target.get("unit"), url_sha256=hashlib.sha256(target["url"].encode()).hexdigest())
        first_deadline = time.monotonic() + 5
        last_selection_seq: int | None = None
        while time.monotonic() < end_monotonic:
            try:
                wire = websocket.recv(timeout=max(.001, min(.5, end_monotonic - time.monotonic())))
            except TimeoutError:
                if first and time.monotonic() > first_deadline:
                    raise TimeoutError("g01_first_frame_missing")
                continue
            if isinstance(wire, bytes):
                raise ValueError("g01_binary_frame")
            position = sink.frame(f"{ROUTE}#{target['role']}", wire, time.time_ns(), time.monotonic_ns())
            try:
                event = strict_json(wire)
                kind = validate_quote_event(event, SYMBOL, first=first)
                if kind == "quote_snapshot":
                    sequence = event["data"][SYMBOL]["selection_seq"]
                    if last_selection_seq is not None and sequence < last_selection_seq:
                        raise ValueError("selection_seq_regressed")
                    last_selection_seq = sequence
                counts[kind] += 1
            except Exception as exc:
                sink.write("g01_contract_failure", target_role=target["role"],
                           frame_position=position, error_type=type(exc).__name__, error=str(exc))
                raise
            first = False
        if first:
            raise TimeoutError("g01_first_frame_missing")
        sink.write("disconnected", stage_id="G01", target_role=target["role"], reason="planned_target_end")
    return dict(counts)


def _finish(sink: Sink, output: Path, metadata: dict[str, Any], reason: str,
            errors: list[dict[str, str]]) -> dict[str, Any]:
    close_error = None
    try:
        sink.close()
    except Exception as exc:
        close_error = type(exc).__name__
    state = sink.state()
    failed = (reason != SUCCESS_REASON or close_error is not None
              or bool(state["unpersisted_frames_lower_bound"]) or bool(errors))
    final = {
        **metadata,
        **state,
        "ended_at": utc(),
        "stop_reason": reason,
        "errors": errors,
        "evidence_sealed": close_error is None,
        "close_error_type": close_error,
        "execution_status": "FAIL" if failed else "PASS",
        "stage_status": "UNVERIFIED",
        "stage_pass_receipt_created": False,
        "coverage_complete": False,
        "market_correctness": "UNVERIFIED",
    }
    payload = json.dumps(final, ensure_ascii=False, indent=2).encode()
    if len(payload) > 256 * 1024:
        raise BudgetStop("g01_final_budget")
    (output / "final.json").write_bytes(payload)
    return final


def run(
    profile: dict[str, Any],
    output: Path,
    *,
    snapshotter: Callable[[], dict[str, Any]] = production_snapshot,
    connector: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    targets = validate_g01_targets(profile)
    sink = Sink(output, limit=profile["limits"]["max_bytes"],
                reserve=profile["limits"]["min_free_bytes"])
    metadata = {
        "schema": "g01_capture_result.v1",
        "stage_id": "G01",
        "run_id": output.name,
        "pid": os.getpid(),
        "started_at": utc(),
        "script_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "profile_sha256": profile["profile_sha256"],
        "predecessor_receipt_sha256": profile["predecessor_receipt"]["receipt_sha256"],
        "read_only": True,
        "production_mutations": False,
        "messages_sent": 0,
        "max_connections": 1,
        "symbol": SYMBOL,
        "route": ROUTE,
    }
    reason = SUCCESS_REASON
    errors: list[dict[str, str]] = []
    counts_by_target: dict[str, dict[str, int]] = {}
    baseline: dict[str, Any] | None = None
    overall_deadline = min(
        datetime.fromisoformat(profile["end"]).timestamp(),
        time.time() + profile["limits"]["max_wall_seconds"],
    )
    try:
        baseline = snapshotter()
        gates(baseline, profile["trade_date"])
        _verify_releases(baseline, targets)
        sink.write("production_snapshot_digest", phase="before",
                   sha256=hashlib.sha256(json.dumps(baseline, sort_keys=True).encode()).hexdigest())
        for target in targets:
            remaining = overall_deadline - time.time()
            if remaining <= 0:
                raise BudgetStop("g01_window_exhausted")
            target_end = time.monotonic() + min(target["duration_seconds"], remaining)
            counts_by_target[target["role"]] = _capture_target(
                sink, target, target_end, connector=connector,
            )
        after = snapshotter()
        gates(after, profile["trade_date"], baseline)
        _verify_releases(after, targets)
        sink.write("production_snapshot_digest", phase="after",
                   sha256=hashlib.sha256(json.dumps(after, sort_keys=True).encode()).hexdigest())
    except Exception as exc:
        reason = str(exc) if isinstance(exc, (BudgetStop, StageGateError)) else "g01_" + type(exc).__name__
        errors.append({"type": type(exc).__name__, "message": str(exc)})
        try:
            sink.write("g01_failure", error_type=type(exc).__name__, error=str(exc))
        except Exception:
            pass
    metadata["counts_by_target"] = counts_by_target
    metadata["targets_completed"] = sorted(counts_by_target)
    return _finish(sink, output, metadata, reason, errors)


def _write_template(path: Path) -> str:
    from scripts.verify.serial_acceptance import profile_template, write_document_exclusive

    return write_document_exclusive(path, g01_profile_template(profile_template("G01")))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write-template", type=Path)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--profile", type=Path)
    parser.add_argument("--predecessor-receipt", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--lock", type=Path)
    parser.add_argument("--control-root", type=Path, default=ROOT)
    args = parser.parse_args(argv)
    if args.write_template is not None:
        sha256 = _write_template(args.write_template)
        print(json.dumps({"mode": "G01_TEMPLATE_WRITTEN_NO_NETWORK", "path": str(args.write_template),
                          "sha256": sha256}, ensure_ascii=False))
        return 0
    if not args.execute:
        print(json.dumps({"mode": "G01_DRY_RUN_NO_NETWORK", "stage_id": "G01",
                          "predecessor": "G00", "route": ROUTE, "symbol": SYMBOL,
                          "target_order": ["replica-0", "replica-1", "public-entry"],
                          "max_connections": 1, "messages_sent": 0,
                          "stage_pass_receipt_created": False}, ensure_ascii=False))
        return 0
    if any(value is None for value in (args.profile, args.predecessor_receipt, args.output, args.lock)):
        raise StageGateError("g01_execute_arguments")
    control_root = args.control_root.resolve()
    if not (control_root / ".git").exists():
        raise StageGateError("control_root_not_repository")
    expected_lock = (control_root / "artifacts/acceptance-production-consumer.lock").resolve()
    if args.lock.resolve() != expected_lock:
        raise StageGateError("wrong_shared_lock")
    output = args.output.resolve()
    if output.parent != (control_root / "artifacts").resolve() or not output.name.startswith("g01-"):
        raise StageGateError("g01_output_scope")
    profile = validate_profile(args.profile, stage_id="G01",
                               predecessor_receipt=args.predecessor_receipt, execute=True)
    validate_g01_targets(profile)
    with task_lock(args.lock):
        private_directory(output)
        result = run(profile, output)
    print(json.dumps({key: result[key] for key in (
        "run_id", "execution_status", "stage_status", "stop_reason",
        "stage_pass_receipt_created",
    )}, ensure_ascii=False))
    return 0 if result["execution_status"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
