"""Prewritten read-only collectors for G02-G04 original Poller WS routes.

Each stage is unlocked only by the exact previous PASS receipt.  Replica 0,
replica 1, and the approved public entry are observed serially with one socket;
the client sends no WebSocket message and creates no stage PASS receipt.
"""
from __future__ import annotations

import argparse
from collections import Counter
from dataclasses import dataclass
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
from scripts.verify.monitor_acceptance_window import BudgetStop, MAX_FRAME, RESERVE, Sink, gates, strict_json, utc
from scripts.verify.serial_acceptance import StageGateError, profile_template, validate_profile, write_document_exclusive
from scripts.verify.verify_g00_postclose import private_directory, task_lock


ROOT = Path(__file__).resolve().parents[2]
SYMBOL = "601318.SH"


@dataclass(frozen=True)
class OriginalStage:
    stage_id: str
    route: str
    service_name: str
    first_type: str
    business_type: str
    period: str
    first_port: int

    @property
    def units(self) -> dict[str, str]:
        return {
            f"replica-{replica}": f"data-platform-original-{self.service_name}-{replica}.service"
            for replica in range(2)
        }


STAGES = {
    value.stage_id: value
    for value in (
        OriginalStage("G02", "/ws/poller/l2/quote", "l2quote", "l2_snapshot",
                      "l2_snapshot", "l2quote", 28803),
        OriginalStage("G03", "/ws/poller/l2/order", "order", "subscribed",
                      "l2_order_batch", "l2order", 28805),
        OriginalStage("G04", "/ws/poller/l2/transaction", "transaction", "subscribed",
                      "l2_transaction_batch", "l2transaction", 28807),
    )
}
TARGET_ROLES = frozenset(("replica-0", "replica-1", "public-entry"))


def _integer(value: object, minimum: int = 0) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= minimum


def _control_or_heartbeat(event: dict[str, Any], *, first: bool) -> str | None:
    kind = event.get("type", event.get("event_type"))
    if kind == "heartbeat":
        if first:
            raise ValueError("first_frame_heartbeat")
        return "heartbeat"
    if kind in {
        "control.resync_required", "control.rejected", "control.subscription_ended",
        "transport_degraded", "raw.gap",
    }:
        raise ValueError("explicit_gap_or_degradation")
    return None


def validate_original_event(stage: OriginalStage, event: object, *, first: bool) -> str:
    if not isinstance(event, dict):
        raise ValueError("event_object")
    special = _control_or_heartbeat(event, first=first)
    if special is not None:
        return special
    kind = event.get("type")
    if first and kind != stage.first_type:
        raise ValueError("unexpected_initial_type")
    if stage.stage_id == "G02":
        if kind != "l2_snapshot":
            raise ValueError("unexpected_event_type")
        if (event.get("contract_version") != "qmt_l2_ws.v1" or event.get("period") != "l2quote"
                or event.get("source") != "qmt_l2_subscribe" or event.get("strict_l2") is not True):
            raise ValueError("l2_quote_contract")
        if first and event.get("partial") is not False:
            raise ValueError("initial_snapshot_partial")
        if not isinstance(event.get("partial"), bool):
            raise ValueError("partial_type")
        data = event.get("data")
        if not isinstance(data, dict) or set(data) != {SYMBOL} or event.get(SYMBOL) != data[SYMBOL]:
            raise ValueError("l2_quote_alias")
        entry = data[SYMBOL]
        if not isinstance(entry, dict) or entry.get("symbol") != SYMBOL:
            raise ValueError("l2_quote_symbol")
        if entry.get("source_policy") != "l2_strict" or entry.get("selected_source") not in {"L2", "NONE"}:
            raise ValueError("l2_quote_source")
        records = entry.get("records")
        if records is not None:
            if not isinstance(records, list) or any(not isinstance(record, dict) for record in records):
                raise ValueError("l2_quote_records")
            if entry.get("selected_source") == "L2" and (
                    not records or entry.get("orderbook") != records[-1]):
                raise ValueError("l2_quote_last_record")
        return kind
    if first:
        if (kind != "subscribed" or event.get("contract_version") != "qmt_l2_ws.v1"
                or event.get("period") != stage.period or event.get("source") != "qmt_l2_subscribe"
                or event.get("history_replay") is not False or event.get("symbols") != [SYMBOL]
                or not _integer(event.get("server_ts_ns"), 1)):
            raise ValueError("subscription_contract")
        if "server_send_ts_ns" in event:
            raise ValueError("subscription_contract")
        return kind
    if kind != stage.business_type:
        raise ValueError("unexpected_event_type")
    if (event.get("contract_version") != "qmt_l2_ws.v1" or event.get("period") != stage.period
            or event.get("source") != "qmt_l2_subscribe" or event.get("symbol") != SYMBOL):
        raise ValueError("batch_contract")
    records = event.get("records")
    if (not isinstance(records, list) or not records
            or any(not isinstance(record, dict) for record in records)
            or event.get("record_count") != len(records)):
        raise ValueError("batch_records")
    for field in ("native_callback_seq", "period_callback_seq", "symbol_period_seq",
                  "qmt_callback_received_ts_ns", "server_received_ts_ns", "server_send_ts_ns"):
        if not _integer(event.get(field), 1):
            raise ValueError("batch_identity")
    for field in ("callback_id", "event_id", "producer_epoch"):
        if not isinstance(event.get(field), str) or not event[field]:
            raise ValueError("batch_identity")
    return kind


def stage_profile_template(stage: OriginalStage) -> dict[str, Any]:
    value = profile_template(stage.stage_id)
    value["limits"].update(max_connections=1, max_bytes=1024 * 1024**2,
                           min_free_bytes=RESERVE, max_wall_seconds=1800)
    value["contract"].update(
        wire_contract_version="qmt_l2_ws.v1",
        period=stage.period,
        first_type=stage.first_type,
        business_type=stage.business_type,
        client_messages_sent=0,
    )
    value["targets"] = [
        {
            "role": f"replica-{replica}",
            "unit": stage.units[f"replica-{replica}"],
            "url": f"ws://127.0.0.1:{stage.first_port + replica}{stage.route}?symbols={SYMBOL}",
            "expected_release": "FILL-40-HEX-GIT-SHA",
            "duration_seconds": 300,
        }
        for replica in range(2)
    ] + [{
        "role": "public-entry",
        "unit": None,
        "url": f"wss://FILL-APPROVED-HOST{stage.route}?symbols={SYMBOL}",
        "duration_seconds": 300,
    }]
    value["reference_materials"] = [
        {"kind": f"{stage.period}_unit_contract", "path": "FILL", "sha256": "FILL"},
        {"kind": f"independent_{stage.period}_witness", "path": "FILL", "sha256": "FILL"},
        {"kind": "public_entry_configuration", "path": "FILL", "sha256": "FILL"},
    ]
    return value


def validate_targets(stage: OriginalStage, profile: dict[str, Any]) -> tuple[dict[str, Any], ...]:
    if profile["limits"]["max_connections"] != 1 or profile["symbols"] != [SYMBOL]:
        raise StageGateError("original_stage_connection_or_symbol_scope")
    targets = profile.get("targets")
    if not isinstance(targets, list) or len(targets) != 3:
        raise StageGateError("original_stage_targets")
    by_role: dict[str, dict[str, Any]] = {}
    urls: set[str] = set()
    seconds_total = 0
    for target in targets:
        if not isinstance(target, dict) or target.get("role") not in TARGET_ROLES:
            raise StageGateError("original_stage_target_role")
        role = target["role"]
        if role in by_role:
            raise StageGateError("original_stage_target_role")
        url = target.get("url")
        if not isinstance(url, str) or url in urls:
            raise StageGateError("original_stage_target_url")
        parsed = urlsplit(url)
        if (parsed.scheme not in {"ws", "wss"} or parsed.username is not None
                or parsed.password is not None or parsed.fragment or parsed.path != stage.route
                or parse_qs(parsed.query, strict_parsing=True) != {"symbols": [SYMBOL]}):
            raise StageGateError("original_stage_target_url")
        if role in stage.units:
            if parsed.hostname not in {"127.0.0.1", "localhost", "::1"}:
                raise StageGateError("original_stage_replica_loopback")
            if target.get("unit") != stage.units[role]:
                raise StageGateError("original_stage_replica_unit")
            if (not isinstance(target.get("expected_release"), str)
                    or re.fullmatch(r"[0-9a-f]{40}", target["expected_release"]) is None):
                raise StageGateError("original_stage_release")
        elif target.get("unit") is not None:
            raise StageGateError("original_stage_public_unit")
        seconds = target.get("duration_seconds")
        if type(seconds) is not int or not 60 <= seconds <= 3600:
            raise StageGateError("original_stage_duration")
        seconds_total += seconds
        urls.add(url)
        by_role[role] = target
    if set(by_role) != TARGET_ROLES or seconds_total > profile["limits"]["max_wall_seconds"]:
        raise StageGateError("original_stage_targets")
    contract = profile.get("contract", {})
    if (contract.get("wire_contract_version") != "qmt_l2_ws.v1"
            or contract.get("period") != stage.period or contract.get("first_type") != stage.first_type
            or contract.get("business_type") != stage.business_type
            or contract.get("client_messages_sent") != 0):
        raise StageGateError("original_stage_contract")
    return tuple(by_role[role] for role in ("replica-0", "replica-1", "public-entry"))


def _verify_releases(stage: OriginalStage, snapshot: dict[str, Any],
                     targets: tuple[dict[str, Any], ...]) -> None:
    states = snapshot.get("states")
    if not isinstance(states, dict):
        raise BudgetStop("original_stage_snapshot_states")
    for target in targets:
        unit = target.get("unit")
        if unit is not None and (
                not isinstance(states.get(unit), dict)
                or states[unit].get("release") != target["expected_release"]):
            raise BudgetStop(f"{stage.stage_id.lower()}_replica_release")


def _capture_target(stage: OriginalStage, sink: Sink, target: dict[str, Any], end_monotonic: float,
                    *, connector: Callable[..., Any] | None = None) -> dict[str, int]:
    from websockets.sync.client import connect

    counts: Counter[str] = Counter()
    first = True
    with (connector or connect)(target["url"], proxy=None,
                                open_timeout=min(5, max(.1, end_monotonic - time.monotonic())),
                                close_timeout=1, max_size=MAX_FRAME, max_queue=4,
                                ping_interval=None) as websocket:
        sink.write("connected", stage_id=stage.stage_id, target_role=target["role"],
                   unit=target.get("unit"), url_sha256=hashlib.sha256(target["url"].encode()).hexdigest())
        first_deadline = time.monotonic() + 5
        last_sequences: tuple[int, int, int] | None = None
        while time.monotonic() < end_monotonic:
            try:
                wire = websocket.recv(timeout=max(.001, min(.5, end_monotonic - time.monotonic())))
            except TimeoutError:
                if first and time.monotonic() > first_deadline:
                    raise TimeoutError("original_stage_first_frame_missing")
                continue
            if isinstance(wire, bytes):
                raise ValueError("original_stage_binary_frame")
            position = sink.frame(f"{stage.route}#{target['role']}", wire,
                                  time.time_ns(), time.monotonic_ns())
            try:
                event = strict_json(wire)
                kind = validate_original_event(stage, event, first=first)
                if kind == stage.business_type and stage.stage_id in {"G03", "G04"}:
                    current = tuple(event[field] for field in (
                        "native_callback_seq", "period_callback_seq", "symbol_period_seq"))
                    if last_sequences is not None and any(now < previous for now, previous in zip(current, last_sequences)):
                        raise ValueError("batch_sequence_regressed")
                    last_sequences = current
                counts[kind] += 1
            except Exception as exc:
                sink.write("original_stage_contract_failure", stage_id=stage.stage_id,
                           target_role=target["role"], frame_position=position,
                           error_type=type(exc).__name__, error=str(exc))
                raise
            first = False
        if first:
            raise TimeoutError("original_stage_first_frame_missing")
        sink.write("disconnected", stage_id=stage.stage_id, target_role=target["role"],
                   reason="planned_target_end")
    return dict(counts)


def _finish(sink: Sink, output: Path, metadata: dict[str, Any], reason: str,
            errors: list[dict[str, str]]) -> dict[str, Any]:
    close_error = None
    try:
        sink.close()
    except Exception as exc:
        close_error = type(exc).__name__
    state = sink.state()
    failed = (reason != "stage_capture_finished" or close_error is not None
              or bool(state["unpersisted_frames_lower_bound"]) or bool(errors))
    final = {
        **metadata, **state, "ended_at": utc(), "stop_reason": reason, "errors": errors,
        "evidence_sealed": close_error is None, "close_error_type": close_error,
        "execution_status": "FAIL" if failed else "PASS", "stage_status": "UNVERIFIED",
        "stage_pass_receipt_created": False, "coverage_complete": False,
        "market_correctness": "UNVERIFIED",
    }
    payload = json.dumps(final, ensure_ascii=False, indent=2).encode()
    if len(payload) > 256 * 1024:
        raise BudgetStop("original_stage_final_budget")
    (output / "final.json").write_bytes(payload)
    return final


def run(stage: OriginalStage, profile: dict[str, Any], output: Path, *,
        snapshotter: Callable[[], dict[str, Any]] = production_snapshot,
        connector: Callable[..., Any] | None = None) -> dict[str, Any]:
    targets = validate_targets(stage, profile)
    sink = Sink(output, limit=profile["limits"]["max_bytes"],
                reserve=profile["limits"]["min_free_bytes"])
    metadata = {
        "schema": "original_stage_capture_result.v1", "stage_id": stage.stage_id,
        "run_id": output.name, "pid": os.getpid(), "started_at": utc(),
        "script_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "profile_sha256": profile["profile_sha256"],
        "predecessor_receipt_sha256": profile["predecessor_receipt"]["receipt_sha256"],
        "read_only": True, "production_mutations": False, "messages_sent": 0,
        "max_connections": 1, "symbol": SYMBOL, "route": stage.route,
    }
    reason = "stage_capture_finished"
    errors: list[dict[str, str]] = []
    counts_by_target: dict[str, dict[str, int]] = {}
    deadline = min(datetime.fromisoformat(profile["end"]).timestamp(),
                   time.time() + profile["limits"]["max_wall_seconds"])
    try:
        baseline = snapshotter()
        gates(baseline, profile["trade_date"])
        _verify_releases(stage, baseline, targets)
        sink.write("production_snapshot_digest", phase="before",
                   sha256=hashlib.sha256(json.dumps(baseline, sort_keys=True).encode()).hexdigest())
        for target in targets:
            remaining = deadline - time.time()
            if remaining <= 0:
                raise BudgetStop("original_stage_window_exhausted")
            counts_by_target[target["role"]] = _capture_target(
                stage, sink, target,
                time.monotonic() + min(target["duration_seconds"], remaining),
                connector=connector,
            )
        after = snapshotter()
        gates(after, profile["trade_date"], baseline)
        _verify_releases(stage, after, targets)
        sink.write("production_snapshot_digest", phase="after",
                   sha256=hashlib.sha256(json.dumps(after, sort_keys=True).encode()).hexdigest())
    except Exception as exc:
        reason = str(exc) if isinstance(exc, (BudgetStop, StageGateError)) else stage.stage_id.lower() + "_" + type(exc).__name__
        errors.append({"type": type(exc).__name__, "message": str(exc)})
        try:
            sink.write("original_stage_failure", stage_id=stage.stage_id,
                       error_type=type(exc).__name__, error=str(exc))
        except Exception:
            pass
    metadata["counts_by_target"] = counts_by_target
    metadata["targets_completed"] = sorted(counts_by_target)
    return _finish(sink, output, metadata, reason, errors)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", choices=tuple(STAGES), required=True)
    parser.add_argument("--write-template", type=Path)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--profile", type=Path)
    parser.add_argument("--predecessor-receipt", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--lock", type=Path)
    parser.add_argument("--control-root", type=Path, default=ROOT)
    args = parser.parse_args(argv)
    stage = STAGES[args.stage]
    if args.write_template is not None:
        sha256 = write_document_exclusive(args.write_template, stage_profile_template(stage))
        print(json.dumps({"mode": f"{stage.stage_id}_TEMPLATE_WRITTEN_NO_NETWORK",
                          "path": str(args.write_template), "sha256": sha256}, ensure_ascii=False))
        return 0
    if not args.execute:
        print(json.dumps({"mode": f"{stage.stage_id}_DRY_RUN_NO_NETWORK", "stage_id": stage.stage_id,
                          "predecessor": f"G{int(stage.stage_id[1:]) - 1:02d}", "route": stage.route,
                          "symbol": SYMBOL, "target_order": ["replica-0", "replica-1", "public-entry"],
                          "max_connections": 1, "messages_sent": 0,
                          "stage_pass_receipt_created": False}, ensure_ascii=False))
        return 0
    if any(value is None for value in (args.profile, args.predecessor_receipt, args.output, args.lock)):
        raise StageGateError("original_stage_execute_arguments")
    control_root = args.control_root.resolve()
    if not (control_root / ".git").exists():
        raise StageGateError("control_root_not_repository")
    expected_lock = (control_root / "artifacts/acceptance-production-consumer.lock").resolve()
    if args.lock.resolve() != expected_lock:
        raise StageGateError("wrong_shared_lock")
    output = args.output.resolve()
    if output.parent != (control_root / "artifacts").resolve() or not output.name.startswith(stage.stage_id.lower() + "-"):
        raise StageGateError("original_stage_output_scope")
    profile = validate_profile(args.profile, stage_id=stage.stage_id,
                               predecessor_receipt=args.predecessor_receipt, execute=True)
    validate_targets(stage, profile)
    with task_lock(args.lock):
        private_directory(output)
        result = run(stage, profile, output)
    print(json.dumps({key: result[key] for key in (
        "run_id", "stage_id", "execution_status", "stage_status", "stop_reason",
        "stage_pass_receipt_created",
    )}, ensure_ascii=False))
    return 0 if result["execution_status"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
