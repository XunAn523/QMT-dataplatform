"""Prewritten G05 four-original-route joint read-only capture.

Execution requires the complete digest-linked G00-G04 receipt chain.  The four
approved public routes occupy exactly four sockets and receive no client
messages.  This collector only preserves joint-window evidence; it never emits
the human-reviewed G05 PASS receipt.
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
import threading
import time
from typing import Any, Callable
from urllib.parse import parse_qs, urlsplit

from scripts.verify.acceptance_snapshot import PROTECTED, collect as production_snapshot
from scripts.verify.accept_g01_original_quote import SYMBOL, validate_quote_event
from scripts.verify.accept_g02_g04_original_feeds import STAGES as ORIGINAL_STAGES, validate_original_event
from scripts.verify.monitor_acceptance_window import BudgetStop, MAX_FRAME, RESERVE, Sink, gates, strict_json, utc
from scripts.verify.serial_acceptance import (
    StageGateError,
    profile_template,
    validate_profile,
    verify_receipt_chain,
    write_document_exclusive,
)
from scripts.verify.verify_g00_postclose import private_directory, task_lock


ROOT = Path(__file__).resolve().parents[2]
ROUTES = (
    "/ws/quote",
    "/ws/poller/l2/quote",
    "/ws/poller/l2/order",
    "/ws/poller/l2/transaction",
)
ROUTE_STAGE = {
    "/ws/poller/l2/quote": ORIGINAL_STAGES["G02"],
    "/ws/poller/l2/order": ORIGINAL_STAGES["G03"],
    "/ws/poller/l2/transaction": ORIGINAL_STAGES["G04"],
}


def g05_profile_template() -> dict[str, Any]:
    value = profile_template("G05")
    value["limits"].update(max_connections=4, max_bytes=4 * 1024**3,
                           min_free_bytes=RESERVE, max_wall_seconds=8100)
    value["contract"].update(
        connection_model="four_original_routes_continuous",
        client_messages_sent=0,
        initial_types={
            "/ws/quote": "quote_snapshot",
            "/ws/poller/l2/quote": "l2_snapshot",
            "/ws/poller/l2/order": "subscribed",
            "/ws/poller/l2/transaction": "subscribed",
        },
        source_subscription_count=32,
    )
    value["targets"] = [
        {"route": route, "url": f"wss://FILL-APPROVED-HOST{route}?symbols={SYMBOL}"}
        for route in ROUTES
    ]
    value["expected_original_releases"] = {unit: "FILL-40-HEX-GIT-SHA" for unit in PROTECTED[:8]}
    value["reference_materials"] = [
        {"kind": "g00_to_g04_receipt_chain", "path": "FILL", "sha256": "FILL"},
        {"kind": "independent_four_route_witness", "path": "FILL", "sha256": "FILL"},
        {"kind": "public_entry_configuration", "path": "FILL", "sha256": "FILL"},
    ]
    return value


def validate_g05_profile(profile: dict[str, Any]) -> tuple[dict[str, str], ...]:
    if profile["limits"]["max_connections"] != 4 or profile["symbols"] != [SYMBOL]:
        raise StageGateError("g05_connection_or_symbol_scope")
    contract = profile.get("contract", {})
    if (contract.get("connection_model") != "four_original_routes_continuous"
            or contract.get("client_messages_sent") != 0
            or contract.get("source_subscription_count") != 32
            or set(contract.get("initial_types", {})) != set(ROUTES)):
        raise StageGateError("g05_contract")
    targets = profile.get("targets")
    if not isinstance(targets, list) or len(targets) != 4:
        raise StageGateError("g05_targets")
    by_route: dict[str, dict[str, str]] = {}
    urls: set[str] = set()
    for target in targets:
        if not isinstance(target, dict) or target.get("route") not in ROUTES:
            raise StageGateError("g05_target_route")
        route = target["route"]
        if route in by_route:
            raise StageGateError("g05_target_route")
        url = target.get("url")
        if not isinstance(url, str) or url in urls:
            raise StageGateError("g05_target_url")
        parsed = urlsplit(url)
        if (parsed.scheme not in {"ws", "wss"} or parsed.username is not None
                or parsed.password is not None or parsed.fragment or parsed.path != route
                or parse_qs(parsed.query, strict_parsing=True) != {"symbols": [SYMBOL]}):
            raise StageGateError("g05_target_url")
        by_route[route] = target
        urls.add(url)
    releases = profile.get("expected_original_releases")
    if not isinstance(releases, dict) or set(releases) != set(PROTECTED[:8]):
        raise StageGateError("g05_release_profile")
    if any(not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{40}", value) is None
           for value in releases.values()):
        raise StageGateError("g05_release_profile")
    return tuple(by_route[route] for route in ROUTES)


def _verify_releases(snapshot: dict[str, Any], profile: dict[str, Any]) -> None:
    states = snapshot.get("states")
    if not isinstance(states, dict):
        raise BudgetStop("g05_snapshot_states")
    for unit, expected in profile["expected_original_releases"].items():
        state = states.get(unit)
        if not isinstance(state, dict) or state.get("release") != expected:
            raise BudgetStop("g05_original_release")


def _validate(route: str, event: object, *, first: bool) -> str:
    if route == "/ws/quote":
        return validate_quote_event(event, SYMBOL, first=first)
    return validate_original_event(ROUTE_STAGE[route], event, first=first)


def _route_worker(route: str, url: str, sink: Sink, deadline: float, stop: threading.Event,
                  counts: dict[str, dict[str, int]], errors: list[dict[str, str]], lock: threading.Lock,
                  *, connector: Callable[..., Any] | None = None) -> None:
    from websockets.sync.client import connect

    local: Counter[str] = Counter()
    first = True
    try:
        with (connector or connect)(url, proxy=None, open_timeout=min(5, max(.1, deadline - time.monotonic())),
                                    close_timeout=1, max_size=MAX_FRAME, max_queue=4,
                                    ping_interval=None) as websocket:
            sink.write("connected", stage_id="G05", route=route,
                       url_sha256=hashlib.sha256(url.encode()).hexdigest())
            first_deadline = time.monotonic() + 5
            while not stop.is_set() and time.monotonic() < deadline:
                try:
                    wire = websocket.recv(timeout=max(.001, min(.5, deadline - time.monotonic())))
                except TimeoutError:
                    if first and time.monotonic() > first_deadline:
                        raise TimeoutError("g05_first_frame_missing")
                    continue
                if isinstance(wire, bytes):
                    raise ValueError("g05_binary_frame")
                position = sink.frame(route, wire, time.time_ns(), time.monotonic_ns())
                try:
                    kind = _validate(route, strict_json(wire), first=first)
                    local[kind] += 1
                except Exception as exc:
                    sink.write("g05_contract_failure", route=route, frame_position=position,
                               error_type=type(exc).__name__, error=str(exc))
                    raise
                first = False
            if first:
                raise TimeoutError("g05_first_frame_missing")
            sink.write("disconnected", stage_id="G05", route=route,
                       reason="peer_failure" if stop.is_set() else "planned_window_end")
    except Exception as exc:
        with lock:
            errors.append({"route": route, "type": type(exc).__name__, "message": str(exc)})
        stop.set()
    finally:
        with lock:
            counts[route] = dict(local)


def _finish(sink: Sink, output: Path, metadata: dict[str, Any], reason: str,
            errors: list[dict[str, str]], threads_alive: int) -> dict[str, Any]:
    close_error = None
    if threads_alive:
        state = {"frames": None, "bytes": None, "counts": {}, "first": {}, "last": {},
                 "unpersisted_frames_lower_bound": None, "pending_logical_bytes": None,
                 "pending_frames": None, "metrics": {}}
        close_error = "receiver_shutdown_timeout"
    else:
        try:
            sink.close()
        except Exception as exc:
            close_error = type(exc).__name__
        state = sink.state()
    failed = (reason != "g05_capture_finished" or close_error is not None
              or bool(state["unpersisted_frames_lower_bound"]) or bool(errors))
    final = {
        **metadata, **state, "ended_at": utc(), "stop_reason": reason, "errors": errors,
        "threads_still_alive": threads_alive, "evidence_sealed": close_error is None,
        "close_error_type": close_error, "execution_status": "FAIL" if failed else "PASS",
        "stage_status": "UNVERIFIED", "stage_pass_receipt_created": False,
        "coverage_complete": False, "market_correctness": "UNVERIFIED",
    }
    payload = json.dumps(final, ensure_ascii=False, indent=2).encode()
    if len(payload) > 256 * 1024:
        raise BudgetStop("g05_final_budget")
    (output / "final.json").write_bytes(payload)
    return final


def run(profile: dict[str, Any], output: Path, *,
        snapshotter: Callable[[], dict[str, Any]] = production_snapshot,
        connector: Callable[..., Any] | None = None) -> dict[str, Any]:
    targets = validate_g05_profile(profile)
    sink = Sink(output, limit=profile["limits"]["max_bytes"],
                reserve=profile["limits"]["min_free_bytes"])
    metadata = {
        "schema": "g05_joint_capture_result.v1", "stage_id": "G05", "run_id": output.name,
        "pid": os.getpid(), "started_at": utc(),
        "script_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "profile_sha256": profile["profile_sha256"],
        "predecessor_receipt_sha256": profile["predecessor_receipt"]["receipt_sha256"],
        "receipt_chain_sha256": [item["receipt_sha256"] for item in profile["receipt_chain"]],
        "read_only": True, "production_mutations": False, "messages_sent": 0,
        "max_connections": 4, "symbol": SYMBOL, "routes": list(ROUTES),
    }
    errors: list[dict[str, str]] = []
    counts: dict[str, dict[str, int]] = {}
    state_lock = threading.Lock()
    stop = threading.Event()
    reason = "g05_capture_finished"
    threads: list[threading.Thread] = []
    baseline: dict[str, Any] | None = None
    deadline_wall = min(datetime.fromisoformat(profile["end"]).timestamp(),
                        time.time() + profile["limits"]["max_wall_seconds"])
    deadline = time.monotonic() + max(0, deadline_wall - time.time())
    try:
        baseline = snapshotter()
        gates(baseline, profile["trade_date"])
        _verify_releases(baseline, profile)
        sink.write("production_snapshot_digest", phase="before",
                   sha256=hashlib.sha256(json.dumps(baseline, sort_keys=True).encode()).hexdigest())
        for target in targets:
            thread = threading.Thread(
                target=_route_worker,
                args=(target["route"], target["url"], sink, deadline, stop, counts, errors, state_lock),
                kwargs={"connector": connector}, daemon=False,
                name=f"g05-{target['route'].rsplit('/', 1)[-1]}",
            )
            threads.append(thread)
            thread.start()
        for thread in threads:
            thread.join(max(0, deadline - time.monotonic() + 1))
        if errors:
            reason = "g05_route_failure"
        if any(thread.is_alive() for thread in threads):
            stop.set()
            reason = "g05_receiver_shutdown_timeout"
        after = snapshotter()
        gates(after, profile["trade_date"], baseline)
        _verify_releases(after, profile)
        sink.write("production_snapshot_digest", phase="after",
                   sha256=hashlib.sha256(json.dumps(after, sort_keys=True).encode()).hexdigest())
    except Exception as exc:
        stop.set()
        reason = str(exc) if isinstance(exc, (BudgetStop, StageGateError)) else "g05_" + type(exc).__name__
        errors.append({"route": "control", "type": type(exc).__name__, "message": str(exc)})
    finally:
        stop.set()
        shutdown_deadline = time.monotonic() + 5
        for thread in threads:
            thread.join(max(0, shutdown_deadline - time.monotonic()))
    metadata["counts_by_route"] = counts
    metadata["routes_completed"] = sorted(counts)
    alive = sum(thread.is_alive() for thread in threads)
    return _finish(sink, output, metadata, reason, errors, alive)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write-template", type=Path)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--profile", type=Path)
    parser.add_argument("--receipt-chain", type=Path, action="append", default=[])
    parser.add_argument("--output", type=Path)
    parser.add_argument("--lock", type=Path)
    parser.add_argument("--control-root", type=Path, default=ROOT)
    args = parser.parse_args(argv)
    if args.write_template is not None:
        sha256 = write_document_exclusive(args.write_template, g05_profile_template())
        print(json.dumps({"mode": "G05_TEMPLATE_WRITTEN_NO_NETWORK", "path": str(args.write_template),
                          "sha256": sha256}, ensure_ascii=False))
        return 0
    if not args.execute:
        print(json.dumps({"mode": "G05_DRY_RUN_NO_NETWORK", "stage_id": "G05",
                          "predecessor": "G04", "routes": list(ROUTES), "symbol": SYMBOL,
                          "max_connections": 4, "messages_sent": 0,
                          "stage_pass_receipt_created": False}, ensure_ascii=False))
        return 0
    if args.profile is None or args.output is None or args.lock is None:
        raise StageGateError("g05_execute_arguments")
    chain = verify_receipt_chain(args.receipt_chain, final_stage="G04")
    profile = validate_profile(args.profile, stage_id="G05",
                               predecessor_receipt=args.receipt_chain[-1], execute=True)
    profile["receipt_chain"] = chain
    validate_g05_profile(profile)
    control_root = args.control_root.resolve()
    if not (control_root / ".git").exists():
        raise StageGateError("control_root_not_repository")
    expected_lock = (control_root / "artifacts/acceptance-production-consumer.lock").resolve()
    if args.lock.resolve() != expected_lock:
        raise StageGateError("wrong_shared_lock")
    output = args.output.resolve()
    if output.parent != (control_root / "artifacts").resolve() or not output.name.startswith("g05-"):
        raise StageGateError("g05_output_scope")
    with task_lock(args.lock):
        private_directory(output)
        result = run(profile, output)
    print(json.dumps({key: result[key] for key in (
        "run_id", "execution_status", "stage_status", "stop_reason", "stage_pass_receipt_created",
    )}, ensure_ascii=False))
    return 0 if result["execution_status"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
