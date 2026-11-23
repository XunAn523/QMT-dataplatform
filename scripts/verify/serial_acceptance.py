"""Fail-closed planning and predecessor gates for the G00-G14 acceptance chain.

This module never opens a socket, starts a process, or changes production.  It
turns the human G00-G14 plan into machine-readable stage definitions and checks
the immutable PASS receipt required before the next stage may execute.
"""
from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
from typing import Any


SHANGHAI = timezone(timedelta(hours=8))
GIB = 1024**3
MAX_DOCUMENT_BYTES = 256 * 1024
FULL_SHA = re.compile(r"[0-9a-f]{64}")
STAGE_ID = re.compile(r"G(?:0[0-9]|1[0-4])")


class StageGateError(RuntimeError):
    """A profile or predecessor receipt does not authorize stage execution."""


@dataclass(frozen=True)
class StageSpec:
    stage_id: str
    predecessor: str | None
    next_stage: str | None
    title: str
    routes_or_functions: tuple[str, ...]
    required_cases: tuple[str, ...]
    max_connections: int
    real_market_required: bool


def _spec(
    stage_id: str,
    title: str,
    routes: tuple[str, ...],
    cases: tuple[str, ...],
    max_connections: int,
    *,
    real_market: bool,
) -> StageSpec:
    number = int(stage_id[1:])
    predecessor = None if number == 0 else f"G{number - 1:02d}"
    next_stage = None if number == 14 else f"G{number + 1:02d}"
    return StageSpec(
        stage_id,
        predecessor,
        next_stage,
        title,
        routes,
        cases,
        max_connections,
        real_market,
    )


STAGES: dict[str, StageSpec] = {
    item.stage_id: item
    for item in (
        _spec("G00", "验收工具及批准 profile", ("local-tooling",),
              ("tool_safety", "evidence_integrity", "approved_scope", "real_market_capacity"), 4,
              real_market=True),
        _spec("G01", "原始 quote", ("/ws/quote",),
              ("contract", "source_selection", "phase_freshness", "independent_reference",
               "replica_identity", "continuous_delivery", "protection"), 1, real_market=True),
        _spec("G02", "原始 L2 quote", ("/ws/poller/l2/quote",),
              ("contract", "alias_dedup", "units", "independent_reference", "replica_identity",
               "continuous_delivery", "protection"), 1, real_market=True),
        _spec("G03", "原始逐笔委托", ("/ws/poller/l2/order",),
              ("contract", "complete_batches", "identity_ordering", "independent_reference",
               "replica_identity", "continuous_delivery", "protection"), 1, real_market=True),
        _spec("G04", "原始逐笔成交", ("/ws/poller/l2/transaction",),
              ("contract", "complete_batches", "identity_units", "independent_reference",
               "replica_identity", "continuous_delivery", "protection"), 1, real_market=True),
        _spec("G05", "原始四路联合硬门禁",
              ("/ws/quote", "/ws/poller/l2/quote", "/ws/poller/l2/order",
               "/ws/poller/l2/transaction"),
              ("g01_to_g04_receipts", "eight_gateway_identity", "subscriptions_32",
               "four_route_continuity", "independent_reference", "resource_isolation",
               "protection", "human_signoff"), 4, real_market=True),
        _spec("G06", "新 raw", ("/ws/raw",),
              ("binary_contract", "original_fact_mapping", "delivery", "recovery",
               "replica_identity", "protection"), 3, real_market=True),
        _spec("G07", "拟合 L2 book", ("/ws/l2-book",),
              ("independent_initial_state", "numeric_correctness", "quality_state",
               "replica_determinism", "delivery", "recovery", "protection"), 3,
              real_market=True),
        _spec("G08", "实时 bars", ("/ws/bars",),
              ("one_minute", "five_minute", "fifteen_minute", "thirty_minute",
               "sixty_minute", "lineage_state", "independent_reference", "delivery",
               "protection"), 3, real_market=True),
        _spec("G09", "HTTP latest 和兼容分发", ("HTTP-26001", "latest-receivers", "Redis", "compat-writer"),
              ("route_inventory", "data_readiness", "replica_consistency", "ttl_degradation",
               "compatibility", "protection"), 1, real_market=True),
        _spec("G10", "WAL 和 checkpoint", ("WAL", "durable-cursor", "checkpoint"),
              ("fixed_interval", "fact_integrity", "commit_order", "restart_equivalence",
               "format_compatibility", "protection"), 1, real_market=False),
        _spec("G11", "归档和旧 Parquet", ("archive", "legacy-parquet", "sealed-watermark"),
              ("restart_root_cause", "sealed_content", "resource_bounds", "crash_recovery",
               "format_rollback", "protection"), 1, real_market=True),
        _spec("G12", "冷查询和恢复接口", ("raw-locate", "raw-replay", "bar-history"),
              ("route_inventory", "bounded_query", "pagination", "fixed_interval",
               "replica_consistency", "independent_reference", "protection"), 1,
              real_market=False),
        _spec("G13", "正式监控和版本登记", ("37-components", "release-profile", "alerts"),
              ("truthful_status", "approved_release_profile", "generation_deltas",
               "client_pressure", "latency_contract_1000us", "alerting", "protection"), 1,
              real_market=True),
        _spec("G14", "最终联合验收", ("full-chain",),
              ("all_stage_receipts", "four_original_routes", "derived_business", "http_cold_path",
               "formal_monitor", "complete_coverage", "runtime_stability", "reproducibility",
               "human_signoff"), 4, real_market=True),
    )
}


def canonical_bytes(document: Any) -> bytes:
    return (json.dumps(document, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n").encode()


def digest(document: Any) -> str:
    return hashlib.sha256(canonical_bytes(document)).hexdigest()


def _read_json(path: Path) -> tuple[dict[str, Any], bytes]:
    try:
        size = path.stat().st_size
    except OSError as exc:
        raise StageGateError("document_unreadable") from exc
    if size <= 0 or size > MAX_DOCUMENT_BYTES:
        raise StageGateError("document_size")
    payload = path.read_bytes()
    try:
        value = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise StageGateError("document_json") from exc
    if not isinstance(value, dict):
        raise StageGateError("document_object_required")
    return value, payload


def _full_sha(value: object, field: str) -> str:
    if not isinstance(value, str) or FULL_SHA.fullmatch(value) is None:
        raise StageGateError(field)
    return value


def _timestamp(value: object, field: str) -> datetime:
    if not isinstance(value, str):
        raise StageGateError(field)
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise StageGateError(field) from exc
    if parsed.utcoffset() != timedelta(hours=8):
        raise StageGateError(field)
    return parsed


def verify_receipt(path: Path, *, stage_id: str, expected_sha256: str | None = None) -> dict[str, Any]:
    """Verify a bounded immutable PASS receipt and its adjacent SHA sidecar."""
    spec = STAGES.get(stage_id)
    if spec is None:
        raise StageGateError("unknown_stage")
    document, payload = _read_json(path)
    actual = hashlib.sha256(payload).hexdigest()
    sidecar = path.with_suffix(path.suffix + ".sha256")
    try:
        words = sidecar.read_text(encoding="ascii").strip().split()
    except (OSError, UnicodeError) as exc:
        raise StageGateError("receipt_sidecar") from exc
    if len(words) != 2 or words[0] != actual or words[1] != path.name:
        raise StageGateError("receipt_sidecar")
    if expected_sha256 is not None and actual != _full_sha(expected_sha256, "predecessor_sha256"):
        raise StageGateError("predecessor_digest_mismatch")
    if document.get("schema") != "serial_acceptance_receipt.v1" or document.get("stage_id") != stage_id:
        raise StageGateError("receipt_scope")
    if document.get("status") != "PASS" or document.get("passed") is not True:
        raise StageGateError("predecessor_not_pass")
    if document.get("next_stage") != spec.next_stage or document.get("invalidated") is not False:
        raise StageGateError("receipt_transition")
    for field in ("profile_sha256", "evidence_manifest_sha256", "protection_baseline_sha256"):
        _full_sha(document.get(field), f"receipt_{field}")
    if spec.predecessor is not None:
        _full_sha(document.get("predecessor_receipt_sha256"), "receipt_predecessor_sha256")
    _timestamp(document.get("completed_at"), "receipt_completed_at")
    cases = document.get("required_case_results")
    if not isinstance(cases, dict) or set(cases) != set(spec.required_cases):
        raise StageGateError("receipt_cases")
    if any(value != "PASS" for value in cases.values()):
        raise StageGateError("receipt_cases_not_pass")
    signoffs = document.get("signoffs")
    if not isinstance(signoffs, dict) or set(signoffs) != {"developer", "tester", "platform_owner"}:
        raise StageGateError("receipt_signoffs")
    if any(not isinstance(value, str) or not value.strip() for value in signoffs.values()):
        raise StageGateError("receipt_signoffs")
    return {**document, "receipt_sha256": actual}


def verify_receipt_chain(paths: list[Path], *, final_stage: str) -> list[dict[str, Any]]:
    """Verify an exact G00..final_stage chain, including every digest link."""
    if final_stage not in STAGES:
        raise StageGateError("unknown_stage")
    final_number = int(final_stage[1:])
    expected_ids = [f"G{number:02d}" for number in range(final_number + 1)]
    if len(paths) != len(expected_ids):
        raise StageGateError("receipt_chain_length")
    checked: list[dict[str, Any]] = []
    previous_sha: str | None = None
    for path, stage_id in zip(paths, expected_ids):
        receipt = verify_receipt(path, stage_id=stage_id)
        if previous_sha is not None and receipt.get("predecessor_receipt_sha256") != previous_sha:
            raise StageGateError("receipt_chain_link")
        checked.append(receipt)
        previous_sha = receipt["receipt_sha256"]
    return checked


def validate_profile(
    path: Path,
    *,
    stage_id: str,
    predecessor_receipt: Path,
    execute: bool,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Validate stage scope and the exact predecessor receipt without networking."""
    spec = STAGES.get(stage_id)
    if spec is None or spec.predecessor is None:
        raise StageGateError("stage_requires_no_predecessor")
    profile, _ = _read_json(path)
    if profile.get("schema") != "serial_acceptance_profile.v1" or profile.get("stage_id") != stage_id:
        raise StageGateError("profile_scope")
    if profile.get("timezone") != "Asia/Shanghai" or profile.get("read_only") is not True:
        raise StageGateError("profile_safety")
    if profile.get("production_mutations") is not False or not profile.get("approval_reference"):
        raise StageGateError("profile_approval")
    trade_date = profile.get("trade_date")
    if not isinstance(trade_date, str):
        raise StageGateError("profile_trade_date")
    start = _timestamp(profile.get("start"), "profile_start")
    end = _timestamp(profile.get("end"), "profile_end")
    if start >= end or start.date().isoformat() != trade_date or end.date().isoformat() != trade_date:
        raise StageGateError("profile_window")
    if execute:
        instant = now or datetime.now(SHANGHAI)
        if instant.tzinfo is None:
            raise StageGateError("current_time_timezone")
        if not start <= instant < end:
            raise StageGateError("outside_approved_window")
    limits = profile.get("limits")
    if not isinstance(limits, dict):
        raise StageGateError("profile_limits")
    for field in ("max_connections", "max_bytes", "min_free_bytes", "max_wall_seconds"):
        if type(limits.get(field)) is not int or limits[field] <= 0:
            raise StageGateError("profile_limits")
    if (limits["max_connections"] > spec.max_connections or limits["max_connections"] > 4
            or limits["max_bytes"] > 4 * GIB or limits["min_free_bytes"] < 5 * GIB
            or limits["max_wall_seconds"] > int((end - start).total_seconds())):
        raise StageGateError("profile_limits")
    symbols = profile.get("symbols")
    if not isinstance(symbols, list) or not symbols or len(symbols) != len(set(symbols)):
        raise StageGateError("profile_symbols")
    if "601318.SH" not in symbols or "688008.SH" in symbols:
        raise StageGateError("profile_symbols")
    expected_predecessor_sha = _full_sha(profile.get("predecessor_receipt_sha256"),
                                         "predecessor_sha256")
    receipt = verify_receipt(predecessor_receipt, stage_id=spec.predecessor,
                             expected_sha256=expected_predecessor_sha)
    if receipt.get("trade_date") != trade_date:
        raise StageGateError("predecessor_trade_date")
    contract = profile.get("contract")
    if not isinstance(contract, dict) or contract.get("stage_spec_sha256") != digest(asdict(spec)):
        raise StageGateError("stage_spec_digest")
    return {**profile, "profile_sha256": digest(profile), "predecessor_receipt": receipt}


def profile_template(stage_id: str) -> dict[str, Any]:
    spec = STAGES.get(stage_id)
    if spec is None or spec.predecessor is None:
        raise StageGateError("template_stage")
    return {
        "schema": "serial_acceptance_profile.v1",
        "stage_id": stage_id,
        "trade_date": "YYYY-MM-DD",
        "timezone": "Asia/Shanghai",
        "approval_reference": "FILL-BEFORE-EXECUTION",
        "start": "YYYY-MM-DDT09:15:00+08:00",
        "end": "YYYY-MM-DDT11:30:00+08:00",
        "read_only": True,
        "production_mutations": False,
        "symbols": ["601318.SH"],
        "predecessor_receipt_sha256": "FILL-64-HEX-SHA256",
        "limits": {
            "max_connections": spec.max_connections,
            "max_bytes": 4 * GIB,
            "min_free_bytes": 5 * GIB,
            "max_wall_seconds": 8100,
        },
        "contract": {
            "stage_spec_sha256": digest(asdict(spec)),
            "required_cases": list(spec.required_cases),
            "routes_or_functions": list(spec.routes_or_functions),
            "real_market_required": spec.real_market_required,
        },
        "targets": [],
        "reference_materials": [],
        "notes": ["模板不是授权；填写、复核并固定 hash 后方可 --execute。"],
    }


def write_document_exclusive(path: Path, document: dict[str, Any]) -> str:
    if path.exists():
        raise StageGateError("refuse_overwrite")
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = canonical_bytes(document)
    path.write_bytes(payload)
    return hashlib.sha256(payload).hexdigest()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", choices=tuple(STAGES), required=True)
    parser.add_argument("--write-template", type=Path)
    parser.add_argument("--check-profile", type=Path)
    parser.add_argument("--predecessor-receipt", type=Path)
    parser.add_argument("--execute", action="store_true",
                        help="Only makes time-window checks stricter; this module still performs zero network I/O")
    args = parser.parse_args(argv)
    if args.write_template:
        value = profile_template(args.stage)
        sha256 = write_document_exclusive(args.write_template, value)
        print(json.dumps({"mode": "TEMPLATE_WRITTEN_NO_NETWORK", "stage_id": args.stage,
                          "path": str(args.write_template), "sha256": sha256}, ensure_ascii=False))
        return 0
    if args.check_profile:
        if args.predecessor_receipt is None:
            raise StageGateError("predecessor_receipt_required")
        value = validate_profile(args.check_profile, stage_id=args.stage,
                                 predecessor_receipt=args.predecessor_receipt, execute=args.execute)
        print(json.dumps({"mode": "READY_NO_NETWORK", "stage_id": args.stage,
                          "profile_sha256": value["profile_sha256"],
                          "predecessor_receipt_sha256": value["predecessor_receipt"]["receipt_sha256"]},
                         ensure_ascii=False))
        return 0
    spec = STAGES[args.stage]
    print(json.dumps({"mode": "PLAN_NO_NETWORK", **asdict(spec),
                      "stage_spec_sha256": digest(asdict(spec))}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
