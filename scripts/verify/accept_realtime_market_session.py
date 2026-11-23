#!/usr/bin/env python3
"""Seal a read-only real-market latency and integrity acceptance window."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import time
import urllib.request
from datetime import datetime, time as wall_time
from pathlib import Path
from zoneinfo import ZoneInfo


SHANGHAI = ZoneInfo("Asia/Shanghai")
METRIC = re.compile(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+([-+0-9.eE]+)$")
COUNTERS = (
    "data_platform_realtime_input_gap_total",
    "data_platform_realtime_output_would_block_total",
    "data_platform_realtime_callback_overflow_total",
)
FIT_SAMPLES = "data_platform_realtime_callback_fit_e2e_samples_total"
FIT_OVER_500US = "data_platform_realtime_callback_fit_e2e_over_500us_total"
FIT_OVER_1MS = "data_platform_realtime_callback_fit_e2e_over_1ms_total"
FIT_OVER_2MS = "data_platform_realtime_callback_fit_e2e_over_2ms_total"
FIT_MISSING = "data_platform_realtime_callback_fit_e2e_timestamp_missing_total"
LATENCY_CONTRACT = 'internal-latency-20261015-v2'
SUBSCRIPTIONS = "data_platform_realtime_active_subscription_count"
ROLE_UP = "data_platform_realtime_role_up"


def parse_metrics(payload: str) -> dict[str, dict[str, float]]:
    values: dict[str, dict[str, float]] = {}
    for line in payload.splitlines():
        match = METRIC.fullmatch(line)
        if match is not None:
            labels = match.group(2) or ""
            values.setdefault(match.group(1), {})[labels] = float(match.group(3))
    return values


def _sum(metrics: dict[str, dict[str, float]], name: str) -> float:
    return sum(metrics.get(name, {}).values())


def _delta(
    before: dict[str, dict[str, float]],
    after: dict[str, dict[str, float]],
    name: str,
    replica: str,
) -> int:
    previous = before.get(name, {}).get(replica)
    current = after.get(name, {}).get(replica)
    if previous is None or current is None or current < previous:
        raise RuntimeError(f"fit metric {name} is missing or reset for {replica}")
    return int(current - previous)


def _active_fit_replicas(metrics: dict[str, dict[str, float]]) -> set[str]:
    up = metrics.get(ROLE_UP, {})
    return {
        replica
        for replica in metrics.get(FIT_SAMPLES, {})
        if 'role="l2-worker"' in replica and up.get(replica) == 1.0
    }


def validate_window(
    before: dict[str, dict[str, float]],
    samples: list[dict[str, dict[str, float]]],
    *,
    minimum_fit_samples: int,
) -> dict[str, object]:
    if not samples:
        raise RuntimeError("market acceptance collected no metrics")
    after = samples[-1]
    deltas = {name: _sum(after, name) - _sum(before, name) for name in COUNTERS}
    replicas = _active_fit_replicas(before)
    if not replicas or _active_fit_replicas(after) != replicas:
        raise RuntimeError("L2 fit replica metric set changed during real flow")
    for previous, current in zip((before, *samples), samples):
        if _active_fit_replicas(current) != replicas:
            raise RuntimeError("L2 fit replica metric set changed during real flow")
        for replica in replicas:
            for name in (FIT_SAMPLES, FIT_OVER_500US, FIT_OVER_1MS, FIT_OVER_2MS, FIT_MISSING):
                _delta(previous, current, name, replica)
    per_replica: dict[str, dict[str, int]] = {}
    for replica in sorted(replicas):
        if 'role="l2-worker"' not in replica:
            raise RuntimeError("fit sample metric is not from an L2 worker")
        counts = {
            "samples": _delta(before, after, FIT_SAMPLES, replica),
            "over_500us": _delta(before, after, FIT_OVER_500US, replica),
            "over_1ms": _delta(before, after, FIT_OVER_1MS, replica),
            "over_2ms": _delta(before, after, FIT_OVER_2MS, replica),
            "timestamp_missing": _delta(before, after, FIT_MISSING, replica),
        }
        if counts["samples"] < minimum_fit_samples:
            raise RuntimeError("real fit sample delta is below the frozen minimum")
        if counts["timestamp_missing"]:
            raise RuntimeError("callback-to-fit timestamp evidence is missing")
        if counts["over_1ms"] > counts["samples"] // 100:
            raise RuntimeError("real callback-to-fit P99 exceeds 1 ms")
        if counts["over_1ms"] > counts["samples"] // 1_000:
            raise RuntimeError("real callback-to-fit P999 exceeds 1 ms")
        if counts["over_2ms"]:
            raise RuntimeError("real callback-to-fit maximum exceeds 2 ms")
        per_replica[replica] = counts
    subscriptions = min((_sum(item, SUBSCRIPTIONS) for item in samples), default=0)
    if any(value != 0 for value in deltas.values()):
        raise RuntimeError("gap, overflow or live publish drop increased during real flow")
    if subscriptions < 1:
        raise RuntimeError("QMT source lost every active subscription")
    return {
        "fit_samples_delta": sum(item["samples"] for item in per_replica.values()),
        "callback_to_fit_per_replica": per_replica,
        "latency_contract": LATENCY_CONTRACT,
        "callback_to_fit_p99_upper_bound_ns": 1_000_000,
        "callback_to_fit_p999_upper_bound_ns": 1_000_000,
        "callback_to_fit_max_upper_bound_ns": 2_000_000,
        "minimum_active_subscriptions": int(subscriptions),
        **{f"{name}_delta": int(value) for name, value in deltas.items()},
    }


def _get(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=3) as response:  # noqa: S310
        if response.status != 200:
            raise RuntimeError(f"unexpected HTTP status for {url}")
        return response.read()


def validate_gateway_releases(
    documents: dict[str, dict[str, object]], *, expected_commit: str
) -> dict[str, dict[str, str]]:
    if not documents:
        raise RuntimeError("no gateway release identities were checked")
    evidence: dict[str, dict[str, str]] = {}
    for url, document in documents.items():
        if document.get("status") != "ready" or document.get("release_commit") != expected_commit:
            raise RuntimeError("gateway release is unready or differs from the expected commit")
        replica = document.get("replica")
        color = document.get("deployment_color")
        if not isinstance(replica, str) or not replica or not isinstance(color, str) or not color:
            raise RuntimeError("gateway release identity is incomplete")
        evidence[url] = {"replica": replica, "deployment_color": color}
    return evidence


def _in_market_session(now: datetime, duration_seconds: int) -> bool:
    end_seconds = now.hour * 3600 + now.minute * 60 + now.second + duration_seconds
    current = now.time()
    morning = wall_time(9, 30) <= current and end_seconds <= 11 * 3600 + 30 * 60
    afternoon = wall_time(13, 0) <= current and end_seconds <= 15 * 3600
    return now.weekday() < 5 and (morning or afternoon)


def _write_evidence(path: Path, document: dict[str, object]) -> None:
    if path.exists() or path.with_suffix(path.suffix + ".sha256").exists():
        raise RuntimeError("refusing to overwrite real-market evidence")
    payload = (json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n").encode()
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_bytes(payload)
    temporary.replace(path)
    digest = hashlib.sha256(payload).hexdigest()
    path.with_suffix(path.suffix + ".sha256").write_text(
        f"{digest}  {path.name}\n", encoding="ascii"
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected-commit", required=True)
    parser.add_argument("--duration-seconds", type=int, default=900)
    parser.add_argument("--minimum-fit-samples", type=int, default=10_000)
    parser.add_argument("--poll-seconds", type=float, default=5.0)
    parser.add_argument("--metrics-url", default="http://127.0.0.1:9108/metrics")
    parser.add_argument("--health-url", default="http://127.0.0.1:26001/health")
    parser.add_argument(
        "--gateway-health-url", action="append", default=[],
        help="repeat for each active public WS gateway replica",
    )
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9a-f]{40}", args.expected_commit):
        parser.error("expected commit must be a full Git SHA")
    if args.duration_seconds < 60 or args.minimum_fit_samples <= 0 or args.poll_seconds <= 0:
        parser.error("acceptance bounds are invalid")
    started = datetime.now(SHANGHAI)
    if not _in_market_session(started, args.duration_seconds):
        raise SystemExit("real-market acceptance must fit inside one CN A-share session")
    gateway_urls = args.gateway_health_url or [
        "http://127.0.0.1:28765/healthz",
        "http://127.0.0.1:28766/healthz",
    ]
    gateway_evidence: dict[str, dict[str, str]] = {}

    def verify_gateways() -> None:
        nonlocal gateway_evidence
        gateway_evidence = validate_gateway_releases(
            {url: json.loads(_get(url)) for url in gateway_urls},
            expected_commit=args.expected_commit,
        )

    verify_gateways()
    before = parse_metrics(_get(args.metrics_url).decode())
    collected: list[dict[str, list[float]]] = []
    deadline = time.monotonic() + args.duration_seconds
    while time.monotonic() < deadline:
        health = json.loads(_get(args.health_url))
        if health.get("ready") is not True or health.get("realtime_ready") is not True:
            raise RuntimeError("stable realtime entry became unready")
        verify_gateways()
        collected.append(parse_metrics(_get(args.metrics_url).decode()))
        time.sleep(min(args.poll_seconds, max(0, deadline - time.monotonic())))
    summary = validate_window(before, collected, minimum_fit_samples=args.minimum_fit_samples)
    completed = datetime.now(SHANGHAI)
    document: dict[str, object] = {
        "version": "realtime_real_market_acceptance.v2",
        "passed": True,
        "release_commit": args.expected_commit,
        "gateway_releases": gateway_evidence,
        "started_at": started.isoformat(),
        "completed_at": completed.isoformat(),
        "duration_seconds": args.duration_seconds,
        "poll_count": len(collected),
        "latency_contract": LATENCY_CONTRACT,
        "thresholds_ns": {"p99": 1_000_000, "p999": 1_000_000, "max": 2_000_000},
        "summary": summary,
    }
    _write_evidence(args.output, document)
    print(json.dumps(document, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
