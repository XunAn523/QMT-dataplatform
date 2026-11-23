"""Verify target-host SDK-free evidence before Linux L2 source activation."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from pathlib import Path


class LinuxL2ActivationError(RuntimeError):
    pass


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _load_signed_json(path: Path) -> dict[str, object]:
    sidecar = path.with_suffix(path.suffix + ".sha256")
    fields = sidecar.read_text(encoding="ascii").strip().split()
    if len(fields) != 2 or fields[0] != _sha256(path) or fields[1] != path.name:
        raise LinuxL2ActivationError("target acceptance SHA-256 differs")
    document = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(document, dict):
        raise LinuxL2ActivationError("target acceptance is not an object")
    return document


def verify(report_path: Path, expected_commit: str) -> dict[str, object]:
    if not re.fullmatch(r"[0-9a-f]{40}", expected_commit):
        raise LinuxL2ActivationError("expected commit must be a full Git SHA-1")
    report = _load_signed_json(report_path)
    scope = report.get("scope", {})
    internal = report.get("internal_fit", {})
    latency = internal.get("callback_raw_zmq_normalize_fit_l2_zmq", {})
    capacity_fault = report.get("capacity_fault", {})
    fault_integrity = capacity_fault.get("integrity", {})
    faults = capacity_fault.get("faults", {})
    fault_pairs = int(scope.get("fault_pairs", 0))
    if (
        report.get("version") != "linux_l2_deploy_acceptance.v2"
        or report.get("release_commit") != expected_commit
        or report.get("passed") is not True
        or report.get("sdk_invoked") is not False
        or report.get("production_network_used") is not False
        or internal.get("pass") is not True
        or internal.get("sdk_invoked") is not False
        or internal.get("public_websocket_included") is not False
        or capacity_fault.get("pass") is not True
        or capacity_fault.get("sdk_invoked") is not False
        or faults.get("one_l2_replica_stopped") is not True
        or faults.get("slow_consumer_isolated") is not True
        or int(scope.get("symbols", 0)) < 6_000
        or int(scope.get("samples", 0)) < 24_000
        or internal.get("symbols") != scope.get("symbols")
        or internal.get("samples") != scope.get("samples")
        or latency.get("samples") != scope.get("samples")
        or internal.get("callback_to_raw_enqueued", {}).get("samples") != scope.get("samples")
        or internal.get("worker_stage_latency", {}).get("total_ns", {}).get("samples") != scope.get("samples")
        or internal.get("integrity", {}).get("worker_errors") != []
        or fault_pairs < 1_000
        or int(latency.get("p99_ns", 1_000_001)) > 1_000_000
        or int(latency.get("p999_ns", 1_000_001)) > 1_000_000
        or int(latency.get("max_ns", 2_000_001)) > 2_000_000
        or int(
            internal.get("callback_to_raw_enqueued", {}).get("max_ns", 2_000_001)
        )
        > 2_000_000
        or int(
            internal.get("worker_stage_latency", {})
            .get("total_ns", {})
            .get("max_ns", 1_000_001)
        )
        > 1_000_000
        or internal.get("gc_policy", {}).get("automatic_cyclic_gc_disabled")
        is not True
        or any(
            int(
                internal.get("gc_policy", {}).get(
                    f"generation_{generation}_collections_during_measurement", -1
                )
            )
            != 0
            for generation in range(3)
        )
        or int(internal.get("integrity", {}).get("sequence_errors", -1)) != 0
        or int(internal.get("integrity", {}).get("outputs", -1))
        != int(scope.get("samples", 0))
        or int(internal.get("measured_callbacks_per_second", 0))
        < int(scope.get("minimum_callbacks_per_second", 1))
        or set(fault_integrity.get("feeds_covered", ()))
        != {"l1_tick", "l2_quote", "l2_order", "l2_transaction"}
        or fault_integrity.get("accepted") != fault_integrity.get("raw")
        or int(fault_integrity.get("accepted", 0)) < fault_pairs * 4
        or int(fault_integrity.get("l2", 0)) < fault_pairs * 2
        or int(fault_integrity.get("bar", 0)) < fault_pairs
        or fault_integrity.get("snapshot_and_delta_covered") is not True
        or fault_integrity.get("worker_errors") != []
    ):
        raise LinuxL2ActivationError("target acceptance does not satisfy activation gates")
    return report


def verify_multiprocess(report_path: Path, expected_commit: str) -> dict[str, object]:
    report = _load_signed_json(report_path)
    integrity = report.get("integrity", {})
    faults = report.get("faults", {})
    accepted = int(integrity.get("accepted", 0))
    if (
        report.get("acceptance") != "qmt-stage7-linux-multiprocess-ws-replacement"
        or report.get("commit") != expected_commit
        or report.get("passed") is not True
        or report.get("sdk_invoked") is not False
        or accepted < 64
        or int(integrity.get("raw", -1)) != accepted
        or int(integrity.get("l2", -1)) != accepted // 2
        or int(integrity.get("bar", -1)) != accepted // 4
        or not isinstance(faults, dict)
        or not faults
        or any(value is not True for value in faults.values())
        or not 0 < int(report.get("internal_fit_p99_ns", 0)) <= 10_000_000
        or int(report.get("slow_consumer_resync", 0)) < 1
    ):
        raise LinuxL2ActivationError(
            "multi-process WS replacement acceptance does not satisfy activation gates"
        )
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--multiprocess-report", type=Path)
    parser.add_argument("--expected-commit", required=True)
    args = parser.parse_args(argv)
    try:
        report = verify(args.report, args.expected_commit)
        if args.multiprocess_report is not None:
            verify_multiprocess(args.multiprocess_report, args.expected_commit)
    except (OSError, ValueError, json.JSONDecodeError, LinuxL2ActivationError) as error:
        print(f"LINUX_L2_ACTIVATION_GATE=FAIL reason={error}")
        return 1
    latency = report["internal_fit"]["callback_raw_zmq_normalize_fit_l2_zmq"]
    print(
        "LINUX_L2_ACTIVATION_GATE=PASS "
        f"commit={args.expected_commit} p99_ns={latency['p99_ns']} "
        f"p999_ns={latency['p999_ns']} max_ns={latency['max_ns']} "
        "sdk_invoked=false"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
