"""Run the SDK-free Linux L2 deployability capacity and fault gate."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import tempfile
from pathlib import Path
import re

from realtime.benchmarks import (
    run_live_fit_latency,
    run_live_ws_capacity_fault_acceptance,
)
from realtime.benchmarks.live_fit_latency import (
    CALLBACK_TO_RAW_MAX_LIMIT_NS,
    INTERNAL_FIT_MAX_LIMIT_NS,
    INTERNAL_FIT_P99_LIMIT_NS,
    INTERNAL_FIT_P999_LIMIT_NS,
    WORKER_STAGE_MAX_LIMIT_NS,
)


VERSION = "linux_l2_deploy_acceptance.v2"


def run(
    *,
    symbols: int,
    samples: int,
    warmup: int,
    fault_pairs: int,
    minimum_callbacks_per_second: int,
    release_commit: str = "0" * 40,
    separate_process: bool = False,
    transport: str = 'tcp',
) -> dict[str, object]:
    if not re.fullmatch(r"[0-9a-f]{40}", release_commit):
        raise ValueError("release_commit must be a full lowercase Git SHA-1")
    benchmark = run_live_fit_latency
    if transport not in ('tcp', 'ipc') or (transport != 'tcp' and not separate_process):
        raise ValueError('ipc transport requires separate_process')
    if separate_process:
        from realtime.benchmarks.process_fit_latency import run_process_fit_latency
        benchmark = run_process_fit_latency
    internal = benchmark(
        samples=samples,
        warmup=warmup,
        symbols=symbols,
        **({'transport': transport} if separate_process else {}),
    )
    faults = run_live_ws_capacity_fault_acceptance(
        pairs=fault_pairs, symbols=min(symbols, fault_pairs, 500)
    )
    throughput = int(internal["measured_callbacks_per_second"])
    integrity = internal["integrity"]
    fault_integrity = faults["integrity"]
    assert isinstance(integrity, dict) and isinstance(fault_integrity, dict)
    passed = bool(
        internal["pass"]
        and faults["pass"]
        and internal["sdk_invoked"] is False
        and faults["sdk_invoked"] is False
        and internal["public_websocket_included"] is False
        and internal["symbols"] == symbols
        and integrity["outputs"] == samples
        and integrity["sequence_errors"] == 0
        and set(fault_integrity["feeds_covered"])
        == {"l1_tick", "l2_quote", "l2_order", "l2_transaction"}
        and throughput >= minimum_callbacks_per_second
    )
    return {
        "version": VERSION,
        "acceptance": "linux-l2-sdk-free-deployability",
        "sdk_invoked": False,
        "production_network_used": False,
        "release_commit": release_commit,
        "scope": {
            "symbols": symbols,
            "execution_model": internal.get('execution_model', 'shared_process_threads'),
            "samples": samples,
            "fault_pairs": fault_pairs,
            "minimum_callbacks_per_second": minimum_callbacks_per_second,
            "internal_p99_limit_ns": INTERNAL_FIT_P99_LIMIT_NS,
            "internal_p999_limit_ns": INTERNAL_FIT_P999_LIMIT_NS,
            "internal_max_limit_ns": INTERNAL_FIT_MAX_LIMIT_NS,
            "worker_stage_max_limit_ns": WORKER_STAGE_MAX_LIMIT_NS,
            "callback_to_raw_enqueued_max_limit_ns": CALLBACK_TO_RAW_MAX_LIMIT_NS,
        },
        "internal_fit": internal,
        "capacity_fault": faults,
        "passed": passed,
        "deployment_boundary": (
            "Code and SDK-free WS replacement are deployable and project-internal fitting "
            "latency excludes source/public WebSocket transfer; supplier ABI, license, "
            "real callback shape and target-server measurements remain production gates."
        ),
    }


def _write(path: Path, report: dict[str, object]) -> str:
    payload = (json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode()
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        handle.write(payload)
        temporary = Path(handle.name)
    os.replace(temporary, path)
    digest = hashlib.sha256(payload).hexdigest()
    sidecar = path.with_suffix(path.suffix + ".sha256")
    with tempfile.NamedTemporaryFile(
        dir=path.parent, delete=False, mode="w", encoding="ascii"
    ) as handle:
        handle.write(f"{digest}  {path.name}\n")
        temporary_sidecar = Path(handle.name)
    os.replace(temporary_sidecar, sidecar)
    return digest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--symbols", type=int, default=6_000)
    parser.add_argument("--samples", type=int, default=24_000)
    parser.add_argument("--warmup", type=int, default=1_000)
    parser.add_argument("--fault-pairs", type=int, default=1_000)
    parser.add_argument("--minimum-callbacks-per-second", type=int, default=1_000)
    parser.add_argument("--release-commit", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--separate-process", action="store_true")
    parser.add_argument("--transport", choices=('tcp', 'ipc'), default='tcp')
    args = parser.parse_args()
    report = run(
        symbols=args.symbols,
        samples=args.samples,
        warmup=args.warmup,
        fault_pairs=args.fault_pairs,
        minimum_callbacks_per_second=args.minimum_callbacks_per_second,
        release_commit=args.release_commit,
        separate_process=args.separate_process,
        transport=args.transport,
    )
    digest = _write(args.output, report)
    print(f"LINUX_L2_DEPLOY_ACCEPTANCE={'PASS' if report['passed'] else 'FAIL'}")
    print(f"sha256={digest}")
    print("sdk_invoked=false")
    if not report["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
