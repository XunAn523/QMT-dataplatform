from __future__ import annotations

import argparse
import json

from realtime.benchmarks.fault_injection import run_fault_injection_acceptance
from realtime.benchmarks.live_fit_latency import run_live_fit_latency
from realtime.benchmarks.live_ws_capacity_fault import (
    run_live_ws_capacity_fault_acceptance,
)
from realtime.tests.qmt_simulator.acceptance import (
    run_simulated_qmt_ingress_capacity,
)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--records", type=int, default=1_000_000)
    parser.add_argument("--latency-samples", type=int, default=24_000)
    parser.add_argument("--capacity-pairs", type=int, default=200)
    args = parser.parse_args()
    sdk = run_simulated_qmt_ingress_capacity(records=args.records)
    latency = run_live_fit_latency(
        samples=args.latency_samples,
        warmup=min(1_000, args.latency_samples),
        symbols=100,
    )
    capacity = run_live_ws_capacity_fault_acceptance(pairs=args.capacity_pairs)
    faults = run_fault_injection_acceptance(capacity)
    report = {
        "acceptance": "qmt-simulator-stage-f.v1",
        "passed": bool(
            sdk["passed"]
            and latency["pass"]
            and capacity["pass"]
            and all(item["passed"] for item in faults.values())
        ),
        "sdk_ingress": sdk,
        "internal_fit": latency,
        "capacity_fault": capacity,
        "fault_matrix": faults,
    }
    print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
