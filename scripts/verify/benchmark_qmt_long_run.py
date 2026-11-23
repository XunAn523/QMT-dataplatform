"""Run QMT WS-replacement Stage 7 code gates and record wall-clock evidence."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from realtime.benchmarks.long_run_acceptance import run_long_run_acceptance


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--planned-peak-pairs", type=int, default=200)
    parser.add_argument("--capacity-multiplier", type=int, default=2)
    parser.add_argument("--latency-samples", type=int, default=2_000)
    parser.add_argument("--soak-hours", type=float, default=0.0)
    parser.add_argument("--gray-evidence-dir", type=Path)
    parser.add_argument("--linux-multiprocess-evidence", type=Path)
    parser.add_argument("--require-step8-ready", action="store_true")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--expected-commit")
    args = parser.parse_args()
    report = run_long_run_acceptance(
        planned_peak_pairs=args.planned_peak_pairs,
        capacity_multiplier=args.capacity_multiplier,
        latency_samples=args.latency_samples,
        soak_hours=args.soak_hours,
        gray_evidence_dir=args.gray_evidence_dir,
        multiprocess_evidence_path=args.linux_multiprocess_evidence,
        expected_commit=args.expected_commit,
    )
    encoded = json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        temporary = args.output.with_suffix(args.output.suffix + ".tmp")
        temporary.write_text(encoded, encoding="utf-8")
        os.replace(temporary, args.output)
        digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
        args.output.with_suffix(args.output.suffix + ".sha256").write_text(
            f"{digest}  {args.output.name}\n", encoding="ascii"
        )
    print(encoded, end="")
    if not report["code_acceptance_passed"]:
        raise SystemExit("QMT Stage 7 code acceptance failed")
    if args.require_step8_ready and not report["step8_eligible"]:
        raise SystemExit("QMT Step 8 wall-clock/gray gate is not complete")


if __name__ == "__main__":
    main()
