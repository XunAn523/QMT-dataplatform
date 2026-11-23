"""Run the SDK-free source-WebSocket to L2-WebSocket latency benchmark."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from realtime.benchmarks import run_ws_fit_latency


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-id", choices=("qmt",), default="qmt")
    parser.add_argument("--samples", type=int, default=200)
    parser.add_argument(
        "--max-p99-ms",
        type=float,
        help="Optional environment-specific acceptance ceiling; omitted by default.",
    )
    args = parser.parse_args()
    report = run_ws_fit_latency(source_id=args.source_id, samples=args.samples)
    print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    if args.max_p99_ms is not None:
        actual_ns = int(report["websocket_end_to_end"]["p99_ns"])
        if actual_ns > args.max_p99_ms * 1_000_000:
            raise SystemExit(
                f"P99 {actual_ns / 1_000_000:.3f} ms exceeds {args.max_p99_ms:.3f} ms"
            )


if __name__ == "__main__":
    main()
