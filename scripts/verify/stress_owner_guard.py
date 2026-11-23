#!/usr/bin/env python3
"""QMT-free pressure check for the pure singleton-conflict decision path."""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from realtime.poller_owner.owner_guard import (  # noqa: E402
    OwnerGuardState,
    OwnerObservation,
    evaluate_owner_guard,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iterations", type=int, default=1_000_000)
    return parser.parse_args()


def run_stress(iterations: int) -> tuple[int, int]:
    if iterations <= 0:
        raise ValueError("iterations must be positive")
    clean = OwnerObservation(False, (), (), False, ())
    conflict = OwnerObservation(True, (), (), False, ())
    blocked_total = 0
    started_ns = time.perf_counter_ns()
    for index in range(iterations):
        observation = clean if index % 2 == 0 else conflict
        result = evaluate_owner_guard(observation, requested_account_reference="offline-account")
        if result.process_should_exit:
            raise AssertionError("owner guard requested process exit")
        if index % 2 == 0 and result.state is not OwnerGuardState.READY:
            raise AssertionError("clean observation did not remain ready")
        if index % 2 == 1:
            if result.state is not OwnerGuardState.BLOCKED_SINGLETON_CONFLICT:
                raise AssertionError("conflict observation did not remain blocked")
            blocked_total += 1
    return time.perf_counter_ns() - started_ns, blocked_total


def main() -> int:
    args = parse_args()
    try:
        elapsed_ns, blocked_total = run_stress(args.iterations)
    except (AssertionError, ValueError) as error:
        print(f"OWNER_GUARD_STRESS=FAIL: {error}", file=sys.stderr)
        return 1
    print("OWNER_GUARD_STRESS=PASS")
    print(f"iterations={args.iterations}")
    print(f"blocked_total={blocked_total}")
    print(f"elapsed_ms={elapsed_ns / 1_000_000:.3f}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
