#!/usr/bin/env python3
"""Validate a replay manifest and reconstruct its batches without QMT or network access."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from realtime.poller_owner.replay_callback_adapter import (  # noqa: E402
    ReplayCallbackAdapter,
    ReplayValidationError,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--subscription-parity", type=Path, required=True)
    parser.add_argument("--input-root", type=Path, required=True)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    try:
        adapter = ReplayCallbackAdapter(
            replay_manifest_path=args.manifest,
            subscription_parity_manifest_path=args.subscription_parity,
            input_root=args.input_root,
        )
    except (OSError, ReplayValidationError) as error:
        print(f"RAW_REPLAY_MANIFEST_VALIDATE=FAIL: {error}", file=sys.stderr)
        return 1
    print("RAW_REPLAY_MANIFEST_VALIDATE=PASS")
    print(f"callback_batches={len(adapter.batches)}")
    print(f"records={sum(len(batch.records) for batch in adapter.batches)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
