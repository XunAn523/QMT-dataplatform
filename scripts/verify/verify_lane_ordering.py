#!/usr/bin/env python3
"""Verify preserved callback and per-lane sequence evidence from raw replay.

This verifier is deliberately payload-agnostic.  It validates only the
ordering evidence that is already present in immutable ``RawFrame`` and
``RawGap`` contracts, without applying cross-lane ordering or synthesis.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable

from realtime.fast_ingress.python.callback_freezer import FrozenRawFrame, FrozenRawGap
from scripts.verify.verify_raw_contract import validate_document


def verify_lane_ordering(
    frames: Iterable[FrozenRawFrame],
    gaps: Iterable[FrozenRawGap] = (),
) -> list[str]:
    """Return all ordering-contract violations in callback delivery order."""
    ordered_frames = tuple(frames)
    ordered_gaps = tuple(gaps)
    errors: list[str] = []
    missing_by_lane: dict[tuple[int, str], set[int]] = defaultdict(set)
    for gap in ordered_gaps:
        document = gap.to_contract_document()
        contract_errors = validate_document("raw_gap", document)
        errors.extend(f"gap: {error}" for error in contract_errors)
        if document.get("reason") != "ingress_full":
            continue
        key = (int(document["generation"]), str(document["lane"]))
        missing_by_lane[key].update(
            range(int(document["lane_seq_start"]), int(document["lane_seq_end"]) + 1)
        )

    batch_records: dict[tuple[int, int], list[FrozenRawFrame]] = defaultdict(list)
    per_lane: dict[tuple[int, str], list[FrozenRawFrame]] = defaultdict(list)
    previous_callback_by_generation: dict[int, int] = {}
    open_callback_by_generation: dict[int, int] = {}
    for frame in ordered_frames:
        document = frame.to_contract_document()
        contract_errors = validate_document("raw_frame", document)
        errors.extend(f"frame: {error}" for error in contract_errors)
        generation = frame.generation
        callback_seq = frame.callback_seq
        previous = previous_callback_by_generation.get(generation)
        active = open_callback_by_generation.get(generation)
        if previous is not None and callback_seq < previous:
            errors.append(f"generation {generation}: callback_seq regressed from {previous} to {callback_seq}")
        if active is not None and callback_seq != active and callback_seq <= active:
            errors.append(f"generation {generation}: callback_seq is not strictly increasing at {callback_seq}")
        previous_callback_by_generation[generation] = callback_seq
        open_callback_by_generation[generation] = callback_seq
        batch_records[(generation, callback_seq)].append(frame)
        per_lane[(generation, frame.lane)].append(frame)

    for (generation, callback_seq), batch in sorted(batch_records.items()):
        expected_size = int(batch[0].document["callback_batch_size"])
        indexes = [int(frame.document["record_index"]) for frame in batch]
        if len(batch) != expected_size or indexes != list(range(expected_size)):
            errors.append(
                f"generation {generation} callback {callback_seq}: incomplete or reordered callback batch evidence"
            )
        if any(int(frame.document["callback_batch_size"]) != expected_size for frame in batch):
            errors.append(f"generation {generation} callback {callback_seq}: inconsistent callback batch size")

    for (generation, lane), lane_frames in sorted(per_lane.items()):
        expected = 1
        seen: set[int] = set()
        covered_missing = missing_by_lane[(generation, lane)]
        for frame in lane_frames:
            sequence = frame.lane_seq
            if sequence in seen:
                errors.append(f"generation {generation} lane {lane}: duplicate lane_seq {sequence}")
                continue
            seen.add(sequence)
            while expected in covered_missing:
                expected += 1
            if sequence != expected:
                errors.append(
                    f"generation {generation} lane {lane}: expected lane_seq {expected}, observed {sequence}"
                )
                expected = sequence
            expected += 1
    return errors


if __name__ == "__main__":
    raise SystemExit("verify_lane_ordering is a library verifier; invoke it from replay acceptance tests")
