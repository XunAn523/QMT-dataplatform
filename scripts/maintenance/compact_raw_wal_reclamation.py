"""Compact legacy exact WAL reclamation evidence before archive startup.

This is an offline cold-path maintenance command.  It preserves the current
derived offset's exact event identity and never writes or removes live WAL
records.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from realtime.runtime.derived_offset import JsonDerivedOffsetStore
from realtime.streaming.raw_journal import JsonlRawWal


def compact(
    *,
    wal_root: Path,
    offset_root: Path,
    records_per_segment: int,
    max_segments_per_partition: int,
    keep_recent_segments: int,
) -> dict[str, object]:
    ledger = wal_root / "reclaimed-segments.json"
    before_bytes = ledger.stat().st_size if ledger.exists() else 0
    offset = JsonDerivedOffsetStore(offset_root, writable=False).offset
    wal = JsonlRawWal(
        wal_root,
        tail_capacity=4_096,
        records_per_segment=records_per_segment,
        max_segments_per_partition=max_segments_per_partition,
        writable=False,
        retain_full_runtime_index=False,
        verification_sequences=(offset.journal_sequence,)
        if offset.journal_sequence
        else (),
        tail_scan_only=True,
        allow_reclamation=True,
    )
    if offset.journal_sequence:
        wal.validate_offset(
            journal_sequence=offset.journal_sequence,
            event_id=offset.event_id,
        )
    compacted = wal.compact_reclamation(
        keep_recent_segments=keep_recent_segments,
        protected_sequences=(offset.journal_sequence,)
        if offset.journal_sequence
        else (),
    )
    after_bytes = ledger.stat().st_size if ledger.exists() else 0
    return {
        "status": "PASS",
        "wal_records_modified": False,
        "protected_derived_offset": offset.journal_sequence,
        "compacted_segments": compacted,
        "keep_recent_segments": keep_recent_segments,
        "ledger_bytes_before": before_bytes,
        "ledger_bytes_after": after_bytes,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wal-root", required=True, type=Path)
    parser.add_argument("--offset-root", required=True, type=Path)
    parser.add_argument("--records-per-segment", required=True, type=int)
    parser.add_argument("--max-segments-per-partition", required=True, type=int)
    parser.add_argument("--keep-recent-segments", type=int, default=64)
    args = parser.parse_args()
    if (
        args.records_per_segment <= 0
        or args.max_segments_per_partition <= 0
        or args.keep_recent_segments <= 0
    ):
        parser.error("all segment bounds must be positive")
    print(
        json.dumps(
            compact(
                wal_root=args.wal_root,
                offset_root=args.offset_root,
                records_per_segment=args.records_per_segment,
                max_segments_per_partition=args.max_segments_per_partition,
                keep_recent_segments=args.keep_recent_segments,
            ),
            sort_keys=True,
            separators=(",", ":"),
        )
    )


if __name__ == "__main__":
    main()
