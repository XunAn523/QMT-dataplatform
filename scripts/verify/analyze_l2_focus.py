"""Bounded OFFLINE L2 JSONL analysis; never connects to or replays into a service.

Accepts saved tester envelopes with recv_at, including reduced payload-only
source identity. Counts are observations, not independent incidents or a
time-availability SLA. Biased first/last/COMPLETE samples are explicitly labelled.
"""
import argparse
from collections import Counter
from datetime import datetime
import hashlib
import json
from pathlib import Path

from realtime.consumer.acceptance_evidence import AcceptanceEvidence


def analyze(path, *, sampling, max_bytes=64 * 1024 * 1024, max_lines=100_000):
    if sampling not in {"full-window", "selected-sample"}:
        raise ValueError("explicit sampling provenance required")
    if min(max_bytes, max_lines) <= 0:
        raise ValueError("positive offline bounds required")
    path = Path(path)
    if path.stat().st_size > max_bytes:
        raise ValueError("offline byte budget exceeded")
    digest = hashlib.sha256()
    # Offline aggregates include old/cached snapshots too. Do not present the
    # tracker's live classification as evidence of a contemporary live service.
    tracker = AcceptanceEvidence(started_ns=1, max_evidence=4096)
    counts, reasons = Counter(), Counter()
    first = last = None
    total = lines = 0
    crossed = locked = complete_crossed = complete_locked = 0
    with path.open("rb") as stream:
        while wire := stream.readline(1024 * 1024 + 1):
            total += len(wire)
            lines += 1
            if total > max_bytes or len(wire) > 1024 * 1024 or lines > max_lines:
                raise ValueError("offline input budget exceeded")
            digest.update(wire)
            row = json.loads(wire.decode("utf-8-sig"))
            received = datetime.fromisoformat(row["recv_at"])
            if received.tzinfo is None:
                raise ValueError("timezone required on recv_at")
            now = int(received.timestamp() * 1_000_000_000)
            if last is not None and now < last:
                raise ValueError("receive time regressed; split capture before analysis")
            first = now if first is None else first
            last = now
            if row.get("event_type") != "l2.book":
                counts["non_book"] += 1
                continue
            p = row["payload"]
            quality = p.get("quality", "UNKNOWN")
            counts[quality if quality in {"COMPLETE", "PARTIAL"} else "UNKNOWN"] += 1
            reasons.update(set(p.get("quality_reasons", [])))
            category = tracker.observe(row, observed_ns=now)
            if category not in {"baseline", "live", "duplicate_or_stale"}:
                counts["unverified_book_identity_or_time"] += 1
            bids = [x["price"] for x in p["bids"] if x["price"] > 0]
            asks = [x["price"] for x in p["asks"] if x["price"] > 0]
            if bids and asks:
                is_crossed, is_locked = bids[0] > asks[0], bids[0] == asks[0]
                crossed += is_crossed
                locked += is_locked
                complete_crossed += is_crossed and quality == "COMPLETE"
                complete_locked += is_locked and quality == "COMPLETE"
    report = tracker.report(last or 0)
    denominator = sum(counts[q] for q in ("COMPLETE", "PARTIAL", "UNKNOWN"))
    return dict(input_sha256=digest.hexdigest(), input_bytes=total, lines=lines,
        sampling=sampling, first_received_ns=first, last_received_ns=last,
        counts=dict(counts), reasons=dict(reasons), book_frames=denominator,
        observed_complete_frame_ratio=counts["COMPLETE"]/denominator if denominator else None,
        population_ratio_verified=sampling == "full-window" and denominator > 0,
        time_availability="UNVERIFIED", independent_book_correctness="UNVERIFIED",
        crossed_frames=crossed, locked_frames=locked,
        complete_crossed_frames=complete_crossed, complete_locked_frames=complete_locked,
        l2_quality=report["l2_quality"], partial_segments=report["partial_segments"],
        segment_interpretation="observed spans only; first segment may be left-censored; no extrapolation across missing input",
        evidence_complete=report["evidence_complete"] and not counts["unverified_book_identity_or_time"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("--sampling", choices=("full-window", "selected-sample"), required=True)
    args = parser.parse_args()
    print(json.dumps(analyze(args.input, sampling=args.sampling), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
