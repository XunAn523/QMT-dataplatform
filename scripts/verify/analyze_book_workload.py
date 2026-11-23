"""Read one SHA-pinned sealed capture window. No network, SDK, fitting or replay."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import shutil

from realtime.runtime.book_capacity import METRICS
from scripts.verify.freeze_l2_hotpath_baseline import git


def peak(stamps, width):
    left = maximum = 0
    for right, stamp in enumerate(stamps):
        while stamps[left] <= stamp - width:
            left += 1
        maximum = max(maximum, right - left + 1)
    return maximum


def describe_workload(facts):
    if not 1 <= len(facts) <= 10000:
        raise ValueError("fact_budget")
    identities = {(f.source_id, f.source_session_id, f.source_generation) for f, _ in facts}
    if len(identities) != 1:
        raise ValueError("mixed_source_identity")
    stamps = [f.metadata.get("received_at_mono_ns") for f, _ in facts]
    if any(type(t) is not int or t <= 0 for t in stamps) or any(a > b for a, b in zip(stamps, stamps[1:])):
        raise ValueError("source_timestamp_invalid")
    if stamps[-1] - stamps[0] > 300 * 10**9:
        raise ValueError("five_minute_window_budget")
    sequences = [f.source_sequence for f, _ in facts]
    if any(type(s) is not int or s <= 0 for s in sequences) or any(a >= b for a, b in zip(sequences, sequences[1:])):
        raise ValueError("source_sequence_invalid")
    by_symbol, by_feed = defaultdict(list), defaultdict(list)
    for (fact, _), stamp in zip(facts, stamps):
        if not isinstance(fact.symbol, str) or re.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", fact.symbol) is None:
            raise ValueError("symbol_identity")
        if fact.feed_kind.value not in ("l2_quote", "l2_order", "l2_transaction"):
            raise ValueError("l2_feed_required")
        by_symbol[fact.symbol].append(stamp)
        by_feed[fact.feed_kind.value].append(stamp)
    observed = {name: peak(stamps, width) for name, width in (
        ("events_100us", 100000), ("events_1ms", 1000000),
        ("events_10ms", 10000000), ("events_1s", 1000000000))}
    observed.update({feed + "_1s": peak(by_feed[feed], 10**9)
                     for feed in ("l2_quote", "l2_order", "l2_transaction")})
    observed.update(max_symbol_events_1ms=max(peak(values, 10**6) for values in by_symbol.values()),
                    max_symbol_events_1s=max(peak(values, 10**9) for values in by_symbol.values()))
    callbacks = [f.metadata.get("native_callback_seq") for f, _ in facts]
    declared = [f.metadata.get("native_batch_record_count") for f, _ in facts]
    observed["callback_records_observed"] = max(Counter(callbacks).values()) if all(type(c) is int and c >= 0 for c in callbacks) else None
    observed["callback_records_declared"] = max(declared) if all(type(c) is int and c > 0 for c in declared) else None
    return dict(schema="book-workload-observation.v1", observed=observed,
                unmeasured_metrics=[name for name in METRICS if name not in observed],
                symbols=sorted(by_symbol), facts=len(facts), feeds={key: len(value) for key, value in by_feed.items()},
                source_identity=list(next(iter(identities))), source_span_ns=stamps[-1] - stamps[0],
                input_completeness="UNVERIFIED", market_capacity_verdict="UNVERIFIED",
                runtime_activation_allowed=False, production_operations="none",
                limitations=["Selected capture may omit other symbols, source callbacks, gaps or controls",
                             "Declared callback size is not independently verified",
                             "No book-state, RSS, recovery, fanout or public hotpath measurement",
                             "Observed arrival load is not proven sustainable processing capacity"])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.output.exists() or not args.output.parent.is_dir():
        raise ValueError("new_output_existing_parent_required")
    if shutil.disk_usage(args.output.parent).free < 5 * 1024**3:
        raise ValueError("disk_reserve_5GiB")
    if re.fullmatch(r"[a-f0-9]{64}", args.sha256) is None:
        raise ValueError("capture_hash_required")
    root = Path(__file__).resolve().parents[2]
    commit = git(root, "rev-parse", "HEAD")
    if git(root, "status", "--porcelain"):
        raise ValueError("fixed_clean_candidate_required")
    # Import only for explicit local file decoding; no worker, sockets or SDK startup.
    from scripts.verify.replay_l2_hotpath_capture import load_capture
    facts = load_capture(args.capture, args.sha256)
    report = describe_workload(facts)
    if git(root, "rev-parse", "HEAD") != commit or git(root, "status", "--porcelain"):
        raise ValueError("candidate_changed")
    report.update(candidate_commit=commit, input_sha256=args.sha256,
                  input_file=str(args.capture.resolve()), created_at=datetime.now(timezone.utc).isoformat(),
                  first_location=facts[0][1], last_location=facts[-1][1])
    with args.output.open("x", encoding="utf-8") as handle:
        json.dump(report, handle, ensure_ascii=False, indent=2)
    print(json.dumps(dict(candidate=commit, facts=len(facts), observed=report["observed"],
                          capacity_verdict="UNVERIFIED", runtime_activation_allowed=False)))


if __name__ == "__main__":
    main()
