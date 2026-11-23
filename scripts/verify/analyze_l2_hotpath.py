"""Offline strict L2 hot-path contract; no SDK or production access.

T0 is application receive, NOT source callback or kernel enqueue. T9 is before
public WS send, NOT internal PUB return. Caller must join by adopted producer,
never nearest timestamp. Counters/witnesses are supplied evidence, not acquired
or independently certified by this analyzer. Legacy v1 traces stay separate.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re

from scripts.verify.analyze_precise_fit_latency import (
    InvalidTrace, MAX_RECORDS, positive_integer, read_rows, summarize, wall_ns,
)


METRICS = ("decode_transport", "decode_raw", "normalize", "state_update",
           "snapshot", "encode", "internal_send", "gateway_prepare",
           "fit", "public_hotpath", "worker_service")
IDENTITY = ("source_id", "source_session_id", "source_generation", "symbol",
            "feed_kind", "source_sequence", "feed_sequence", "trigger_event_id")


def _population_verdict(populations, replicas, start, end, minimum, generations, stats):
    by_replica = {}
    reasons = []
    failed = False
    for p in populations:
        if not isinstance(p, dict) or p.get("replica") not in replicas or p.get("replica") in by_replica:
            reasons.append("unexpected_or_duplicate_population"); continue
        replica = p["replica"]
        by_replica[replica] = p
        try:
            if (p.get("scope") != "T9-T0" or p.get("window_start_ns") != start
                    or p.get("window_end_ns") != end or not p.get("generation")
                    or not p.get("boot_id") or not positive_integer(p.get("worker_pid"))):
                raise ValueError("population_scope_or_generation")
            if replica in generations and (p["boot_id"], p["worker_pid"]) != generations[replica][:2]:
                raise ValueError("population_trace_generation_mismatch")
            before, after = p["before"], p["after"]
            if before.get("generation") != p["generation"] or after.get("generation") != p["generation"]:
                raise ValueError("population_generation_changed")
            delta = {}
            for name in ("samples", "ge_1ms", "invalid", "observation_drop"):
                b, a = before[name], after[name]
                if type(a) is not int or type(b) is not int or b < 0 or a < b:
                    raise ValueError("population_counter_reset_or_invalid")
                delta[name] = a - b
            if delta["ge_1ms"] > delta["samples"]:
                raise ValueError("population_impossible_count")
            failed |= delta["ge_1ms"] > 0
            if (delta["samples"] < minimum or delta["invalid"] or delta["observation_drop"]
                    or p.get("witness_count") != delta["samples"]
                    or type(p.get("witness_count")) is not int
                    or p.get("witness_kind") != "independent_gateway_send_identity_ledger"
                    or not isinstance(p.get("output_digest"), str)
                    or not re.fullmatch("[0-9a-f]{64}", p["output_digest"])
                    or p["output_digest"] != p.get("witness_digest")):
                raise ValueError("population_coverage_or_witness")
            maximum = p.get("window_max_ns")
            if (type(maximum) is not int or maximum < 0
                    or (maximum >= 1_000_000) != bool(delta["ge_1ms"])):
                raise ValueError("population_max_counter_inconsistent")
            traced = stats[replica]["public_hotpath"]
            if (delta["samples"] < traced["samples"]
                    or delta["ge_1ms"] < traced["ge_1ms"]
                    or (traced["max_ns"] is not None and maximum < traced["max_ns"])):
                raise ValueError("population_trace_inconsistent")
        except (KeyError, TypeError, ValueError) as exc:
            reasons.append(f"{replica}:{exc}")
    if set(by_replica) != set(replicas): reasons.append("population_replica_missing")
    # An observed violation is not erased by other missing coverage.
    verdict = "FAIL" if failed else "UNVERIFIED" if reasons else "PASS"
    if verdict == "PASS" and any(s["public_hotpath"]["ge_1ms"] for s in stats.values()):
        verdict = "FAIL"
    return verdict, reasons


def analyze(rows, *, replicas, window_start_ns, window_end_ns,
            populations=(), minimum_samples=100):
    if (not positive_integer(window_start_ns) or not positive_integer(window_end_ns)
            or window_start_ns >= window_end_ns or not positive_integer(minimum_samples)
            or not replicas or len(replicas) != len(set(replicas))
            or any(not isinstance(r, str) or not r for r in replicas)):
        raise InvalidTrace("analysis_scope")
    values = {r: {name: [] for name in METRICS} for r in replicas}
    seen, generations, slow = set(), {}, []
    excluded = 0
    for ordinal, row in enumerate(rows, 1):
        if ordinal > MAX_RECORDS: raise InvalidTrace("record_budget")
        if (not isinstance(row, dict) or row.get("schema") != "l2-hotpath-trace.v1"
                or row.get("clock") != "server_monotonic_ns"):
            raise InvalidTrace("hotpath_schema_required")
        boot = row.get("boot_id")
        if not isinstance(boot, str) or not boot or boot != row.get("worker_boot_id") or boot != row.get("gateway_boot_id"):
            raise InvalidTrace("cross_boot")
        replica = row.get("worker_replica")
        if replica not in values or row.get("adopted_worker_replica") != replica:
            raise InvalidTrace("unexpected_or_unproven_adopted_replica")
        for key in ("worker_pid", "gateway_pid", "source_generation", "source_sequence",
                    "feed_sequence", "start_wall_ns", "end_wall_ns"):
            if not positive_integer(row.get(key)): raise InvalidTrace("invalid_" + key)
        for key in set(IDENTITY) - {"source_generation", "source_sequence", "feed_sequence"}:
            if not isinstance(row.get(key), str) or not row[key]: raise InvalidTrace("missing_identity")
        if row["feed_kind"] not in ("l2_quote", "l2_order", "l2_transaction"):
            raise InvalidTrace("invalid_l2_feed")
        if row["end_wall_ns"] < row["start_wall_ns"]: raise InvalidTrace("wall_regression")
        if not (window_start_ns <= row["start_wall_ns"] and row["end_wall_ns"] < window_end_ns):
            excluded += 1; continue
        generation = (boot, row["worker_pid"], row["source_session_id"], row["source_generation"])
        if replica in generations and generations[replica] != generation:
            raise InvalidTrace("generation_changed")
        generations[replica] = generation
        identity = (replica, *(row[key] for key in IDENTITY))
        if identity in seen: raise InvalidTrace("duplicate_identity")
        seen.add(identity)
        points = row.get("timestamps_ns")
        if (not isinstance(points, dict) or set(points) != {f"T{i}" for i in range(11)}
                or any(not positive_integer(v) for v in points.values())):
            raise InvalidTrace("missing_or_inexact_timestamp")
        t = [points[f"T{i}"] for i in range(11)]
        # PUB completion and receive are concurrent; do NOT require T7 <= T8.
        pairs = [(i, i+1) for i in range(7)] + [(6,8),(8,9),(7,10)]
        if any(t[b] < t[a] for a,b in pairs): raise InvalidTrace("non_monotonic_timestamp")
        durations = dict(zip(METRICS[:7], (t[i+1]-t[i] for i in range(7))))
        durations.update(gateway_prepare=t[9]-t[8], fit=t[5]-t[3],
                         public_hotpath=t[9]-t[0], worker_service=t[10]-t[0])
        for name, value in durations.items(): values[replica][name].append(value)
        if durations["public_hotpath"] >= 1_000_000 and len(slow) < 128:
            slow.append(dict(identity={k: row[k] for k in IDENTITY}, replica=replica,
                             timestamps_ns=points, durations_ns=durations))
    stats = {r: {k: summarize(v) for k,v in metrics.items()} for r,metrics in values.items()}
    violations = sum(s["public_hotpath"]["ge_1ms"] for s in stats.values())
    insufficient = any(s["public_hotpath"]["samples"] < minimum_samples for s in stats.values())
    trace = "FAIL" if violations else "UNVERIFIED" if insufficient else "PASS"
    population, reasons = _population_verdict(
        populations, replicas, window_start_ns, window_end_ns, minimum_samples, generations, stats)
    overall = "FAIL" if "FAIL" in (trace, population) else "PASS" if population == "PASS" else "UNVERIFIED"
    return dict(schema="l2-hotpath-analysis.v1", trace_verdict=trace,
                full_population_verdict=population, overall=overall,
                population_reasons=reasons, per_replica=stats,
                excluded_outside_window=excluded, slow_events=slow,
                slow_retention="first_128_not_all_events", g00_pass_receipt_created=False,
                scope="application_receive_to_public_WS_send_before_excludes_pre_receive_queues",
                evidence_limit="Supplied counters and witness ledger require external provenance review; not a production receipt.")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--populations", type=Path)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--replicas", nargs="+", required=True)
    args = parser.parse_args(argv)
    if args.output.exists() or args.output.resolve() == args.input.resolve():
        raise InvalidTrace("new_output_required")
    digest = hashlib.sha256()
    try:
        populations = []
        if args.populations:
            if args.populations.stat().st_size > 1024**2: raise InvalidTrace("population_byte_budget")
            populations = json.loads(args.populations.read_text(encoding="utf-8"))
            if not isinstance(populations, list) or len(populations) > 64: raise InvalidTrace("population_budget")
        report = analyze(read_rows(args.input, digest=digest), replicas=args.replicas,
                         window_start_ns=wall_ns(args.start), window_end_ns=wall_ns(args.end),
                         populations=populations)
        report["input_sha256"] = digest.hexdigest()
        if args.populations:
            report["population_sha256"] = hashlib.sha256(args.populations.read_bytes()).hexdigest()
    except (InvalidTrace, ValueError) as exc:
        report = dict(schema="l2-hotpath-analysis.v1", overall="UNVERIFIED", reason=str(exc),
                      g00_pass_receipt_created=False)
    with args.output.open("x", encoding="utf-8") as handle:
        json.dump(report, handle, ensure_ascii=False, indent=2)
    print(json.dumps(dict(overall=report["overall"], output=str(args.output))))
    return 0 if report["overall"] == "PASS" else 1 if report["overall"] == "FAIL" else 2


if __name__ == "__main__":
    raise SystemExit(main())
