"""Profile exact synthetic L2 service RPC and immutable history projections."""

import argparse
import cProfile
import hashlib
import json
import math
import os
import pstats
import statistics
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(Path(os.getenv("QMT_P6_IMPL_ROOT", ROOT)).resolve()))
from realtime.fit_archive import history
from realtime.fit_archive.records import digest, fit
from realtime.standalone.native import NativeProcess
from workload import DAY, configuration, normalize, split, symbols, workload


def percentiles(values):
    ordered = sorted(values)
    return {f"p{label}_ns": ordered[math.ceil(q * len(ordered)) - 1]
            for label, q in (("50", .5), ("99", .99), ("999", .999))}


def rpc(exe, stocks, requests, batch=1, shards=1):
    def run(partition):
        scope, items = partition
        engine = NativeProcess(exe, "--fit-service-trace")
        results, latency, samples = [], [], []
        try:
            assert engine.call(configuration(scope))["result"] is True
            for index in range(0, len(items), batch):
                chunk = items[index:index + batch]
                start = time.perf_counter_ns()
                values = [engine.call(chunk[0])] if batch == 1 else engine.call_many(chunk)
                latency.append(time.perf_counter_ns() - start)
                for item, value in zip(chunk, values, strict=True):
                    if value["error"] or not value["fitted"] or not value["result"]["outputs"]:
                        raise RuntimeError("synthetic quote did not fit")
                    stamp = item["input"]["source_sequence"]
                    result = value["result"]
                    projection = (result["outcome"], result["admission"], result["outputs"], value["fitted"])
                    results.append((stamp, hashlib.sha256(normalize(value)).hexdigest(), digest(projection)))
                    if len(samples) < 60:
                        samples.append((item, value))
        finally:
            engine.close()
        return results, latency, samples

    started = time.perf_counter_ns()
    if shards == 1:
        pieces = [run((stocks, requests))]
    else:
        with ThreadPoolExecutor(max_workers=shards) as pool:
            pieces = list(pool.map(run, split(stocks, requests, shards)))
    elapsed = time.perf_counter_ns() - started
    events = [pair for result, _, _ in pieces for pair in result]
    calls = [sample for _, durations, _ in pieces for sample in durations]
    return dict(events=len(events), batch=batch, shards=shards, calls=len(calls),
                seconds=elapsed / 1e9, events_per_second=len(events) * 1e9 / elapsed,
                latency_scope="complete request call, including batch results when batched",
                checksum=digest(sorted((stamp, full) for stamp, full, _ in events)),
                book_checksum=digest(sorted((stamp, books) for stamp, _, books in events)),
                **percentiles(calls)), pieces[0][2]


def projections(samples, iterations=100):
    meta = dict(run="p6-profile", shard="0", day=DAY, profile="fixture", engine="p6")
    rows = [fit(meta, i, req, result) for i, (req, result) in enumerate(samples, 1)]
    batch = dict(id="0"*64, first=1, last=len(rows), digest="1"*64)
    expected = history.table_rows(batch, rows)["book_outputs"]
    focused = getattr(history, "table_page_rows", None)
    select = (lambda: history.table_rows(batch, rows)["book_outputs"]) if focused is None else (
        lambda: focused(batch, rows, "book_outputs"))
    times = []
    for _ in range(iterations):
        before = time.perf_counter_ns()
        values = select()
        times.append(time.perf_counter_ns() - before)
        assert values == expected and values[0][1] == date.fromisoformat(DAY)
    return dict(iterations=iterations, book_rows=len(expected), algorithm="all_tables" if focused is None else
                "selected_table", checksum=digest([list(row[:1])+list(row[2:]) for row in expected]),
                **percentiles(times))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--exe", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--baseline-only", action="store_true")
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    stocks = symbols(24)
    requests = list(workload(stocks, 96))
    checksum = digest(requests)
    measurements = []
    first = None
    modes = [(1, 1)] if args.baseline_only else [(1, 1), (16, 1), (16, 2), (16, 4)]
    for batch, shards in modes:
        repeats = []
        for _ in range(3):
            entry, samples = rpc(args.exe, stocks, requests, batch=batch, shards=shards)
            repeats.append(entry)
            if first is None:
                first = samples
        assert len({entry["checksum"] for entry in repeats}) == 1
        measurements.append(dict(batch=batch, shards=shards, runs=repeats,
                                 median_eps=statistics.median(r["events_per_second"] for r in repeats)))
    if len({r["runs"][0]["checksum"] for r in measurements if r["shards"] == 1}) != 1:
        raise RuntimeError("native micro-batching changed decisions or outputs")
    if len({r["runs"][0]["book_checksum"] for r in measurements}) != 1:
        raise RuntimeError("synthetic sharding changed Book projections")
    for measurement in measurements:
        measurement["ordered_full_trace_equal_to_scalar"] = (
            measurement["runs"][0]["checksum"] == measurements[0]["runs"][0]["checksum"]
        )
    projection = projections(first)
    profiler = cProfile.Profile()
    profiler.runcall(rpc, args.exe, stocks[:4], list(workload(stocks[:4], 48)))
    profiler.runcall(projections, first, 12)
    with (args.out / "hotspots.txt").open("w", encoding="utf-8") as output:
        pstats.Stats(profiler, stream=output).strip_dirs().sort_stats("cumulative").print_stats(36)
    value = dict(status="PASS", scope="synthetic native RPC and archive projection CPU only",
                 engine=json.loads(subprocess.check_output([args.exe, "--version"])),
                 trace_sha256=checksum, measurements=measurements, projection=projection,
                 shard_scope="Independent native processes; generation-start incidents are partition-local. "
                             "Full control equivalence is not asserted for multiple shards.")
    if not args.baseline_only:
        growth = symbols(6600)
        growth_trace = list(workload(growth, 1))
        cardinality, _ = rpc(args.exe, growth, growth_trace, batch=16, shards=1)
        partitioned, _ = rpc(args.exe, growth, growth_trace, batch=16, shards=4)
        if cardinality["book_checksum"] != partitioned["book_checksum"]:
            raise RuntimeError("growth Book projections diverge")
        value["l2_synthetic_growth"] = dict(symbols=len(growth), single=cardinality, four=partitioned)
    (args.out / "profile.json").write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
