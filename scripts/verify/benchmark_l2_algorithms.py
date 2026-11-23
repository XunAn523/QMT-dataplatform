"""SDK-free bounded differential benchmark of complete L2 apply payloads.

All inputs are synthetic; this is not market correctness or public WS timing.
Loads an explicitly selected local baseline l2_fit.py, never a network target.
"""
from __future__ import annotations

import argparse
from dataclasses import replace
import gc
import hashlib
import importlib.util
import json
from pathlib import Path
import platform
import shutil
import sys
from time import monotonic, perf_counter_ns, thread_time_ns

from realtime.streaming import FeedKind, L2BookEvent, PriceLevel, RawInput
from realtime.streaming.l2_fit import L2Fitter
from scripts.verify.analyze_precise_fit_latency import summarize
from scripts.verify.freeze_l2_hotpath_baseline import git


def load_baseline(path):
    path = Path(path).resolve(strict=True)
    if path.name != "l2_fit.py" or path.stat().st_size > 256*1024:
        raise ValueError("baseline_local_l2_fit_required")
    name = "_offline_baseline_l2_fit"
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module.L2Fitter


def inputs(depth, scenario, count):
    if scenario not in ("snapshot", "mixed_zero", "new_delete", "order_cancel", "calibration"):
        raise ValueError("unknown_scenario")
    initial_depth = depth-1 if scenario == "new_delete" else depth
    bids = tuple(PriceLevel(10000-i, 0 if scenario == "mixed_zero" and i%5 == 0 else 100)
                 for i in range(initial_depth))
    asks = tuple(PriceLevel(10001+i, 0 if scenario == "mixed_zero" and i%5 == 0 else 100)
                 for i in range(initial_depth))
    base = RawInput(source_id="qmt", source_session_id="offline-algorithm", source_generation=1,
        source_sequence=1, feed_sequence=1, feed_kind=FeedKind.L2_QUOTE, symbol="600900.SH",
        exchange="SH", received_at_utc_ns=1, payload_encoding="qmt-json-lossless",
        raw_payload=b"synthetic", source_sdk_release="offline", source_field_schema_revision="offline")
    sequences = {feed:0 for feed in FeedKind}
    for seq in range(1, count+1):
        timestamp = seq*10000
        if seq == 1 or scenario in ("snapshot", "mixed_zero") or (scenario == "calibration" and seq%3 == 1):
            event = L2BookEvent(timestamp, "quote", bids=bids, asks=asks)
            feed = FeedKind.L2_QUOTE
        else:
            # Worst-list-position insert/delete alternates without growing state.
            price = 9999-depth if scenario == "new_delete" else 10000
            event = L2BookEvent(timestamp, "order", order_id="bounded-order", direction=1 if seq%2 == 0 else 3,
                                order_type=1, price=price, quantity=1)
            feed = FeedKind.L2_ORDER
        sequences[feed] += 1
        yield replace(base, source_sequence=seq, feed_sequence=sequences[feed], feed_kind=feed,
                      received_at_utc_ns=seq, l2_book_event=event)


def run_case(cls, *, depth, scenario, samples, warmup, deadline):
    fitter = cls(max_depth=10, max_book_levels_per_side=max(4096,depth), checkpoint_writes_enabled=False,
                 snapshot_profile=cls.ALIGNED_SNAPSHOT_PROFILE)
    elapsed, cpu, digest = [], [], hashlib.sha256()
    was_enabled = gc.isenabled()
    gc.disable()  # Same policy as live HotPathGcGuard, restored on exit.
    try:
        for index, fact in enumerate(inputs(depth,scenario,samples+warmup)):
            if monotonic() >= deadline: raise TimeoutError("algorithm_deadline")
            cpu_start, start = thread_time_ns(), perf_counter_ns()
            output = fitter.apply(fact)
            wall = perf_counter_ns()-start
            cpu_used = thread_time_ns()-cpu_start
            if index >= warmup:
                elapsed.append(wall)
                cpu.append(cpu_used)
                digest.update(json.dumps(output,sort_keys=True,separators=(",", ":"),allow_nan=False).encode())
        return dict(wall=summarize(elapsed),thread_cpu=summarize(cpu),output_sha256=digest.hexdigest(),
                    input_count=samples+warmup, measured_count=samples,
                    book_levels=sum(len(s.bids)+len(s.asks) for s in fitter._states.values()))
    finally:
        if was_enabled: gc.enable()


def benchmark(baseline, *, depths=(10,100,1000,4096), scenarios=("snapshot","mixed_zero","new_delete","order_cancel","calibration"),
              samples=10000,warmup=200,rounds=5,max_seconds=600):
    if (type(samples) is not int or not 1 <= samples <= 10000 or not 0 <= warmup <= 1000
            or not 1 <= rounds <= 5 or not 1 <= max_seconds <= 600
            or not depths or any(type(d) is not int or not 10 <= d <= 4096 for d in depths)
            or len(depths)>4 or len(scenarios)>5): raise ValueError("algorithm_bounds")
    deadline, rows = monotonic()+max_seconds, []
    stopped = None
    for depth in depths:
        for scenario in scenarios:
            for round_no in range(1,rounds+1):
                order = (("baseline",baseline),("candidate",L2Fitter))
                if round_no%2 == 0: order=order[::-1]
                pair = []
                for name,cls in order:
                    try:
                        result = run_case(cls,depth=depth,scenario=scenario,samples=samples,warmup=warmup,deadline=deadline)
                    except TimeoutError:
                        stopped = dict(reason="algorithm_deadline",depth=depth,scenario=scenario,
                                       round=round_no,version=name)
                        break
                    pair.append(dict(version=name,depth=depth,scenario=scenario,round=round_no,**result))
                if stopped: break
                same = pair[0]["output_sha256"] == pair[1]["output_sha256"]
                rows.extend(dict(payload_match=same,**r) for r in pair)
            if stopped: break
        if stopped: break
    candidate = [r for r in rows if r["version"] == "candidate"]
    return dict(schema="l2-algorithm-comparison.v1", production_operations="none", synthetic=True,
        platform=platform.platform(),scope="whole_fitter_apply_not_public_WS", rows=rows,
        stopped=stopped, matrix_complete=stopped is None,
        qualifying_sample_size=samples>=10000 and warmup>=200 and rounds==5,
        payload_verdict="UNVERIFIED" if stopped else "PASS" if all(r["payload_match"] for r in rows) else "FAIL",
        strict_apply_verdict="FAIL" if any(r["wall"]["ge_1ms"] for r in candidate) else "UNVERIFIED" if stopped else "PASS",
        public_hotpath_verdict="UNVERIFIED", independent_market_correctness="UNVERIFIED")


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--baseline",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    p.add_argument("--depths",type=int,nargs="+",default=[10,100,1000,4096])
    p.add_argument("--scenarios",nargs="+",default=["snapshot","mixed_zero","new_delete","order_cancel","calibration"])
    p.add_argument("--samples",type=int,default=10000)
    p.add_argument("--warmup",type=int,default=200)
    p.add_argument("--rounds",type=int,default=5)
    p.add_argument("--max-seconds",type=int,default=600)
    args=p.parse_args(argv)
    if args.output.exists(): raise ValueError("new_output_required")
    if shutil.disk_usage(args.output.parent).free < 5*1024**3: raise ValueError("disk_reserve")
    baseline=load_baseline(args.baseline)
    result=benchmark(baseline,depths=args.depths,scenarios=args.scenarios,samples=args.samples,
                     warmup=args.warmup,rounds=args.rounds,max_seconds=args.max_seconds)
    result["baseline_file_sha256"]=hashlib.sha256(args.baseline.read_bytes()).hexdigest()
    code_root=Path(__file__).resolve().parents[2]
    baseline_root=args.baseline.resolve().parents[2]
    result.update(candidate_commit=git(code_root,"rev-parse","HEAD"),
        candidate_working_tree=git(code_root,"status","--porcelain"),
        baseline_commit=git(baseline_root,"rev-parse","HEAD"),
        baseline_working_tree=git(baseline_root,"status","--porcelain"))
    with args.output.open("x",encoding="utf-8") as handle: json.dump(result,handle,ensure_ascii=False,indent=2)
    print(json.dumps({k:v for k,v in result.items() if k != "rows"}))
    return 0 if result["payload_verdict"] == result["strict_apply_verdict"] == "PASS" else 1


if __name__ == "__main__": raise SystemExit(main())
