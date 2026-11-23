"""Bounded SDK-free inproc benchmark. Never connects to production.

Measures whole worker.pump including observer bookkeeping. Public WS route
timing remains UNVERIFIED here; integration tests exercise that separate hook.
This diagnostic is NOT a deployment or strict end-to-end acceptance receipt.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import platform
import shutil
from time import monotonic, perf_counter_ns
from uuid import uuid4

import zmq

from realtime.runtime.hotpath_probe import WorkerHotpathProbe
from realtime.runtime.hot_path_gc import HotPathGcGuard
from realtime.runtime.live_stages import L2LiveWorker, QmtSourceLivePublisher, _decode_public_live_message
from realtime.runtime.zmq_live_bus import ZmqLivePublisher, ZmqLiveSubscriber
from realtime.streaming import FeedKind, RawInput
from realtime.streaming.l2_fit import L2Fitter
from scripts.verify.analyze_precise_fit_latency import summarize
from scripts.verify.freeze_l2_hotpath_baseline import git


def run_case(*, mode, samples=1000, warmup=200, depth=2, deadline=None):
    if (mode not in ("off", "counter", "trace") or type(samples) is not int
            or type(warmup) is not int or not 1 <= samples <= 10000 or not 0 <= warmup <= 1000):
        raise ValueError("benchmark_bounds")
    if type(depth) is not int or not 1 <= depth <= 4096: raise ValueError("depth_bounds")
    deadline = monotonic()+120 if deadline is None else deadline
    context = zmq.Context()
    try:
        with ExitStack() as stack:
            gc_guard = stack.enter_context(HotPathGcGuard())
            gc_before = gc_guard.snapshot()
            raw_endpoint, book_endpoint = (f"inproc://hotpath-{uuid4().hex}" for _ in range(2))
            raw_pub = stack.enter_context(ZmqLivePublisher(raw_endpoint, high_watermark=16,
                       context=context, observe_subscriptions=True))
            raw_sub = stack.enter_context(ZmqLiveSubscriber((raw_endpoint,), topics=("raw.qmt.",),
                       high_watermark=16, context=context, observe_receive_time=mode!="off"))
            book_pub = stack.enter_context(ZmqLivePublisher(book_endpoint, high_watermark=16,
                       context=context, observe_subscriptions=True, producer_replica_id="r0"))
            book_sub = stack.enter_context(ZmqLiveSubscriber((book_endpoint,), topics=("public.l2",),
                       high_watermark=16, context=context))
            raw_pub.wait_for_test_subscription("raw.qmt.")
            book_pub.wait_for_test_subscription("public.l2")
            probe = None if mode == "off" else WorkerHotpathProbe(
                replica="r0", sample_mod=64, retain_trace=mode == "trace")
            fitter = L2Fitter(max_depth=10, checkpoint_writes_enabled=False,
                              snapshot_observer=probe.snapshot_started if probe else None)
            worker = L2LiveWorker(subscriber=raw_sub,publisher=book_pub,fitter=fitter,hotpath_probe=probe)
            source = QmtSourceLivePublisher(raw_pub)
            values, digest = [], hashlib.sha256()
            base = RawInput(source_id="qmt",source_session_id="offline-hotpath",source_generation=1,
                            source_sequence=1,feed_sequence=1,feed_kind=FeedKind.L2_QUOTE,
                            symbol="600900.SH",exchange="SH",received_at_utc_ns=1,
                            payload_encoding="qmt-json-lossless",raw_payload=json.dumps(dict(
                                feed_kind="l2_quote",operation="snapshot",event_time_ns=1,
                                bids=[dict(price=100-i*.01,quantity=100) for i in range(depth)],
                                asks=[dict(price=101+i*.01,quantity=100) for i in range(depth)]
                            ),separators=(",", ":")).encode(),
                            source_sdk_release="offline",source_field_schema_revision="offline")
            for sequence in range(1, samples+warmup+1):
                if monotonic() >= deadline: raise TimeoutError("benchmark_deadline")
                fact = replace(base,source_sequence=sequence,feed_sequence=sequence,received_at_utc_ns=sequence)
                if not source.publish(fact): raise AssertionError("source_publish_rejected")
                started = perf_counter_ns()
                result = worker.pump(max_messages=1,timeout_ms=100)
                elapsed = perf_counter_ns()-started
                messages = book_sub.poll(max_messages=1,timeout_ms=100)
                if result.consumed != 1 or result.emitted != 1 or len(messages) != 1:
                    raise AssertionError("input_output_count_mismatch")
                payload = _decode_public_live_message(messages[0])["payload"]
                if payload["source_sequence"] != sequence: raise AssertionError("sequence_mismatch")
                if sequence > warmup:
                    values.append(elapsed)
                    digest.update(messages[0].binary_payload)
            return dict(mode=mode,summary=summarize(values),output_sha256=digest.hexdigest(),
                        queue_bound=16,depth=depth,probe=None if probe is None else probe.snapshot(),
                        probe_scope="all_inputs_including_warmup_not_measured_window_delta",
                        input_output_count=samples+warmup,
                        gc_before=gc_before,gc_after=gc_guard.snapshot(),
                        worker_processing=worker.latency_probe.snapshot())
    finally:
        context.term()


def benchmark(*, samples=1000, warmup=200, rounds=5, depth=2, max_seconds=120):
    if type(rounds) is not int or not 1 <= rounds <= 5 or not 1 <= max_seconds <= 600:
        raise ValueError("benchmark_budget")
    deadline = monotonic()+max_seconds
    cases = []
    for i in range(rounds):
        modes = ("off","counter","trace") if i%2 == 0 else ("trace","counter","off")
        for mode in modes:
            result = run_case(mode=mode,samples=samples,warmup=warmup,depth=depth,deadline=deadline)
            cases.append(dict(round=i+1,**result))
    functional = len({r["output_sha256"] for r in cases}) == 1
    overhead = []
    for i in range(1,rounds+1):
        group = {r["mode"]:r["summary"] for r in cases if r["round"] == i}
        for mode in ("counter","trace"):
            overhead.append(dict(round=i,mode=mode,
                p99_ratio=group[mode]["p99_ns"]/group["off"]["p99_ns"],
                max_not_worse=group[mode]["max_ns"] <= group["off"]["max_ns"]))
    observer_pass = all(r["p99_ratio"] <= 1.05 and r["max_not_worse"] for r in overhead)
    return dict(schema="offline-worker-hotpath-benchmark.v1",platform=platform.platform(),
                production_operations="none",scope="inproc_whole_worker_cycle_not_public_WS",
                functional_verdict="PASS" if functional else "FAIL",
                observer_gate="PASS" if observer_pass else "FAIL",overhead=overhead,
                strict_worker_cycle="FAIL" if any(r["summary"]["ge_1ms"] for r in cases) else "PASS",
                public_hotpath_verdict="UNVERIFIED",samples=samples,warmup=warmup,cases=cases)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--samples",type=int,default=1000)
    parser.add_argument("--rounds",type=int,default=5)
    parser.add_argument("--warmup",type=int,default=200)
    parser.add_argument("--depth",type=int,default=2)
    parser.add_argument("--max-seconds",type=int,default=120)
    args = parser.parse_args(argv)
    if args.output.exists(): raise ValueError("new_output_required")
    if shutil.disk_usage(args.output.parent).free < 5*1024**3:
        raise ValueError("local_disk_reserve_5GiB")
    report = benchmark(samples=args.samples,rounds=args.rounds,warmup=args.warmup,
                       depth=args.depth,max_seconds=args.max_seconds)
    code_root=Path(__file__).resolve().parents[2]
    report.update(candidate_commit=git(code_root,"rev-parse","HEAD"),
                  candidate_working_tree=git(code_root,"status","--porcelain"),
                  probe_configuration="worker_only_not_gateway_ring")
    with args.output.open("x",encoding="utf-8") as handle:
        json.dump(report,handle,ensure_ascii=False,indent=2)
    print(json.dumps({k:v for k,v in report.items() if k not in ("cases","overhead")}))
    return 0 if report["functional_verdict"] == report["observer_gate"] == report["strict_worker_cycle"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
