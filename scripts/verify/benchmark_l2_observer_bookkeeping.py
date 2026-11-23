"""Local-only diagnostic microbenchmark, not a public-path acceptance receipt.

Compare explicit fixed Git copies with identical synthetic boundaries and facts.
External wall/thread clocks measure bookkeeping; synthetic T0 values are NOT
market latency observations. No SDK, sockets, dependency changes or production.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import platform
import shutil
import tempfile
from time import monotonic, perf_counter_ns, thread_time_ns
from types import SimpleNamespace

from realtime.runtime.hot_path_gc import HotPathGcGuard
from scripts.verify.analyze_precise_fit_latency import summarize
from scripts.verify.freeze_l2_hotpath_baseline import git


def load(root, name):
    path = root / 'realtime' / 'runtime' / f'{name}.py'
    spec = importlib.util.spec_from_file_location(f'bookkeeping_{name}_{id(root)}', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module, hashlib.sha256(path.read_bytes()).hexdigest()


def case(root, mode, directory, samples, warmup, deadline):
    module, digest = load(root, 'hotpath_probe' if mode == 'worker_counter' else 'latency_attribution')
    raw = SimpleNamespace(symbol='600900.SH', feed_kind=SimpleNamespace(value='l2_quote'),
                          source_id='qmt', source_session_id='offline', source_generation=1,
                          source_sequence=1, feed_sequence=1, received_at_utc_ns=100)
    if mode == 'worker_counter':
        probe = module.WorkerHotpathProbe(replica='r0', retain_trace=False, clock=lambda: 1_000_002)
        message = SimpleNamespace(received_mono_ns=1)

        def observe():
            probe.begin(message, 2)
            probe.identity(raw)
            probe.mark(7, 1_000_001)
            probe.finish('emitted')

        snapshot = probe.snapshot
    else:
        probe = module.AttributionProbe('l2-worker', 'r0', directory, 1, 2**63-1, boot_id='offline')
        probe.active = lambda: True
        probe.disabled = mode == 'attribution_counter'
        points = dict(callback_enter=1, worker_decode_begin=2, worker_decode_end=3,
                      normalize_end=4, fit_end=5, publish_end=1_000_001)

        def observe():
            probe._observe(raw, points, worker=True, cpu_ns=100)

        def snapshot():
            # Retain the complete stable counter/trace body, excluding only
            # wall-clock observations and run-local PID (not business fields).
            rows = [{k: v for k, v in row.items()
                     if k not in ('observed_wall_ns', 'publish_wall_ns', 'pid')}
                    for row in probe.queue]
            return dict(counts=probe.counts, stats={str(k): v for k, v in probe.stats.items()}, traces=rows)

    wall, cpu = [], []
    with HotPathGcGuard():
        for index in range(samples + warmup):
            if monotonic() >= deadline:
                raise TimeoutError('bookkeeping_deadline')
            raw.source_sequence = raw.feed_sequence = index + 1
            started = perf_counter_ns()
            cpu_started = thread_time_ns()
            observe()
            elapsed_cpu = thread_time_ns() - cpu_started
            elapsed = perf_counter_ns() - started
            if index >= warmup:
                wall.append(elapsed)
                cpu.append(elapsed_cpu)
    body = snapshot()
    return dict(mode=mode, wall=summarize(wall), thread_cpu=summarize(cpu),
                evidence_sha256=hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest(),
                module_sha256=digest, input_count=samples + warmup)


def benchmark(baseline, candidate, *, samples=10000, warmup=200, rounds=5, max_seconds=120):
    if (type(samples) is not int or not 1 <= samples <= 10000
            or type(warmup) is not int or not 0 <= warmup <= 1000
            or type(rounds) is not int or not 1 <= rounds <= 5
            or type(max_seconds) is not int or not 1 <= max_seconds <= 600):
        raise ValueError('bookkeeping_budget')
    roots = dict(baseline=Path(baseline).resolve(), candidate=Path(candidate).resolve())
    provenance = {}
    for label, root in roots.items():
        provenance[label] = dict(commit=git(root, 'rev-parse', 'HEAD'),
                                 clean=not git(root, 'status', '--porcelain'))
    deadline, results = monotonic() + max_seconds, []
    with tempfile.TemporaryDirectory(prefix='l2-observer-bookkeeping-') as temporary:
        if shutil.disk_usage(temporary).free < 5 * 1024**3:
            raise ValueError('bookkeeping_disk_reserve')
        for round_no in range(1, rounds + 1):
            order = ('baseline', 'candidate') if round_no % 2 else ('candidate', 'baseline')
            for mode in ('worker_counter', 'attribution_counter', 'attribution_trace'):
                for label in order:
                    row = case(roots[label], mode, Path(temporary), samples, warmup, deadline)
                    results.append(dict(round=round_no, version=label, **row))
    equivalent = all(len({row['evidence_sha256'] for row in results if row['mode'] == mode}) == 1
                     for mode in ('worker_counter', 'attribution_counter', 'attribution_trace'))
    return dict(schema='l2-observer-bookkeeping.v1', scope='synthetic_observer_functions_only',
                synthetic_timestamps=True, public_hotpath='UNVERIFIED', deployment_allowed=False,
                environment=dict(platform=platform.platform(), python=platform.python_version(),
                                 measured_clocks='perf_counter_ns and thread_time_ns'),
                samples=samples, warmup=warmup, rounds=rounds, provenance=provenance,
                equivalent_counters_and_trace_body=equivalent, cases=results,
                limitations=['Not full worker/book ring overhead', 'Not actual market latency',
                             'Wall minus thread CPU is not a scheduler root-cause proof',
                             'No performance PASS inferred from isolated microbenchmarks'])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline', type=Path, required=True)
    parser.add_argument('--candidate', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if args.output.exists():
        parser.error('output must be a new file')
    report = benchmark(args.baseline, args.candidate)
    with args.output.open('x', encoding='utf-8') as handle:
        json.dump(report, handle, indent=2)
    print(json.dumps({k: report[k] for k in ('scope', 'equivalent_counters_and_trace_body', 'deployment_allowed')}))
    return 0 if report['equivalent_counters_and_trace_body'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
