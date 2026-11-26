"""Compare exact outputs and isolated CPU timings of both compute backends.

Synthetic offline evidence only. This does not qualify QMT SDK or WS latency.
"""
import argparse
from datetime import datetime
from decimal import Decimal, localcontext
import hashlib
import json
import os
from pathlib import Path
import platform
import statistics
import subprocess
import sys
from time import monotonic, perf_counter_ns
from zoneinfo import ZoneInfo


def timed(call, count):
    for _ in range(30):
        call()
    times = []
    digest = hashlib.sha256()
    for _ in range(count):
        started = perf_counter_ns()
        result = call()
        times.append(perf_counter_ns()-started)
        digest.update(repr(result).encode())
    return {'median_ns': statistics.median(times), 'output_sha256': digest.hexdigest(), 'count': count}


def worker(samples):
    from realtime.compute import BACKEND, backend_info, reduce_rollup
    from realtime.streaming.l2_fit import L2Fitter, _PriceBook
    from realtime.split_runtime.safe_l2_fitter import SafeL2Fitter
    from realtime.split_runtime.l2_book_policy import L2BookPolicy
    from realtime.intraday_quote_bars.rollup import MinuteBar, MINUTE_NS, build_rollup
    from scripts.verify.benchmark_l2_algorithms import run_case
    policy = L2BookPolicy.from_document(dict(schema='l2-book-policy.v1', symbols=['600900.SH'], quantity_scale=1,
        quantity_units=dict.fromkeys(('l2_quote','l2_order','l2_transaction'), 'VENDOR_NATIVE'), units_verified=True,
        semantics_verified=True, snapshot_profile=L2Fitter.ALIGNED_SNAPSHOT_PROFILE, price_ticks={'600900.SH':'0.01'},
        approval_ref='synthetic offline benchmark only', evidence_origin='SYNTHETIC_GOLDEN',
        evidence_sha256=dict.fromkeys(('units','semantics','snapshot','prices'),'a'*64)), ('600900.SH',), allow_synthetic=True)
    class SyntheticSafeFitter(SafeL2Fitter):
        def __init__(self, **kwargs):
            kwargs.pop('snapshot_profile', None)
            super().__init__(policy=policy, **kwargs)
    rows = {}
    for depth in (10, 1000, 4096):
        book = _PriceBook({i: i+1 for i in range(1, depth+1)})
        def churn():
            book[0] = 10
            top = book.top(10, reverse=True)
            del book[0]
            return top
        rows[f'l2_index_churn_{depth}'] = timed(churn, samples)
        for scenario in ('snapshot', 'new_delete', 'order_cancel'):
            count = min(samples, 200) if scenario == 'snapshot' else samples
            value = run_case(L2Fitter, depth=depth, scenario=scenario, samples=count, warmup=30, deadline=monotonic()+120)
            rows[f'l2_apply_{scenario}_{depth}'] = dict(median_ns=value['wall']['p50_ns'],
                output_sha256=value['output_sha256'], count=count)
            value = run_case(SyntheticSafeFitter, depth=depth, scenario=scenario, samples=count,
                             warmup=30, deadline=monotonic()+120)
            rows[f'l2_safe_apply_{scenario}_{depth}'] = dict(median_ns=value['wall']['p50_ns'],
                output_sha256=value['output_sha256'], count=count)
    start = int(datetime(2026, 11, 23, 13, 0, tzinfo=ZoneInfo('Asia/Shanghai')).timestamp())*1_000_000_000
    bars = tuple(MinuteBar('600900.SH', '2026-11-23', start+i*MINUTE_NS, 1,
                    Decimal('10.01'), Decimal('10.02'), Decimal('10.00'), Decimal('10.01'),
                    Decimal('100.000000000000000001'), Decimal('1000.123456789012345678'),
                    'COMPLETE', i<60, 1, 'fixture-exact-units') for i in range(1, 61))
    with localcontext() as context:
        context.prec = 128
        rows['l1_decimal_reduce_60'] = timed(lambda: reduce_rollup(bars), samples)
    rows['l1_rollup_60'] = timed(lambda: build_rollup(start_ns=start, period_minutes=60,
                  history=bars[:-1], current=bars[-1], include_opening_auction=False), samples)
    return {'backend': BACKEND, 'backend_info': backend_info(), 'rows': rows}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--samples', type=int, default=1000)
    parser.add_argument('--rounds', type=int, default=3)
    parser.add_argument('--worker', action='store_true', help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if not 10 <= args.samples <= 10000 or not 1 <= args.rounds <= 7:
        parser.error('samples must be 10..10000; rounds 1..7')
    if args.worker:
        print(json.dumps(worker(args.samples)))
        return 0
    if args.output is None or args.output.exists():
        parser.error('--output must name a new file')
    rounds = []
    root = Path(__file__).resolve().parents[2]
    for index in range(args.rounds):
        pair = {}
        for backend in (('python', 'cpp') if index % 2 == 0 else ('cpp', 'python')):
            run = subprocess.run([sys.executable, '-m', 'scripts.verify.benchmark_cpp_compute', '--worker',
                                  '--samples', str(args.samples)], cwd=root,
                                 env=dict(os.environ, DATA_PLATFORM_COMPUTE_BACKEND=backend),
                                 capture_output=True, text=True, check=True, timeout=600)
            pair[backend] = json.loads(run.stdout)
        rounds.append(pair)
    rows = []
    for name in rounds[0]['python']['rows']:
        matched = all(pair['python']['rows'][name]['output_sha256'] == pair['cpp']['rows'][name]['output_sha256']
                      for pair in rounds)
        python_ns = statistics.median(pair['python']['rows'][name]['median_ns'] for pair in rounds)
        cpp_ns = statistics.median(pair['cpp']['rows'][name]['median_ns'] for pair in rounds)
        rows.append(dict(case=name, payload_match=matched, python_median_ns=python_ns,
                         cpp_median_ns=cpp_ns, speedup=python_ns/cpp_ns))
    report = dict(schema='cpp-compute-benchmark.v1', synthetic=True,
                  scope='local_kernel_and_fitter_apply_not_SDK_or_network',
                  python=sys.version, platform=platform.platform(), samples=args.samples,
                  rounds=args.rounds, payload_verdict='PASS' if all(r['payload_match'] for r in rows) else 'FAIL',
                  rows=rows, raw_rounds=rounds)
    report['source_sha256'] = {name: hashlib.sha256((root/name).read_bytes()).hexdigest()
        for name in ('native/compute.cpp', 'realtime/compute/__init__.py', 'realtime/streaming/l2_fit.py',
                     'realtime/split_runtime/l2_price_grid.py', 'realtime/split_runtime/l2_quantity.py',
                     'realtime/intraday_quote_bars/rollup.py')}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open('x', encoding='utf-8') as handle:
        json.dump(report, handle, indent=2)
    print(json.dumps({k: v for k, v in report.items() if k != 'raw_rounds'}, indent=2))
    return 0 if report['payload_verdict'] == 'PASS' else 1


if __name__ == '__main__':
    raise SystemExit(main())
