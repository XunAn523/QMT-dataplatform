"""Offline P1/P2 audit. Exit 2 means checks completed with unresolved findings.

No provider connection, database access, deployment or business-algorithm changes.
"""
import argparse
from collections import Counter
from contextlib import ExitStack
from dataclasses import asdict, replace
from datetime import date, datetime, timedelta
from decimal import Decimal
import gc
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import statistics
import subprocess
import sys
from time import perf_counter_ns
from unittest.mock import patch
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]


def factor_checks():
    import polars as pl
    from quant.factor_platform import compute
    days = [date(2026, 1, 1)+timedelta(days=i) for i in range(200)
            if (date(2026, 1, 1)+timedelta(days=i)).weekday() < 5]
    rows = []
    for symbol, scale in [('A', 10), ('B', 1000)]:
        for i, day in enumerate(days):
            rows.append(dict(symbol=symbol, date=day,
                close=scale*math.exp(0.001*i+0.025*math.sin(i*0.7)+0.013*math.cos(i*0.3)),
                volume=float(scale*100+i*17), amount=float(scale*10000+i*101),
                turnover=0.01+(i % 7)*0.002))
    bars = pl.DataFrame(rows)
    independent = [('compute_momentum', 20), ('compute_volatility', 20),
        ('compute_turnover_vol', 20), ('compute_illiquidity', 20),
        ('compute_max_drawdown', 60), ('compute_skewness', 60),
        ('compute_kurtosis', 60), ('compute_rsi', 14),
        ('compute_avg_turnover', 20), ('compute_avg_volume', 20)]
    matrix = []
    for name, window in independent:
        function = getattr(compute, name)
        combined = function(bars, window)
        separate = pl.concat([function(bars.filter(pl.col('symbol') == symbol), window)
                              for symbol in ('A', 'B')])
        def values(frame):
            return {(r['symbol'], str(r['date'])): r['factor_value'] for r in frame.to_dicts()}
        actual, expected = values(combined), values(separate)
        extra, missing = sorted(actual.keys()-expected.keys()), sorted(expected.keys()-actual.keys())
        different = [key for key in actual.keys() & expected.keys()
                     if not (math.isnan(actual[key]) and math.isnan(expected[key]))
                     and not math.isclose(actual[key], expected[key], rel_tol=1e-10, abs_tol=1e-10)]
        matrix.append(dict(function=name, window=window, status='CONFIRMED' if extra or missing or different else 'PASS',
                           extra_rows=len(extra), missing_rows=len(missing), differing_rows=len(different),
                           first_extra=extra[:1], first_difference=different[:1]))
    single = bars.filter(pl.col('symbol') == 'A')
    beta = compute.compute_beta(single, 20)
    alpha = compute.compute_alpha(single, 20)
    beta_values = beta['factor_value'].to_list()
    alpha_values = alpha['factor_value'].to_list()
    # With one stock the documented equal-weight market is that stock itself:
    # covariance/variance = 1 and Jensen alpha = 0 wherever variance is nonzero.
    beta_bad = sum(not math.isclose(v, 1., rel_tol=1e-10, abs_tol=1e-10) for v in beta_values)
    alpha_bad = sum(not math.isclose(v, 0., rel_tol=1e-10, abs_tol=1e-10) for v in alpha_values)
    class Client:
        def get_bars(self, symbols, start, end, interval):
            self.request = dict(start=str(start), end=str(end), interval=interval)
            calendar = [start+timedelta(days=i) for i in range((end-start).days+1)
                        if (start+timedelta(days=i)).weekday() < 5]
            self.observations = len(calendar)
            return pl.DataFrame(dict(symbol=['A']*len(calendar), date=calendar,
                                     close=[100.+i for i in range(len(calendar))]))
    lookback = []
    for window in (20, 60, 120):
        client = Client()
        result = compute.compute_all_factors(client, ['A'], date(2026, 11, 26), date(2026, 11, 26),
                                             [f'momentum_{window}d'])
        lookback.append(dict(window=window, needed_observations=window+1, fetched_observations=client.observations,
                             output_rows=result.height, request=client.request,
                             status='CONFIRMED' if client.observations < window+1 else 'PASS'))
    # Check documented neutral value and the formula's pure-gain/loss limits.
    rsi_limits = []
    for trend, prices, expected in [('flat', [10.]*single.height, 50.),
            ('rising', [100.+i for i in range(single.height)], 100.),
            ('falling', [1000.-i for i in range(single.height)], 0.)]:
        frame = single.with_columns(pl.Series('close', prices))
        actual = compute.compute_rsi(frame, 14)['factor_value'].to_list()
        rsi_limits.append(dict(trend=trend, expected=expected, actual_values=sorted(set(actual)),
                              status='CONFIRMED' if any(v != expected for v in actual) else 'PASS'))
    return dict(symbol_boundary=matrix, single_stock_beta=dict(expected=1., rows=len(beta_values),
        differing_rows=beta_bad, last_value=beta_values[-1], status='CONFIRMED' if beta_bad else 'PASS'),
        single_stock_alpha=dict(expected=0., rows=len(alpha_values), differing_rows=alpha_bad,
        last_value=alpha_values[-1], status='CONFIRMED' if alpha_bad else 'PASS'),
        rsi_limits=rsi_limits, lookback=lookback)


def minute(index):
    from realtime.intraday_quote_bars.rollup import MinuteBar, MINUTE_NS
    start = int(datetime(2026, 11, 26, 13, 0, tzinfo=ZoneInfo('Asia/Shanghai')).timestamp())*10**9
    return MinuteBar('600900.SH', '2026-11-26', start+index*MINUTE_NS, 1,
                     Decimal('10'), Decimal('10.2'), Decimal('9.9'), Decimal('10.1'),
                     Decimal('10'), Decimal('100'), 'COMPLETE', False, 1, 'fixture-units')


def l1_checks():
    from realtime.intraday_quote_bars import rollup, emit_coordinator, l1_committed_history
    from realtime.split_runtime.l1_history import CachedCommittedHistory
    class Backend:
        def read_versions(self, *args):
            raise AssertionError('warm-cache check must never access a database')
    class Gate:
        def reserve(self, **kwargs): return True
    history = CachedCommittedHistory(Backend(), session_id='offline-check')
    try:
        for i in range(1, 60):
            history.confirm(minute(i), session_id='offline-check', written_at=1)
        with patch.object(rollup, '_validate_bar', wraps=rollup._validate_bar) as validation, \
             patch.object(l1_committed_history, 'build_rollup', wraps=rollup.build_rollup) as history_reduce, \
             patch.object(emit_coordinator, 'build_rollup', wraps=rollup.build_rollup) as emit_reduce:
            result = emit_coordinator.emit_minute(current=minute(60), periods=(5, 15, 30, 60),
                gate=Gate(), history=history, send=lambda *args: True, persist=lambda *args: True)
            validated = Counter(call.args[0].label_ns for call in validation.call_args_list)
            evidence = dict(result=asdict(result), history_rollups=history_reduce.call_count,
                emission_rollups=emit_reduce.call_count, bar_validation_calls=validation.call_count,
                distinct_minute_labels=len(validated), maximum_checks_of_one_minute=max(validated.values()),
                cache_metrics=history.metrics())
        assert result.sent == ('1m', '5m', '15m', '30m', '60m') and not result.errors
        assert evidence['cache_metrics']['fetch_completed'] == 0
        duplicate = evidence['history_rollups']+evidence['emission_rollups'] > 4
        return dict(status='CONFIRMED' if duplicate else 'PASS', **evidence)
    finally:
        history.close()


def latency(values):
    ordered = sorted(values)
    return dict(p50_ns=statistics.median(ordered), p95_ns=ordered[math.ceil(len(ordered)*.95)-1],
                p99_ns=ordered[math.ceil(len(ordered)*.99)-1], max_ns=max(ordered),
                ge_1ms=sum(v >= 1_000_000 for v in ordered), samples=len(ordered))


def identity_checks():
    from realtime.runtime import book_partition_worker
    from realtime.runtime.book_partition import RouteTable, Packet
    from realtime.streaming import l2_fit
    from scripts.verify.benchmark_l2_algorithms import inputs
    payload = json.dumps(dict(operation='snapshot', event_time_ns=10000,
        bids=[dict(price=10., quantity=100.)], asks=[dict(price=11., quantity=100.)])).encode()
    raw = replace(next(inputs(10, 'snapshot', 1)), raw_payload=payload, l2_book_event=None)
    routes = RouteTable(1, {raw.symbol:0}, partitions=1)
    worker = book_partition_worker.PartitionWorker(routes, partition=0, replica='r1')
    packet = Packet.from_fact(raw, route=routes.sha256, partition=0, dispatch_sequence=1, e0=1)
    with patch.object(book_partition_worker, 'raw_fact_event_id', wraps=book_partition_worker.raw_fact_event_id) as worker_id, \
         patch.object(l2_fit, 'raw_fact_event_id', wraps=l2_fit.raw_fact_event_id) as fit_id:
        publications = worker.process(packet)
    assert len(publications) == 1
    same = publications[0].key == publications[0].envelope()['payload']['trigger_event_id']
    return dict(path='PartitionWorker (separate from split-runtime L2Lane)',
                worker_id_calls=worker_id.call_count, fitter_id_calls=fit_id.call_count,
                computed_ids_equal=same, status='CONFIRMED' if worker_id.call_count and fit_id.call_count and same else 'PASS')


def l2_worker(samples, rounds):
    from realtime.compute import backend_info
    from realtime import compute
    from realtime.split_runtime import l2_quantity, l2_price_grid
    from realtime.streaming import l2_fit
    from realtime.split_runtime.l2_book_policy import L2BookPolicy
    from realtime.split_runtime.safe_l2_fitter import SafeL2Fitter
    from scripts.verify.benchmark_l2_algorithms import inputs
    document = json.loads((ROOT/'deploy/realtime/linux/l2-book-policy.user-approved-20261107.example.json').read_text())
    policy = L2BookPolicy.from_document(document, tuple(document['symbols']))
    cases = []
    for depth in (10, 16, 64, 1000):
        def fitter():
            return SafeL2Fitter(policy=policy, max_depth=10, checkpoint_writes_enabled=False)
        # Instrument only this separate one-event probe, never timed iterations.
        calls = Counter()
        extension = compute._extension
        class Spy:
            def __getattr__(self, name):
                function = getattr(extension, name)
                if not callable(function): return function
                def invoke(*args, **kwargs):
                    calls[name] += 1
                    return function(*args, **kwargs)
                return invoke
        with ExitStack() as stack:
            if extension is not None:
                proxy = Spy()
                for module in (compute, l2_quantity, l2_price_grid, l2_fit):
                    stack.enter_context(patch.object(module, '_extension', proxy))
            fitter().apply(next(inputs(depth, 'snapshot', 1)))
        facts = list(inputs(depth, 'snapshot', samples+30))
        measured = []
        for _ in range(rounds):
            owner, digest, times = fitter(), hashlib.sha256(), []
            enabled = gc.isenabled()
            gc.disable()
            try:
                for index, fact in enumerate(facts):
                    start = perf_counter_ns()
                    output = owner.apply(fact)
                    elapsed = perf_counter_ns()-start
                    if index >= 30:
                        times.append(elapsed)
                        digest.update(json.dumps(output, sort_keys=True, separators=(',', ':'), allow_nan=False).encode())
            finally:
                if enabled: gc.enable()
            measured.append(dict(latency=latency(times), output_sha256=digest.hexdigest()))
        cases.append(dict(depth_per_side=depth, native_calls_per_snapshot=dict(calls), rounds=measured))
    return dict(backend=backend_info(), policy_schema=policy.schema, policy_sha256=policy.sha256,
                price_grid_configured=bool(policy.price_ticks),
                quantity_scale=policy.quantity_scale_for('l2_quote'), working_increments=policy.working_increment,
                cases=cases, synthetic=True, quote_processing_only=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--samples', type=int, default=200)
    parser.add_argument('--rounds', type=int, default=3)
    parser.add_argument('--realtime-only', action='store_true')
    parser.add_argument('--worker', action='store_true', help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if not 50 <= args.samples <= 1000 or not 1 <= args.rounds <= 5:
        parser.error('samples: 50..1000; rounds: 1..5')
    if args.worker:
        print(json.dumps(l2_worker(args.samples, args.rounds)))
        return 0
    if args.output is None or args.output.exists():
        parser.error('--output must name a new file')
    report = dict(schema='optimization-priority-check.v1', scope='OFFLINE_READ_ONLY_BUSINESS_ALGORITHMS',
                  platform=platform.platform(), samples=args.samples, rounds=args.rounds,
                  p1=None if args.realtime_only else factor_checks(), p2_l1=l1_checks(),
                  p2_identity=identity_checks())
    backends = {}
    for backend in ('python', 'cpp'):
        process = subprocess.run([sys.executable, '-m', 'scripts.verify.check_optimization_priorities', '--worker',
            '--samples', str(args.samples), '--rounds', str(args.rounds)], cwd=ROOT,
            env=dict(os.environ, DATA_PLATFORM_COMPUTE_BACKEND=backend), capture_output=True,
            text=True, check=True, timeout=240)
        backends[backend] = json.loads(process.stdout)
    comparisons = []
    assert len(backends['python']['cases']) == len(backends['cpp']['cases'])
    for python_case, cpp_case in zip(backends['python']['cases'], backends['cpp']['cases']):
        assert python_case['depth_per_side'] == cpp_case['depth_per_side']
        same = all(p['output_sha256'] == c['output_sha256'] for p,c in zip(python_case['rounds'], cpp_case['rounds']))
        assert same, 'v2 backend output mismatch'
        comparisons.append(dict(depth_per_side=cpp_case['depth_per_side'], payload_match=same,
            python_p50_ns=statistics.median(r['latency']['p50_ns'] for r in python_case['rounds']),
            cpp_p50_ns=statistics.median(r['latency']['p50_ns'] for r in cpp_case['rounds']),
            native_calls_per_snapshot=cpp_case['native_calls_per_snapshot']))
    report['p2_l2'] = dict(comparisons=comparisons, raw_backends=backends,
        interpretation='v2/no-grid fixture from repository example; not a live deployment measurement')
    p1_findings = report['p1'] is not None and (
        any(row['status'] == 'CONFIRMED' for row in report['p1']['symbol_boundary']+report['p1']['lookback']) or
        any(report['p1'][key]['status'] == 'CONFIRMED' for key in ('single_stock_beta','single_stock_alpha')) or
        any(row['status'] == 'CONFIRMED' for row in report['p1']['rsi_limits']))
    report['overall'] = 'ACTION_REQUIRED' if (p1_findings or report['p2_l1']['status'] == 'CONFIRMED'
        or report['p2_identity']['status'] == 'CONFIRMED') else 'NO_CONFIRMED_FINDINGS'
    tracked = ['quant/factor_platform/compute.py','realtime/intraday_quote_bars/rollup.py',
        'realtime/intraday_quote_bars/l1_committed_history.py','realtime/intraday_quote_bars/emit_coordinator.py',
        'realtime/split_runtime/l1_history.py','realtime/split_runtime/l2_quantity.py',
        'realtime/split_runtime/l2_price_grid.py','native/compute.cpp',
        'deploy/realtime/linux/l2-book-policy.user-approved-20261107.example.json',
        'scripts/verify/check_optimization_priorities.py']
    report['source_sha256'] = {name: hashlib.sha256((ROOT/name).read_bytes()).hexdigest() for name in tracked}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open('x', encoding='utf-8', newline='\n') as stream:
        json.dump(report, stream, default=str, indent=2)
        stream.write('\n')
    print(json.dumps({k:v for k,v in report.items() if k not in ('p1','p2_l2','source_sha256')}, default=str, indent=2))
    return 2 if report['overall'] == 'ACTION_REQUIRED' else 0


if __name__ == '__main__':
    raise SystemExit(main())
