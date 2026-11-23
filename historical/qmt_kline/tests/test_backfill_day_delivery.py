from pathlib import Path

from ..collection import backfill_day_collector as collector
from ..collection import backfill_day_state as day
from ..collection import backfill_flow_state as flow
from ..contracts.common import read_json
from ..delivery.backfill_day_delivery import prepare_day
from ..delivery.delivery_v2 import validate_delivery_v3
from .test_backfill_day_batch import run


def _rebind_report(root, task, change):
    name = flow.key(task) + '.json'
    record = read_json(root / 'tasks' / name)
    report_path = Path(record['report_path'])
    report = read_json(report_path)
    change(report_path, report)
    flow.save(report_path, report)
    record['report_sha256'] = flow.digest(report_path)
    flow.save(root / 'tasks' / name, record)
    collected_path = root / 'day_collected' / (task['date'] + '.json')
    collected = read_json(collected_path)
    member = next(item for item in collected['members']
                  if flow.key(item) == flow.key(task))
    member['report_sha256'] = record['report_sha256']
    flow.save(collected_path, collected)


def test_direct_day_delivery_contains_both_symbols_without_single_parquet(tmp_path):
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    root = tmp_path / 'stream'
    day.pin_window(root, plan)
    collector.collect_day(C, root, plan, tasks[0]['date'], helpers, inspector,
                          downloader, check)
    # Use the same exercised parquet backend/dependencies as production tests.
    ready, request = prepare_day(root, plan, tasks[0]['date'])
    checked = validate_delivery_v3(ready, expected_task_kind='BACKFILL')
    assert checked['run_id'] == request['run_id']
    assert read_json(ready / 'universe.json')['symbols'] == plan['symbols']
    assert len(request['descriptor']['members']) == 2
    assert not (root / 'delivery' / 'ready').exists()
    assert prepare_day(root, plan, tasks[0]['date']) == (ready, request)


def test_partial_period_day_delivery_keeps_both_symbols_and_three_adjustments(tmp_path):
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    plan['periods'] = ['1m']
    root = tmp_path / 'stream'
    day.pin_window(root, plan)
    collector.collect_day(C, root, plan, tasks[0]['date'], helpers, inspector,
                          downloader, check)
    ready, request = prepare_day(root, plan, tasks[0]['date'])
    checked = validate_delivery_v3(ready, expected_task_kind='BACKFILL')
    manifest = read_json(ready / 'manifest.json')
    assert checked['route_count'] == manifest['file_count'] == 3
    assert manifest['expected_routes'] == ['1m/none', '1m/qfq', '1m/hfq']
    assert [member['symbol'] for member in request['descriptor']['members']] == plan['symbols']


def test_day_delivery_skips_existing_verified_member(tmp_path):
    from .test_backfill_day_state import ack
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    root = tmp_path / 'stream'
    day.pin_window(root, plan)
    ack(root, plan, tasks[0])
    collector.collect_day(C, root, plan, tasks[0]['date'], helpers, inspector,
                          downloader, check)
    ready, request = prepare_day(root, plan, tasks[0]['date'])
    assert read_json(ready / 'universe.json')['symbols'] == [tasks[1]['symbol']]
    assert [m['symbol'] for m in request['descriptor']['members']] == [tasks[1]['symbol']]


def test_unsealed_interrupted_day_staging_is_preserved_then_rebuilt(tmp_path):
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    root = tmp_path / 'stream'
    day.pin_window(root, plan)
    collector.collect_day(C, root, plan, tasks[0]['date'], helpers, inspector,
                          downloader, check)
    # Obtain deterministic identity without emulating a sealed delivery.
    from ..delivery import backfill_day_delivery as module
    original = module.build_delivery_v3_from_frames
    def interrupted(**kwargs):
        staging = kwargs['delivery_root'] / 'staging' / kwargs['source_manifest']['run_id']
        staging.mkdir(parents=True)
        (staging / 'partial.data').write_text('preserve')
        raise RuntimeError('interrupted')
    module.build_delivery_v3_from_frames = interrupted
    try:
        import pytest
        with pytest.raises(RuntimeError, match='interrupted'):
            prepare_day(root, plan, tasks[0]['date'])
    finally:
        module.build_delivery_v3_from_frames = original
    ready, _ = prepare_day(root, plan, tasks[0]['date'])
    assert ready.is_dir()
    assert len(list((root / 'delivery' / 'days' / 'staging').glob('*.abandoned.*'))) == 1


def test_day_conversion_checks_priority_between_routes(tmp_path):
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    root = tmp_path / 'stream'
    day.pin_window(root, plan)
    collector.collect_day(C, root, plan, tasks[0]['date'], helpers, inspector,
                          downloader, check)
    checks = []
    prepare_day(root, plan, tasks[0]['date'], priority_check=lambda: checks.append(1))
    assert len(checks) >= 20


def test_cross_period_counter_mismatch_does_not_gate_native_source(tmp_path):
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    root = tmp_path / 'stream'
    day.pin_window(root, plan)
    collector.collect_day(C, root, plan, tasks[0]['date'], helpers, inspector,
                          downloader, check)

    def mismatch(report_path, report):
        for route in report['routes']:
            if route['route'].startswith('1m_'):
                path = report_path.parent / route['file']
                frame = __import__('pandas').read_csv(path)
                frame.loc[0, 'volume'] += 4
                frame.loc[0, 'amount'] += 21574
                frame.to_csv(path, index=False)
                route['sha256'] = flow.digest(path)

    _rebind_report(root, tasks[0], mismatch)
    source_before = Path(read_json(root / 'tasks' / (flow.key(tasks[0]) + '.json'))[
        'report_path']).parent / '1m_none.csv'
    before = source_before.read_bytes()
    _, request = prepare_day(root, plan, tasks[0]['date'])
    member = next(value for value in request['descriptor']['members']
                  if value['symbol'] == tasks[0]['symbol'])
    assert 'quality_warnings' not in member
    assert source_before.read_bytes() == before


def test_empty_qmt_route_is_covered_without_review_or_synthetic_rows(tmp_path):
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    root = tmp_path / 'stream'
    day.pin_window(root, plan)
    collector.collect_day(C, root, plan, tasks[0]['date'], helpers, inspector,
                          downloader, check)

    def empty_route(report_path, report):
        route = next(row for row in report['routes']
                     if row['route'] == '1d_hfq')
        for field in ('file', 'sha256', 'bytes', 'quality', 'activity'):
            route.pop(field, None)
        route.update(rows=0, empty=[report['symbol']], missing=[], schema=None,
                     first=None, last=None)

    _rebind_report(root, tasks[0], empty_route)
    ready, request = prepare_day(root, plan, tasks[0]['date'])
    assert [member['symbol'] for member in request['descriptor']['members']] == [
        task['symbol'] for task in tasks]
    member = request['descriptor']['members'][0]
    assert member['empty_routes'] == ['1d_hfq']
    assert member['missing_routes'] == []
    coverage = next(item for item in read_json(ready / 'manifest.json')[
        'coverage']['routes'] if item['period'] == '1d' and
        item['adjustment'] == 'hfq')
    assert coverage['empty_symbols'] == [tasks[0]['symbol']]
    assert not (root / 'reviews' / (flow.key(tasks[0]) + '.json')).exists()


def test_non_consensus_counter_mismatch_does_not_gate_native_source(tmp_path):
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    root = tmp_path / 'stream'
    day.pin_window(root, plan)
    collector.collect_day(C, root, plan, tasks[0]['date'], helpers, inspector,
                          downloader, check)

    def mismatch_one_adjustment(report_path, report):
        route = next(row for row in report['routes']
                     if row['route'] == '1m_none')
        path = report_path.parent / route['file']
        frame = __import__('pandas').read_csv(path)
        frame.loc[0, 'volume'] += 4
        frame.to_csv(path, index=False)
        route['sha256'] = flow.digest(path)

    _rebind_report(root, tasks[0], mismatch_one_adjustment)
    _, request = prepare_day(root, plan, tasks[0]['date'])
    assert [member['symbol'] for member in request['descriptor']['members']] == [
        task['symbol'] for task in tasks]
    assert not (root / 'reviews' / (flow.key(tasks[0]) + '.json')).exists()


def test_suspicious_opening_shape_does_not_gate_native_source(tmp_path):
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    root = tmp_path / 'stream'
    day.pin_window(root, plan)
    collector.collect_day(C, root, plan, tasks[0]['date'], helpers, inspector,
                          downloader, check)

    def zero_volume_route(report_path, report):
        route = next(row for row in report['routes']
                     if row['route'] == '1m_none')
        path = report_path.parent / route['file']
        frame = __import__('pandas').read_csv(path)
        frame.loc[:, 'volume'] = 0
        frame.loc[:, 'amount'] = 0
        frame.to_csv(path, index=False)
        route['sha256'] = flow.digest(path)

    _rebind_report(root, tasks[0], zero_volume_route)
    _, request = prepare_day(root, plan, tasks[0]['date'])
    assert [member['symbol'] for member in request['descriptor']['members']] == [
        task['symbol'] for task in tasks]


def test_fully_empty_qmt_day_builds_zero_row_coverage(tmp_path):
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    root = tmp_path / 'stream'
    day.pin_window(root, plan)
    collector.collect_day(C, root, plan, tasks[0]['date'], helpers, inspector,
                          downloader, check)

    def empty_all(report_path, report):
        for route in report['routes']:
            for field in ('file', 'sha256', 'bytes', 'quality', 'activity'):
                route.pop(field, None)
            route.update(rows=0, empty=[report['symbol']], missing=[],
                         schema=None, first=None, last=None)

    for task in tasks:
        _rebind_report(root, task, empty_all)
    ready, request = prepare_day(root, plan, tasks[0]['date'])
    manifest = read_json(ready / 'manifest.json')
    assert manifest['row_count'] == 0
    assert len(request['descriptor']['members']) == len(tasks)
    assert all(route['empty_symbols'] == [task['symbol'] for task in tasks]
               for route in manifest['coverage']['routes'])


def test_missing_member_file_is_isolated_without_hiding_plan_errors(tmp_path):
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    root = tmp_path / 'stream'
    day.pin_window(root, plan)
    collector.collect_day(C, root, plan, tasks[0]['date'], helpers, inspector,
                          downloader, check)
    record = read_json(root / 'tasks' / (flow.key(tasks[0]) + '.json'))
    report_path = Path(record['report_path'])
    report = read_json(report_path)
    (report_path.parent / report['routes'][0]['file']).unlink()

    _, request = prepare_day(root, plan, tasks[0]['date'])
    assert [member['symbol'] for member in request['descriptor']['members']] == [
        tasks[1]['symbol']]
    review = read_json(root / 'reviews' / (flow.key(tasks[0]) + '.json'))
    assert review['reason'] == 'day member source integrity requires review'

    collected = read_json(root / 'day_collected' / (tasks[0]['date'] + '.json'))
    collected['plan_sha256'] = 'f' * 64
    flow.save(root / 'day_collected' / (tasks[0]['date'] + '.json'), collected)
    with __import__('pytest').raises(ValueError, match='day collected evidence'):
        prepare_day(root, plan, tasks[0]['date'])
