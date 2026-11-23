import ast
from datetime import datetime
import os
from pathlib import Path
import time
from types import SimpleNamespace

import pytest

from ..collection import backfill_flow_state as flow
from ..collection import stream_backfill_collector as collector
from ..delivery import stream_backfill_pipeline as stream
from .test_backfill_pipeline import setup, LocalSftp
from .test_backfill_current_state_adapter import ScopedFake
from ..importer.linux_backfill_import_cli import run_one


def plan():
    return {'contract': flow.CONTRACT, 'task_id': 'test_stream',
            'start_date': '20240307', 'end_date': '20260904',
            'symbols': ['600584.SH'], 'listed_dates': {'600584.SH': '20260828'},
            'calendars': {'SH': ['20240307', '20260828', '20260904']},
            'tasks': [{'date': d, 'symbol': '600584.SH'} for d in ('20260828', '20260904')]}


def seal(root):
    flow.save(root / 'plan.json', plan())
    flow.save(root / 'plan.json.seal', {'sha256': flow.digest(root / 'plan.json')})


class Sftp(LocalSftp):
    def posix_rename(self, old, new):
        os.replace(old, new)


def test_stream_imports_before_collection_finishes_and_ack_cleanup_resumes(tmp_path, monkeypatch):
    _, env = setup(tmp_path)
    root = tmp_path / 'stream'
    root.mkdir()
    seal(root)
    source = root / 'source' / 'probe'
    source.parent.mkdir()
    (tmp_path / 'probe').rename(source)
    task = plan()['tasks'][0]
    record = dict(task, status='COLLECTED', report_path=str(source / 'report.json'),
                  report_sha256=flow.digest(source / 'report.json'))
    flow.save(root / 'tasks' / (flow.key(task) + '.json'), record)
    remote = tmp_path / 'remote'
    remote_name = str(remote).replace('\\', '/')
    result = stream.windows_cycle(root, Sftp(), remote_name, None)
    assert result['status'] == 'WAITING_FOR_ACK'
    assert not (root / 'tasks' / (flow.key(plan()['tasks'][1]) + '.json')).exists()
    fake = ScopedFake()

    def importer(*args, **kwargs):
        kwargs['transport_factory'] = lambda _: fake
        kwargs['health'] = lambda *_: None
        kwargs['cleanup_intermediates'] = False  # Fake transport does not implement DROP.
        return run_one(*args, **kwargs)

    assert stream.linux_cycle(remote, root / 'plan.json', env, importer)['status'] == 'ACK_PUBLISHED'
    replacements = fake.replace_count
    assert stream.linux_cycle(remote, root / 'plan.json', env, importer)['status'] == 'WAITING_FOR_DELIVERY'
    assert fake.replace_count == replacements
    original = Path.unlink
    failed = [False]

    def interrupt(path, *args, **kwargs):
        if path.suffix == '.csv' and not failed[0]:
            failed[0] = True
            raise OSError('cleanup interruption')
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, 'unlink', interrupt)
    with pytest.raises(OSError, match='cleanup interruption'):
        stream.windows_cycle(root, Sftp(), remote_name, None)
    assert flow.confirmed(root, plan(), task, record)
    monkeypatch.setattr(Path, 'unlink', original)
    assert stream.windows_cycle(root, Sftp(), remote_name, None)['status'] == 'CLEANED'
    assert not list(source.glob('*.csv'))
    assert not list((root / 'delivery').rglob('*.parquet'))
    # Crash after CLEANED was persisted but before the reservation was removed.
    pending_path = root / 'pending' / (flow.key(task) + '.json')
    flow.save(pending_path, task)
    assert stream.windows_cycle(root, Sftp(), remote_name, None)['status'] == 'WAITING_FOR_COLLECTOR'
    assert not pending_path.exists()
    assert source.joinpath('report.json').is_file()
    # A restart skips cleaned first task, then respects manual STOP before task 2.
    flow.save(root / 'STOP', {})
    probe = SimpleNamespace(CACHE_PATH=str(root))
    result = collector.collect(None, probe, str(root), None,
                               sleep=lambda _: pytest.fail('manual STOP must return'))
    assert result['completed_count'] == 1 and result['reason'] == 'MANUAL_STOP'
    # A fixed-prefix acceptance restart cannot proceed to task 2, even after ACK.
    for _ in range(2):
        result = collector.collect(None, probe, str(root), None, max_tasks=1,
                                   sleep=lambda _: pytest.fail('confirmed prefix must return'))
        assert result['status'] == 'COLLECTION_LIMIT_REACHED'
        assert result['selected_task_count'] == 1
        assert not (root / 'tasks' / (flow.key(plan()['tasks'][1]) + '.json')).exists()


@pytest.mark.parametrize('limit', [0, -1, True, '1'])
def test_collector_rejects_invalid_acceptance_limit(tmp_path, limit):
    seal(tmp_path)
    with pytest.raises(ValueError, match='max_tasks'):
        collector.collect(None, SimpleNamespace(), str(tmp_path), None, max_tasks=limit)


def test_collector_refuses_preexisting_work_outside_acceptance_prefix(tmp_path):
    seal(tmp_path)
    task = plan()['tasks'][1]
    flow.save(tmp_path / 'pending' / (flow.key(task) + '.json'), task)
    with pytest.raises(ValueError, match='exceeds acceptance'):
        collector.collect(None, SimpleNamespace(), str(tmp_path), None, max_tasks=1)


def test_fresh_acceptance_collects_one_task_and_waits_for_ack(tmp_path, monkeypatch):
    from ..collection import holdings_backfill_collector as holdings
    seal(tmp_path)
    output = tmp_path / 'source' / 'first'
    flow.save(output / 'report.json', {})
    calls, waits = [], []
    probe = SimpleNamespace(CACHE_PATH=str(tmp_path))
    def run_probe(context):
        calls.append((probe.TARGET_DATE, probe.SYMBOL))
        return str(output)
    probe.run_probe = run_probe
    monkeypatch.setattr(collector, 'observe_calendar', lambda *args: None)
    monkeypatch.setattr(flow, 'admission', lambda *args, **kwargs: None)
    monkeypatch.setattr(holdings, 'classify', lambda *args: 'COLLECTED')
    monkeypatch.setattr(flow, 'confirmed', lambda *args: bool(waits))
    result = collector.collect(None, probe, str(tmp_path), None,
                               max_tasks=1, sleep=lambda seconds: waits.append(seconds))
    assert calls == [('20260828', '600584.SH')]
    assert waits == [10]
    assert result['status'] == 'COLLECTION_LIMIT_REACHED'
    assert not (tmp_path / 'tasks' / '20260904_600584.SH.json').exists()


def test_admission_stale_backlog_disk_and_manual_stop(tmp_path, monkeypatch):
    seal(tmp_path)
    assert flow.admission(str(tmp_path), plan(), str(tmp_path)) == 'COORDINATION_UNAVAILABLE'
    permit = {'contract': flow.CONTRACT, 'task_id': plan()['task_id'],
              'plan_sha256': flow.canonical(plan()), 'allowed': True, 'updated_epoch': time.time()}
    flow.save(tmp_path / 'permit.json', permit)
    assert flow.admission(str(tmp_path), plan(), str(tmp_path), min_free_bytes=0) is None
    task = plan()['tasks'][0]
    flow.save(tmp_path / 'tasks' / (flow.key(task) + '.json'), dict(task, report_sha256='a'*64))
    assert flow.admission(str(tmp_path), plan(), str(tmp_path), max_batches=1, min_free_bytes=0) == 'BACKLOG_BATCHES'
    assert flow.admission(str(tmp_path), plan(), str(tmp_path), min_free_bytes=10**30) == 'DISK_LOW'
    flow.save(tmp_path / 'permit.json', dict(permit, updated_epoch=0))
    assert flow.admission(str(tmp_path), plan(), str(tmp_path), min_free_bytes=0) == 'COORDINATION_STALE'
    flow.save(tmp_path / 'STOP', {})
    assert flow.admission(str(tmp_path), plan(), str(tmp_path)) == 'MANUAL_STOP'


def test_ack_invalid_or_wrong_task_refused():
    expected = flow.identity(plan(), plan()['tasks'][0], 'a'*64)
    payload = dict(expected, status='BACKFILL_VERIFIED', run_id='backfill_20260828_'+'a'*16,
                   manifest_sha256='b'*64, receipt_sha256='c'*64)
    ack = {'payload': payload, 'sha256': flow.canonical(payload)}
    flow.validate_ack(ack, expected)
    with pytest.raises(ValueError, match='identity'):
        flow.validate_ack(ack, dict(expected, symbol='600000.SH'))
    payload['manifest_sha256'] = 'd'*64
    with pytest.raises(ValueError, match='checksum'):
        flow.validate_ack(ack, expected)


def test_daily_protection_requires_today_ack_and_valid_calendar(tmp_path):
    queue, calendar = tmp_path/'queue.json', tmp_path/'calendar.json'
    flow.save(queue, {'runs': {}})
    flow.save(calendar, {'coverage_start': '20260901', 'coverage_end': '20260930',
                         'trade_dates': ['20260910']})
    assert stream.daily_permission(queue, calendar, tmp_path, datetime(2026,9,10,15,14)) is None
    assert stream.daily_permission(queue, calendar, tmp_path, datetime(2026,9,10,15,15)) == 'DAILY_PROTECTED_WINDOW'
    assert stream.daily_permission(queue, calendar, tmp_path, datetime(2026,10,1)) == 'CALENDAR_STALE'
    flow.save(queue, {'runs': {'x': {'status': 'SFTP_PUBLISHED'}}})
    assert stream.daily_permission(queue, calendar, tmp_path, datetime(2026,9,10,10)) == 'DAILY_PENDING'


def test_linux_reports_fresh_windows_blocker_instead_of_first_plan_task(tmp_path):
    approved = tmp_path / 'approved'
    seal(approved)
    remote = tmp_path / 'remote'
    flow.save(remote / 'plan.json', plan())
    flow.save(remote / 'permit.json', {
        'contract': flow.CONTRACT, 'task_id': plan()['task_id'],
        'plan_sha256': flow.canonical(plan()), 'allowed': True,
        'reason': None, 'updated_epoch': time.time()})
    windows = {'side': 'windows', 'status': 'DAY_PIPELINE_RUNNING',
               'review': {'task': '20260828_600999.SH', 'reason': 'isolated'},
               'updated_epoch': time.time()}
    flow.save(remote / 'windows_status.json', windows)
    result = stream.linux_cycle(remote, approved / 'plan.json', {})
    assert result['status'] == 'WAITING_FOR_WINDOWS'
    assert result['windows'] == windows


def test_linux_day_mode_does_not_count_future_members_as_reviews(tmp_path):
    approved = tmp_path / 'approved'
    seal(approved)
    remote = tmp_path / 'remote'
    flow.save(remote / 'plan.json', plan())
    flow.save(remote / 'day_mode.json', {
        'runtime': flow.DAY_RUNTIME_VERSION, 'plan_sha256': flow.canonical(plan())})
    progress = stream.StreamProgress(remote, plan(), 'linux')

    result = stream.linux_cycle(remote, approved / 'plan.json', {}, progress=progress)

    assert result == {'status': 'WAITING_FOR_DAY_REQUEST', 'completed_day_requests': 0}
    assert progress.review_count == 0
    assert not progress.deferred


def test_linux_day_mode_dispatches_committed_day_request(tmp_path, monkeypatch):
    from ..delivery import stream_day_runtime as day_runtime
    approved = tmp_path / 'approved'
    seal(approved)
    remote = tmp_path / 'remote'
    p = plan()
    flow.save(remote / 'plan.json', p)
    flow.save(remote / 'day_mode.json', {
        'runtime': flow.DAY_RUNTIME_VERSION, 'plan_sha256': flow.canonical(p)})
    member = dict(p['tasks'][0], report_sha256='a' * 64,
                  collection_completed_at='2026-09-12T15:00:00+08:00',
                  quality_warnings=[], empty_routes=[], missing_routes=[])
    descriptor = {'contract': 'backfill_day_delivery_v1',
                  'date': member['date'], 'members': [member]}
    source_sha = flow.canonical(descriptor)
    request = {'contract': 'backfill_day_request_v1', 'task_id': p['task_id'],
               'plan_sha256': flow.canonical(p), 'date': member['date'],
               'source_sha256': source_sha,
               'run_id': 'backfill_' + member['date'] + '_' + source_sha[:16],
               'manifest_sha256': 'b' * 64, 'descriptor': descriptor}
    flow.save(remote / 'day_requests' / (member['date'] + '.json'), request)
    flow.save(remote / 'day_members' / (flow.key(member) + '.json'), request)
    calls = []
    monkeypatch.setattr(day_runtime, 'publish_day', lambda *args, **kwargs:
                        calls.append((args, kwargs)) or {'status': 'DAY_ACKS_PUBLISHED'})

    result = stream.linux_cycle(remote, approved / 'plan.json', {},
                                progress=stream.StreamProgress(remote, p, 'linux'))

    assert result == {'status': 'DAY_ACKS_PUBLISHED'}
    assert len(calls) == 1


def test_qmt_modules_ascii_python36():
    from ..collection import backfill_group_state
    for module in (flow, collector, backfill_group_state):
        ast.parse(Path(module.__file__).read_bytes().decode('ascii'), feature_version=(3,6))


def test_cleanup_refuses_path_escape(tmp_path):
    with pytest.raises(ValueError, match='outside'):
        stream.safe_file(tmp_path / 'outside.csv', tmp_path / 'source')


def test_backlog_bytes_include_unfinished_source(tmp_path):
    permit = {'contract': flow.CONTRACT, 'task_id': plan()['task_id'],
              'plan_sha256': flow.canonical(plan()), 'allowed': True, 'updated_epoch': time.time()}
    flow.save(tmp_path / 'permit.json', permit)
    orphan = tmp_path / 'source' / 'interrupted' / '1m.csv'
    orphan.parent.mkdir(parents=True)
    orphan.write_bytes(b'x' * 100)
    assert flow.admission(str(tmp_path), plan(), str(tmp_path), max_bytes=99, min_free_bytes=0) == 'BACKLOG_BYTES'


def test_plan_rejects_outside_tasks_and_listing_dates():
    value = plan()
    value['tasks'].append({'date': '20260905', 'symbol': '600584.SH'})
    with pytest.raises(ValueError, match='coverage'):
        flow.validate_plan(value)


def test_cache_inventory_never_deletes_and_detects_overlap(tmp_path):
    from ..operations.backfill_cache_inventory import inventory
    path = tmp_path / 'cache.bin'
    path.write_bytes(b'unchanged')
    result = inventory(tmp_path, tmp_path)
    assert result['paths_overlap'] and not result['automatic_deletion_enabled']
    assert result['bytes'] == 9 and path.read_bytes() == b'unchanged'


@pytest.mark.parametrize('status', ['INVENTORY_READY', 'INVENTORY_REQUIRES_REVIEW'])
def test_prepare_plan_excludes_completed_and_uses_listing_calendar(status):
    from ..collection.prepare_stream_plan import prepare
    inventory = {'status': status, 'completed_symbols': ['688525.SH'],
                 'unresolved_metadata': ([{'symbol': '301686.SZ', 'status': 'REQUIRES_REVIEW'}]
                                         if status == 'INVENTORY_REQUIRES_REVIEW' else []),
                 'phases': {'star': [{'symbol': '688001.SH', 'listed_date': '20260828'}]}}
    context = SimpleNamespace(get_trading_dates=lambda *args: ['20240307','20260828','20260904'])
    helpers = SimpleNamespace(_validate_calendar_api_dates=lambda raw, *args: raw)
    result = prepare(context, inventory, 'star_test', 'star', helpers,
                     completed_after_inventory=())
    assert result['tasks'] == [{'date': d, 'symbol': '688001.SH'} for d in ('20260828','20260904')]


def test_prepare_plan_excludes_holdings_completed_after_frozen_inventory():
    from ..collection.prepare_stream_plan import prepare
    inventory = {
        'status': 'INVENTORY_READY',
        'completed_symbols': ['688525.SH'],
        'missing_completed_symbols': [],
        'unresolved_metadata': [],
        'after_range': [],
        'phases': {
            'remaining': [
                {'symbol': '600000.SH', 'listed_date': '20200101'},
                {'symbol': '920029.BJ', 'listed_date': '20240408'},
                {'symbol': '920060.BJ', 'listed_date': '20240819'},
            ],
        },
    }
    context = SimpleNamespace(get_trading_dates=lambda *args: ['20240307', '20260904'])
    helpers = SimpleNamespace(_validate_calendar_api_dates=lambda raw, *args: raw)

    result = prepare(context, inventory, 'remaining_test', 'remaining', helpers)

    assert result['symbols'] == ['600000.SH']
    assert result['tasks'] == [
        {'date': '20240307', 'symbol': '600000.SH'},
        {'date': '20260904', 'symbol': '600000.SH'},
    ]


def test_prepare_plan_can_isolate_beijing_market():
    from ..collection.prepare_stream_plan import prepare
    inventory = {
        'status': 'INVENTORY_READY',
        'completed_symbols': [], 'missing_completed_symbols': [],
        'unresolved_metadata': [], 'after_range': [],
        'phases': {'remaining': [
            {'symbol': '600000.SH', 'listed_date': '20200101'},
            {'symbol': '301001.SZ', 'listed_date': '20200101'},
            {'symbol': '920001.BJ', 'listed_date': '20240308'}]},
    }
    context = SimpleNamespace(get_trading_dates=lambda *args: [
        '20240307', '20240308', '20260904'])
    helpers = SimpleNamespace(_validate_calendar_api_dates=lambda raw, *args: raw)

    result = prepare(context, inventory, 'bj_test', 'remaining', helpers,
                     completed_after_inventory=(), markets=('BJ',))

    assert result['symbols'] == ['920001.BJ']
    assert set(result['calendars']) == {'BJ'}
    assert result['tasks'] == [
        {'date': '20240308', 'symbol': '920001.BJ'},
        {'date': '20260904', 'symbol': '920001.BJ'},
    ]


def test_prepare_plan_refuses_unproven_post_inventory_completion():
    from ..collection.prepare_stream_plan import prepare
    inventory = {'status': 'INVENTORY_READY', 'completed_symbols': [],
                 'missing_completed_symbols': [], 'unresolved_metadata': [],
                 'after_range': [], 'phases': {'remaining': [
                     {'symbol': '600000.SH', 'listed_date': '20200101'}]}}
    context = SimpleNamespace(get_trading_dates=lambda *args: ['20240307', '20260904'])
    helpers = SimpleNamespace(_validate_calendar_api_dates=lambda raw, *args: raw)

    with pytest.raises(ValueError, match='post-inventory completed symbols missing'):
        prepare(context, inventory, 'remaining_test', 'remaining', helpers)


def test_linux_stream_deferred_by_stale_permit_before_write(tmp_path):
    ready, env = setup(tmp_path)
    fake = ScopedFake()
    from ..importer.backfill_current_state_adapter import BackfillScope, DailyWorkPending
    def expired():
        raise DailyWorkPending('COORDINATION_STALE')
    result = run_one(ready, BackfillScope('20260828', ('600584.SH',)), env,
                     execute=True, receipt_root=tmp_path/'receipts', frozen_plan=plan(),
                     priority_check=expired, transport_factory=lambda _: fake, health=lambda *_:None)
    assert result['status'] == 'WAITING_FOR_DAILY'
    assert not fake.ledger and not fake.raw_rows


def test_fresh_backfill_reuses_exact_execution_evidence_for_audit(tmp_path, monkeypatch):
    ready, env = setup(tmp_path)
    fake = ScopedFake()
    from ..importer.backfill_current_state_adapter import (
        BackfillCurrentStateAdapter, BackfillScope)
    lightweight = BackfillCurrentStateAdapter.lightweight_audit
    calls = []

    monkeypatch.setattr(
        BackfillCurrentStateAdapter, 'audit',
        lambda *_args, **_kwargs: pytest.fail('fresh run must not repeat full Raw audit'))

    def observe(self, delivery, reconciliation, **kwargs):
        calls.append(dict(reconciliation))
        return lightweight(self, delivery, reconciliation, **kwargs)

    monkeypatch.setattr(BackfillCurrentStateAdapter, 'lightweight_audit', observe)
    result = run_one(
        ready, BackfillScope('20260828', ('600584.SH',)), env,
        execute=True, receipt_root=tmp_path / 'receipts', frozen_plan=plan(),
        transport_factory=lambda _: fake, health=lambda *_: None,
        cleanup_intermediates=False)

    assert result['status'] == 'BACKFILL_VERIFIED'
    assert result['audit']['audit_profile'] == 'INCREMENTAL_LIGHTWEIGHT'
    assert len(calls) == 1
