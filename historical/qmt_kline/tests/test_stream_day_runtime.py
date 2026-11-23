from pathlib import Path
import threading
import time

import pytest

from ..collection import backfill_day_collector as collector
from ..collection import backfill_day_state as day
from ..collection import backfill_flow_state as flow
from ..contracts.common import atomic_json, read_json, sha256_file
from ..delivery.backfill_delivery_cli import BackfillSftpPublisher
from ..delivery.backfill_day_protocol import confirm_member, validate_day_ack_bundle
from ..delivery.stream_day_runtime import (_windows_day_order, windows_cycle,
                                           linux_cycle, linux_task,
                                           load_completion_index,
                                           load_completion_state,
                                           save_completion_index)
from .test_backfill_day_batch import run
from .test_backfill_pipeline import LocalSftp
from .test_stream_backfill import Sftp, plan as stream_plan


def prepared(tmp_path):
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    windows = tmp_path / 'windows'
    day.pin_window(windows, plan)
    collector.collect_day(C, windows, plan, tasks[0]['date'], helpers,
                          inspector, downloader, check)
    remote = tmp_path / 'remote'
    remote.mkdir()
    atomic_json(remote / 'day_runtime.json',
                {'runtime': flow.DAY_RUNTIME_VERSION,
                 'plan_sha256': flow.canonical(plan)})
    sftp = LocalSftp()
    publisher = BackfillSftpPublisher(sftp, str(remote / 'incoming').replace('\\', '/'))
    return windows, remote, plan, tasks, sftp, publisher


def test_windows_uses_dates_beyond_legacy_twenty_day_window(tmp_path):
    value = stream_plan()
    dates = (['202403%02d' % number for number in range(7, 28)] +
             ['20260904'])
    value['tasks'] = [dict(date=date, symbol='600584.SH') for date in dates]
    value['calendars'] = {'SH': dates}
    value['listed_dates'] = {'600584.SH': '20000101'}
    windows = tmp_path / 'windows'
    day.pin_window(windows, value)
    remote = tmp_path / 'remote'
    remote.mkdir()
    atomic_json(remote / 'day_runtime.json',
                {'runtime': flow.DAY_RUNTIME_VERSION,
                 'plan_sha256': flow.canonical(value)})
    result = windows_cycle(
        windows, value, LocalSftp(), str(remote).replace('\\', '/'),
        BackfillSftpPublisher(LocalSftp(),
                              str(remote / 'incoming').replace('\\', '/')))
    assert result['window_days'] == 22


def test_windows_bootstrap_waits_for_collector_day_window(tmp_path):
    from ..delivery import stream_backfill_pipeline as stream
    value = stream_plan()
    with pytest.raises(stream.DailyWorkPending, match='DAY_WINDOW_NOT_READY'):
        stream.load_day_window_state(tmp_path, value)
    day.pin_window(tmp_path, value)
    dates, completed = stream.load_day_window_state(tmp_path, value)
    assert dates == day.runtime_window(tmp_path, value)['dates']
    assert completed == set()


def test_windows_publishes_committed_day_and_linux_imports_once(tmp_path, monkeypatch):
    windows, remote, plan, tasks, sftp, publisher = prepared(tmp_path)
    result = windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'), publisher)
    assert result['published_days'] == 1
    request = read_json(remote / 'day_requests' / (tasks[0]['date'] + '.json'))
    assert (remote / 'incoming' / request['run_id'] / 'manifest.json').exists()
    assert request['ack_transport'] == 'DAY_AGGREGATE_V1'
    assert not list((remote / 'day_members').glob('*.json'))
    calls = []
    def importer(path, scope, environ, **kwargs):
        calls.append(scope)
        receipt = {'status': 'BACKFILL_VERIFIED', 'run_id': request['run_id'],
                   'manifest_sha256': request['manifest_sha256'],
                   'scope': scope.evidence(), 'audit': {'status': 'PASS', 'ack_eligible': True}}
        receipt_path = remote / 'receipts' / (request['run_id'] + '.json')
        atomic_json(receipt_path, receipt)
        return {**receipt, 'receipt_path': str(receipt_path),
                'receipt_sha256': sha256_file(receipt_path)}
    assert linux_cycle(remote, plan, {}, importer, lambda: None)['status'] == 'DAY_ACKS_PUBLISHED'
    assert len(calls) == 1
    bundle = remote / 'day_acks' / (request['run_id'] + '.json')
    assert bundle.exists()
    completion = remote / 'day_completed' / (request['run_id'] + '.json')
    assert completion.exists()
    bundle.unlink()
    completion.unlink()
    assert linux_cycle(remote, plan, {}, importer, lambda: None) == {
        'status': 'WAITING_FOR_DAY_REQUEST', 'completed_day_requests': 1}
    assert completion.exists()
    assert bundle.exists()
    assert len(calls) == 1
    monkeypatch.setattr(
        'historical.qmt_kline.delivery.stream_day_runtime.validate_member_ack',
        lambda *args: pytest.fail('completed day must use its compact marker'))
    assert linux_cycle(remote, plan, {}, importer, lambda: None) == {
        'status': 'WAITING_FOR_DAY_REQUEST', 'completed_day_requests': 1}
    # New requests need no per-member mapping and are consumed only by day cycle.
    assert linux_task(remote, plan, tasks[1], {}, importer, lambda: None) is None
    assert len(calls) == 1
    opened = []
    original_open = sftp.open
    sftp.open = lambda path, mode: (opened.append(path), original_open(path, mode))[1]
    result = windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'), publisher)
    assert result['completed_days'] == 1
    assert len([path for path in opened if '/day_acks/' in path]) == 1
    assert not [path for path in opened if '/acks/' in path]
    assert day.confirmed_day(str(windows), plan, tasks[0]['date'])
    first = tasks[0]
    record = read_json(windows / 'tasks' / (flow.key(first) + '.json'))
    reference = read_json(windows / 'confirmed' / (flow.key(first) + '.json'))
    assert reference['contract'] == flow.DAY_ACK_REFERENCE_CONTRACT
    assert flow.confirmed(windows, plan, first, record)
    local_bundle = windows / 'day_ack_bundles' / (request['run_id'] + '.json')
    assert local_bundle.exists()
    local_bundle_value = read_json(local_bundle)
    local_bundle.unlink()
    with pytest.raises(ValueError, match='reference evidence missing'):
        flow.confirmed(windows, plan, first, record)
    atomic_json(local_bundle, local_bundle_value)
    reference['member_index'] += 1
    atomic_json(windows / 'confirmed' / (flow.key(first) + '.json'), reference)
    with pytest.raises(ValueError, match='reference identity changed'):
        flow.confirmed(windows, plan, first, record)


def test_two_days_publish_before_ack_then_confirm_and_clean(tmp_path):
    args, _ = run(tmp_path)
    context, plan, _, _, helpers, inspector, downloader, check = args
    windows = tmp_path / 'windows'
    day.pin_window(windows, plan)
    for date in ('20260828', '20260904'):
        collector.collect_day(context, windows, plan, date, helpers,
                              inspector, downloader, check)
    remote = tmp_path / 'remote'
    remote.mkdir()
    atomic_json(remote / 'day_runtime.json',
                {'runtime': flow.DAY_RUNTIME_VERSION,
                 'plan_sha256': flow.canonical(plan)})
    sftp = LocalSftp()
    publisher = BackfillSftpPublisher(sftp, str(remote / 'incoming').replace('\\', '/'))
    events = []
    result = windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'),
                           publisher, progress=events.append)
    assert result['published_days'] == 2
    assert [(event['event'], event['date']) for event in events] == [
        ('DAY_PUBLISHED', '20260904'), ('DAY_PUBLISHED', '20260828')]
    requests = {date: read_json(remote / 'day_requests' / (date + '.json'))
                for date in ('20260828', '20260904')}
    assert all((remote / 'incoming' / request['run_id'] / 'manifest.json').exists()
               for request in requests.values())
    waiting = windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'),
                            publisher)
    assert waiting['completed_days'] == 0
    assert not list((windows / 'day_confirmed').glob('*.json'))

    def importer(path, scope, environ, **kwargs):
        request = requests[scope.trade_date]
        receipt = {'status': 'BACKFILL_VERIFIED', 'run_id': request['run_id'],
                   'manifest_sha256': request['manifest_sha256'],
                   'scope': scope.evidence(),
                   'audit': {'status': 'PASS', 'ack_eligible': True}}
        receipt_path = remote / 'receipts' / (request['run_id'] + '.json')
        atomic_json(receipt_path, receipt)
        return {**receipt, 'receipt_path': str(receipt_path),
                'receipt_sha256': sha256_file(receipt_path)}

    assert linux_cycle(remote, plan, {}, importer, lambda: None)['status'] == 'DAY_ACKS_PUBLISHED'
    partial = windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'), publisher)
    assert partial['completed_days'] == 1
    assert day.confirmed_day(windows, plan, '20260904')
    assert not (windows / 'day_confirmed' / '20260828.json').exists()
    assert linux_cycle(remote, plan, {}, importer, lambda: None)['status'] == 'DAY_ACKS_PUBLISHED'
    result = windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'), publisher)
    assert result['completed_days'] == 2
    for date, request in requests.items():
        assert day.confirmed_day(windows, plan, date)
        cleanup = read_json(windows / 'day_source_cleanup' / (date + '.json'))
        assert cleanup['status'] == 'CLEANED'
        assert all(not (windows / 'source' / name).exists()
                   for name in cleanup['sources'])
        assert not list((windows / 'delivery' / 'days' / 'ready' / request['run_id']).iterdir())


def test_confirm_role_ignores_local_request_until_remote_commit(tmp_path, monkeypatch):
    from ..delivery.backfill_day_delivery import prepare_day
    from ..delivery import stream_day_runtime as runtime

    windows, remote, plan, tasks, sftp, publisher = prepared(tmp_path)
    prepare_day(windows, plan, tasks[0]['date'])
    monkeypatch.setattr(runtime, 'prepare_day',
                        lambda *_args, **_kwargs: pytest.fail('uncommitted day was converted'))

    result = windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'),
                           publisher, role='confirm')

    assert result['completed_days'] == 0
    assert not (remote / 'day_requests').exists()
    assert not list((windows / 'day_confirmed').glob('*.json'))
    monkeypatch.undo()
    resumed = windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'),
                            publisher, role='publish')
    assert resumed['published_days'] == 1
    assert (remote / 'day_requests' / (tasks[0]['date'] + '.json')).exists()


def test_confirm_role_recovers_ack_after_remote_request_loss(tmp_path):
    from .test_backfill_continuous_recovery import send_ack

    windows, remote, plan, tasks, sftp, publisher = prepared(tmp_path)
    remote_root = str(remote).replace('\\', '/')
    windows_cycle(windows, plan, sftp, remote_root, publisher, role='publish')
    committed = remote / 'day_requests' / (tasks[0]['date'] + '.json')
    request = read_json(committed)
    send_ack(remote, request)
    committed.unlink()

    sender = windows_cycle(windows, plan, sftp, remote_root, publisher,
                           role='publish')
    assert sender['completed_days'] == 0
    assert not committed.exists()
    confirmed = windows_cycle(windows, plan, sftp, remote_root, publisher,
                              role='confirm')
    assert confirmed['completed_days'] == 1
    assert day.confirmed_day(windows, plan, tasks[0]['date'])


def test_confirmation_runs_while_next_day_upload_is_blocked(tmp_path):
    from ..delivery.stream_day_confirmation import DayConfirmationWorker

    args, _ = run(tmp_path)
    context, plan, _, _, helpers, inspector, downloader, check = args
    windows = tmp_path / 'windows'
    day.pin_window(windows, plan)
    collector.collect_day(context, windows, plan, '20260904', helpers,
                          inspector, downloader, check)
    remote = tmp_path / 'remote'
    remote.mkdir()
    atomic_json(remote / 'day_runtime.json',
                {'runtime': flow.DAY_RUNTIME_VERSION,
                 'plan_sha256': flow.canonical(plan)})
    sftp = LocalSftp()
    publisher = BackfillSftpPublisher(sftp, str(remote / 'incoming').replace('\\', '/'))
    remote_root = str(remote).replace('\\', '/')
    windows_cycle(windows, plan, sftp, remote_root, publisher, role='publish')
    request = read_json(remote / 'day_requests' / '20260904.json')

    def importer(path, scope, environ, **kwargs):
        receipt = {'status': 'BACKFILL_VERIFIED', 'run_id': request['run_id'],
                   'manifest_sha256': request['manifest_sha256'],
                   'scope': scope.evidence(),
                   'audit': {'status': 'PASS', 'ack_eligible': True}}
        receipt_path = remote / 'receipts' / (request['run_id'] + '.json')
        atomic_json(receipt_path, receipt)
        return {**receipt, 'receipt_path': str(receipt_path),
                'receipt_sha256': sha256_file(receipt_path)}

    linux_cycle(remote, plan, {}, importer, lambda: None)
    collector.collect_day(context, windows, plan, '20260828', helpers,
                          inspector, downloader, check)
    entered, release = threading.Event(), threading.Event()
    original_publish = publisher.publish

    def blocked_publish(*values):
        entered.set()
        if not release.wait(30):
            raise TimeoutError('test upload was not released')
        return original_publish(*values)

    publisher.publish = blocked_publish
    send_errors = []

    def send():
        try:
            windows_cycle(windows, plan, sftp, remote_root, publisher,
                          role='publish')
        except Exception as exc:
            send_errors.append(exc)

    sending = threading.Thread(target=send)

    class ClosableSftp(LocalSftp):
        def close(self):
            pass

    class Connection:
        def close(self):
            pass

    worker = DayConfirmationWorker(
        windows, plan, remote_root,
        lambda: (Connection(), ClosableSftp()), lambda: None)
    try:
        sending.start()
        assert entered.wait(5)
        with worker:
            worker.start(day.runtime_window(windows, plan)['dates'], set(), set())
            cleanup_path = windows / 'day_source_cleanup' / '20260904.json'
            deadline = time.monotonic() + 20
            while not (cleanup_path.exists() and
                       read_json(cleanup_path)['status'] == 'CLEANED'):
                worker.check()
                assert time.monotonic() < deadline
                time.sleep(0.05)
            assert sending.is_alive()
            assert (windows / 'day_confirmed' / '20260904.json').exists()
    finally:
        release.set()
        sending.join(timeout=10)
    assert not sending.is_alive()
    assert not send_errors


def test_confirmation_worker_surfaces_fatal_failure(tmp_path):
    from ..delivery.stream_day_confirmation import DayConfirmationWorker

    def broken_connector():
        raise ValueError('invalid remote confirmation state')

    worker = DayConfirmationWorker(tmp_path, stream_plan(), '/remote',
                                   broken_connector, lambda: None)
    with worker:
        worker.start(['20260904'], set(), set())
        worker.thread.join(timeout=5)
        with pytest.raises(ValueError, match='invalid remote confirmation state'):
            worker.check()
    assert read_json(tmp_path / 'windows_confirmation_status.json')['status'] == 'STOPPED_ERROR'


def test_windows_resumes_partially_referenced_day(tmp_path):
    windows, remote, plan, tasks, sftp, publisher = prepared(tmp_path)
    windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'), publisher)
    request = read_json(remote / 'day_requests' / (tasks[0]['date'] + '.json'))

    def importer(path, scope, environ, **kwargs):
        receipt = {'status': 'BACKFILL_VERIFIED', 'run_id': request['run_id'],
                   'manifest_sha256': request['manifest_sha256'],
                   'scope': scope.evidence(), 'audit': {'status': 'PASS', 'ack_eligible': True}}
        receipt_path = remote / 'receipts' / (request['run_id'] + '.json')
        atomic_json(receipt_path, receipt)
        return {**receipt, 'receipt_path': str(receipt_path),
                'receipt_sha256': sha256_file(receipt_path)}

    linux_cycle(remote, plan, {}, importer, lambda: None)
    bundle = read_json(remote / 'day_acks' / (request['run_id'] + '.json'))
    acks = validate_day_ack_bundle(plan, request, bundle)
    atomic_json(windows / 'day_ack_bundles' / (request['run_id'] + '.json'), bundle)
    first = request['descriptor']['members'][0]
    reference = flow.day_ack_reference(
        plan, first, first['report_sha256'], acks[0]['sha256'],
        request['run_id'], flow.canonical(request), flow.canonical(bundle), 0)
    confirm_member(windows, plan, request, first, acks[0],
                   ack_reference=reference)

    result = windows_cycle(windows, plan, sftp,
                           str(remote).replace('\\', '/'), publisher)
    assert result['completed_days'] == 1
    assert day.confirmed_day(windows, plan, first['date'])
    assert read_json(windows / 'confirmed' / (flow.key(first) + '.json')) == reference


def test_windows_upgrades_mixed_full_and_referenced_member_acks(tmp_path):
    windows, remote, plan, tasks, sftp, publisher = prepared(tmp_path)
    windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'), publisher)
    request = read_json(remote / 'day_requests' / (tasks[0]['date'] + '.json'))

    def importer(path, scope, environ, **kwargs):
        receipt = {'status': 'BACKFILL_VERIFIED', 'run_id': request['run_id'],
                   'manifest_sha256': request['manifest_sha256'],
                   'scope': scope.evidence(), 'audit': {'status': 'PASS', 'ack_eligible': True}}
        receipt_path = remote / 'receipts' / (request['run_id'] + '.json')
        atomic_json(receipt_path, receipt)
        return {**receipt, 'receipt_path': str(receipt_path),
                'receipt_sha256': sha256_file(receipt_path)}

    linux_cycle(remote, plan, {}, importer, lambda: None)
    bundle = read_json(remote / 'day_acks' / (request['run_id'] + '.json'))
    first = request['descriptor']['members'][0]
    confirm_member(windows, plan, request, first,
                   validate_day_ack_bundle(plan, request, bundle)[0])
    assert 'payload' in read_json(windows / 'confirmed' / (flow.key(first) + '.json'))

    result = windows_cycle(windows, plan, sftp,
                           str(remote).replace('\\', '/'), publisher)
    assert result['completed_days'] == 1
    assert day.confirmed_day(windows, plan, first['date'])
    assert read_json(windows / 'confirmed' / (flow.key(first) + '.json'))[
        'contract'] == flow.COMPACT_CONFIRMATION_CONTRACT
    second = request['descriptor']['members'][1]
    assert read_json(windows / 'confirmed' / (flow.key(second) + '.json'))[
        'contract'] == flow.DAY_ACK_REFERENCE_CONTRACT


def test_windows_reports_each_published_day_before_cycle_returns(tmp_path):
    windows, remote, plan, tasks, sftp, publisher = prepared(tmp_path)
    events = []
    result = windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'),
                           publisher, progress=events.append)
    assert result['published_days'] == 1
    assert events == [{
        'status': 'DAY_PIPELINE_RUNNING',
        'event': 'DAY_PUBLISHED',
        'date': tasks[0]['date'],
        'published_days': 1,
        'completed_days': 0,
        'deferred_members': 0,
        'window_days': len(day.runtime_window(str(windows), plan)['dates']),
    }]
    windows, remote, plan, _, sftp, publisher = prepared(tmp_path / 'write_failure')
    result = windows_cycle(
        windows, plan, sftp, str(remote).replace('\\', '/'), publisher,
        progress=lambda event: (_ for _ in ()).throw(OSError('console busy')))
    assert result['published_days'] == 1


def test_windows_prioritizes_new_day_and_caches_verified_history(tmp_path, monkeypatch):
    windows, remote, plan, tasks, sftp, publisher = prepared(tmp_path)
    collected = tasks[0]['date']
    historical = tasks[1]['date']
    atomic_json(windows / 'day_confirmed' / (historical + '.json'),
                {'date': historical})
    visited = []
    monkeypatch.setattr(
        day, 'confirmed_day',
        lambda _root, _plan, date: visited.append(date) or date == historical)
    monkeypatch.setattr(
        'historical.qmt_kline.delivery.stream_day_runtime.cleanup_day_sources',
        lambda *_args: True)
    completed = set()

    windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'), publisher,
                  completed_cache=completed)

    assert visited[0] == collected
    assert completed == {historical}
    visited.clear()
    completed = set(day.runtime_window(str(windows), plan)['dates'])
    compacted = set(completed)
    windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'), publisher,
                  completed_cache=completed, compacted_cache=compacted)
    assert visited == []


def test_windows_sends_unpublished_day_before_polling_pending_ack(tmp_path):
    root = tmp_path / 'windows'
    dates = ['20260904', '20260903', '20260902', '20260901']
    for date in dates[:3]:
        atomic_json(root / 'day_collected' / (date + '.json'), {})
    atomic_json(root / 'day_requests' / '20260904.json', {})
    atomic_json(root / 'day_confirmed' / '20260902.json', {})

    assert _windows_day_order(root, dates, {'20260901'}) == [
        '20260903', '20260904', '20260902']


def test_windows_does_not_reconvert_published_day_while_waiting_for_ack(tmp_path, monkeypatch):
    from ..delivery import stream_day_runtime as runtime

    windows, remote, plan, tasks, sftp, publisher = prepared(tmp_path)
    windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'), publisher)
    monkeypatch.setattr(runtime, 'prepare_day',
                        lambda *_args, **_kwargs: pytest.fail('published day was reconverted'))

    result = windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'), publisher)

    assert result['published_days'] == 1
    assert result['completed_days'] == 0
    assert not list((windows / 'day_confirmed').glob('*.json'))


def test_windows_rejects_changed_remote_request_while_waiting_for_ack(tmp_path):
    windows, remote, plan, tasks, sftp, publisher = prepared(tmp_path)
    windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'), publisher)
    atomic_json(remote / 'day_requests' / (tasks[0]['date'] + '.json'), {'changed': True})

    with pytest.raises(ValueError, match='remote day request changed'):
        windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'), publisher)


def test_windows_sends_all_unpublished_days_before_pending_acks(tmp_path):
    root = tmp_path / 'windows'
    dates = ['20260904', '20260903', '20260902', '20260901', '20260831']
    for date in dates[:4]:
        atomic_json(root / 'day_collected' / (date + '.json'), {})
    atomic_json(root / 'day_requests' / '20260904.json', {})
    atomic_json(root / 'day_confirmed' / '20260831.json', {})

    assert _windows_day_order(root, dates, set()) == [
        '20260903', '20260902', '20260901', '20260904', '20260831']


def test_windows_compacts_one_confirmed_day_before_long_pending_backlog(tmp_path):
    root = tmp_path / 'windows'
    dates = ['20260904', '20260903', '20260902', '20260901', '20260831']
    for date in dates[:3]:
        atomic_json(root / 'day_collected' / (date + '.json'), {})
    for date in (dates[0], dates[2]):
        atomic_json(root / 'day_requests' / (date + '.json'), {})
    for date in dates[3:]:
        atomic_json(root / 'day_confirmed' / (date + '.json'), {})

    assert _windows_day_order(root, dates, set()) == [
        '20260903', '20260904', '20260902', '20260901', '20260831']


def test_windows_bounds_history_rebuild_behind_new_work(tmp_path):
    root = tmp_path / 'windows'
    dates = ['2026%04d' % number for number in range(20)]
    for date in dates:
        atomic_json(root / 'day_confirmed' / (date + '.json'), {})

    ordered = _windows_day_order(root, dates, set())
    assert ordered == dates[:5]


def test_windows_reports_bounded_history_rebuild_cost(tmp_path, monkeypatch):
    root = tmp_path / 'windows'
    plan = stream_plan()
    day.pin_window(root, plan)
    dates = day.runtime_window(str(root), plan)['dates']
    for date in dates:
        atomic_json(root / 'day_confirmed' / (date + '.json'), {'date': date})
    remote = tmp_path / 'remote'
    remote.mkdir()
    atomic_json(remote / 'day_runtime.json',
                {'runtime': flow.DAY_RUNTIME_VERSION,
                 'plan_sha256': flow.canonical(plan)})
    monkeypatch.setattr(day, 'confirmed_day', lambda *_args: True)
    monkeypatch.setattr(
        'historical.qmt_kline.delivery.stream_day_runtime.cleanup_day_sources',
        lambda *_args: True)

    completed = set()
    result = windows_cycle(
        root, plan, LocalSftp(), str(remote).replace('\\', '/'),
        BackfillSftpPublisher(LocalSftp(),
                              str(remote / 'incoming').replace('\\', '/')),
        completed_cache=completed)

    assert result['history_rebuilt_days'] == min(5, len(dates))
    assert result['history_rebuild_seconds'] >= 0
    assert len(completed) == min(5, len(dates))
    assert load_completion_state(root, plan, dates) == (completed, completed)


def test_completion_index_restores_verified_dates_without_history_rebuild(tmp_path):
    root = tmp_path / 'windows'
    plan = stream_plan()
    dates = ['20260904', '20260903', '20260902']
    for date in dates[:2]:
        atomic_json(root / 'day_confirmed' / (date + '.json'), {'date': date})

    save_completion_index(root, plan, dates, set(dates[:2]), set(dates[:2]))
    completed, compacted = load_completion_state(root, plan, dates)

    assert completed == set(dates[:2])
    assert compacted == completed
    assert _windows_day_order(root, dates, completed, compacted) == []


def test_legacy_completion_index_schedules_bounded_ack_compaction(tmp_path):
    root = tmp_path / 'windows'
    plan = stream_plan()
    dates = ['20260904', '20260903', '20260902']
    for date in dates:
        atomic_json(root / 'day_confirmed' / (date + '.json'), {'date': date})

    save_completion_index(root, plan, dates, set(dates))
    completed, compacted = load_completion_state(root, plan, dates)

    assert completed == set(dates)
    assert compacted == set()
    assert _windows_day_order(root, dates, completed, compacted) == dates


def test_completion_index_falls_back_when_confirmation_is_missing(tmp_path):
    root = tmp_path / 'windows'
    plan = stream_plan()
    dates = ['20260904']
    marker = root / 'day_confirmed' / '20260904.json'
    atomic_json(marker, {'date': dates[0]})
    save_completion_index(root, plan, dates, set(dates))
    marker.unlink()

    assert load_completion_index(root, plan, dates) == set()


def test_windows_refuses_linux_without_day_capability(tmp_path):
    windows, remote, plan, tasks, sftp, publisher = prepared(tmp_path)
    (remote / 'day_runtime.json').unlink()
    assert windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'), publisher) == {
        'status': 'PAUSED', 'reason': 'LINUX_DAY_RUNTIME_NOT_READY'}
    assert not (remote / 'incoming').exists()


def test_linux_waits_for_commit_marker_after_member_mapping(tmp_path):
    windows, remote, plan, tasks, sftp, publisher = prepared(tmp_path)
    windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'), publisher)
    committed = remote / 'day_requests' / (tasks[0]['date'] + '.json')
    request = read_json(committed)
    request.pop('ack_transport')
    atomic_json(remote / 'day_members' / (flow.key(tasks[0]) + '.json'), request)
    committed.unlink()
    assert linux_task(remote, plan, tasks[0], {}, lambda *a, **k: None,
                      lambda: None)['status'] == 'WAITING_FOR_DAY_REQUEST'


def test_aggregate_mode_ignores_partial_member_ack(tmp_path):
    from ..delivery.backfill_day_protocol import member_payload
    windows, remote, plan, tasks, sftp, publisher = prepared(tmp_path)
    windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'), publisher)
    request = read_json(remote / 'day_requests' / (tasks[0]['date'] + '.json'))
    member = request['descriptor']['members'][0]
    payload = member_payload(request, member, 'c' * 64)
    atomic_json(remote / 'acks' / (flow.key(member) + '.json'),
                {'payload': payload, 'sha256': flow.canonical(payload)})
    windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'), publisher)
    assert not (windows / 'confirmed' / (flow.key(member) + '.json')).exists()
    # A partial legacy file cannot make a compact day ACK look complete.
    windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'), publisher)
    assert read_json(windows / 'day_requests' / (tasks[0]['date'] + '.json')) == request


def test_restart_after_delivery_cleanup_before_day_confirmation(tmp_path):
    windows, remote, plan, tasks, sftp, publisher = prepared(tmp_path)
    windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'), publisher)
    request = read_json(remote / 'day_requests' / (tasks[0]['date'] + '.json'))
    from ..delivery.backfill_day_protocol import member_payload, confirm_member, cleanup_day
    for member in request['descriptor']['members']:
        payload = member_payload(request, member, 'c' * 64)
        ack = {'payload': payload, 'sha256': flow.canonical(payload)}
        atomic_json(remote / 'acks' / (flow.key(member) + '.json'), ack)
        confirm_member(windows, plan, request, member, ack)
    cleanup_day(windows, plan, request)
    (windows / 'day_confirmed' / (tasks[0]['date'] + '.json')).unlink()
    result = windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'), publisher)
    assert result['completed_days'] == 1
    assert day.confirmed_day(str(windows), plan, tasks[0]['date'])


def test_day_runtime_resolves_reviewed_all_empty_day_without_database(tmp_path):
    from ..delivery import stream_backfill_pipeline as stream
    from .test_stream_suspension import setup as suspension_setup
    windows, remote, plan, task, record, env = suspension_setup(tmp_path)
    day.pin_window(windows, plan)
    day.reserve_day(windows, plan, task['date'])
    atomic_json(windows / 'day_collected' / (task['date'] + '.json'), {
        'contract': 'backfill_day_collected_v1', 'status': 'DAY_COLLECTED',
        'date': task['date'], 'plan_sha256': flow.canonical(plan),
        'members': [dict(task, report_sha256=record['report_sha256'])],
    })
    atomic_json(remote / 'day_runtime.json',
                {'runtime': flow.DAY_RUNTIME_VERSION,
                 'plan_sha256': flow.canonical(plan)})
    sftp = LocalSftp()
    publisher = BackfillSftpPublisher(sftp, str(remote / 'incoming').replace('\\', '/'))
    assert windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'),
                         publisher)['status'] == 'WAITING_FOR_ACK'
    atomic_json(remote / 'permit.json', {
        'contract': flow.CONTRACT, 'task_id': plan['task_id'],
        'plan_sha256': flow.canonical(plan), 'allowed': True,
        'reason': None, 'updated_epoch': time.time(),
    })
    assert stream.linux_cycle(remote, windows / 'plan.json', env,
                              importer=lambda *a, **k: pytest.fail(
                                  'suspension must not import'))['status'] == 'EMPTY_ACK_PUBLISHED'
    result = windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'), publisher)
    assert result['completed_days'] == 1
    assert day.confirmed_day(str(windows), plan, task['date'])
    assert read_json(windows / 'cleanup' / (flow.key(task) + '.json'))[
        'disposition'] == 'CONFIRMED_SUSPENSION_EMPTY'


def test_day_runtime_publishes_data_day_while_empty_member_waits(tmp_path, monkeypatch):
    from ..delivery import stream_day_runtime as module
    from .test_stream_suspension import setup as suspension_setup
    windows, remote, plan, empty_task, empty_record, _ = suspension_setup(tmp_path)
    data_task = {'date': empty_task['date'], 'symbol': '600584.SH'}
    plan['symbols'] = ['600584.SH', '688027.SH']
    plan['listed_dates']['600584.SH'] = '20000101'
    plan['tasks'] = [dict(date=date, symbol=symbol)
                     for date in ('20240307', '20260904')
                     for symbol in plan['symbols']]
    flow.save(windows / 'plan.json', plan)
    flow.save(windows / 'plan.json.seal', {'sha256': flow.digest(windows / 'plan.json')})
    data_record = dict(data_task, status='COLLECTED', report_path='unused',
                       report_sha256='d' * 64)
    flow.save(windows / 'tasks' / (flow.key(data_task) + '.json'), data_record)
    day.pin_window(windows, plan)
    day.reserve_day(windows, plan, empty_task['date'])
    atomic_json(windows / 'day_collected' / (empty_task['date'] + '.json'), {
        'contract': 'backfill_day_collected_v1', 'status': 'DAY_COLLECTED',
        'date': empty_task['date'], 'plan_sha256': flow.canonical(plan),
        'members': [dict(data_task, report_sha256=data_record['report_sha256']),
                    dict(empty_task, report_sha256=empty_record['report_sha256'])],
    })
    atomic_json(remote / 'day_runtime.json',
                {'runtime': flow.DAY_RUNTIME_VERSION,
                 'plan_sha256': flow.canonical(plan)})
    descriptor = {'contract': 'backfill_day_delivery_v1',
                  'task_id': plan['task_id'], 'plan_sha256': flow.canonical(plan),
                  'date': data_task['date'], 'members': [dict(
                      data_task, report_sha256=data_record['report_sha256'],
                      collection_completed_at='2024-03-07T15:01:00+08:00')]}
    source_sha = flow.canonical(descriptor)
    request = {'contract': 'backfill_day_request_v1', 'task_id': plan['task_id'],
               'plan_sha256': flow.canonical(plan), 'date': data_task['date'],
               'run_id': 'backfill_' + data_task['date'] + '_' + source_sha[:16],
               'source_sha256': source_sha, 'descriptor': descriptor,
               'manifest_sha256': 'e' * 64}
    monkeypatch.setattr(module, 'prepare_day', lambda *a, **k: (Path('ready'), request))

    class Publisher:
        def _mkdir_if_missing(self, path):
            Path(path).mkdir(parents=True, exist_ok=True)

        def publish(self, ready):
            return None

    result = windows_cycle(windows, plan, LocalSftp(), str(remote).replace('\\', '/'),
                           Publisher())
    assert result['status'] == 'DAY_PIPELINE_RUNNING'
    assert (remote / 'requests' / (flow.key(empty_task) + '.json')).exists()
    assert (remote / 'day_requests' / (data_task['date'] + '.json')).exists()


def test_day_runtime_imports_native_empty_coverage_with_clean_members(tmp_path):
    from ..delivery import stream_backfill_pipeline as stream
    from .test_backfill_day_delivery import _rebind_report
    windows, remote, plan, tasks, sftp, publisher = prepared(tmp_path)

    def empty_route(report_path, report):
        route = next(row for row in report['routes']
                     if row['route'] == '1d_hfq')
        for field in ('file', 'sha256', 'bytes', 'quality', 'activity'):
            route.pop(field, None)
        route.update(rows=0, empty=[report['symbol']], missing=[], schema=None,
                     first=None, last=None)

    _rebind_report(windows, tasks[0], empty_route)
    sftp = Sftp()
    result = windows_cycle(windows, plan, sftp, str(remote).replace('\\', '/'),
                           publisher)
    assert result['published_days'] == 1
    assert result['deferred_members'] == 0
    assert not (remote / 'reviews' / (flow.key(tasks[0]) + '.json')).exists()
    request = read_json(remote / 'day_requests' / (tasks[0]['date'] + '.json'))
    assert [member['symbol'] for member in request['descriptor']['members']] == [
        task['symbol'] for task in tasks]
    atomic_json(remote / 'permit.json', {
        'contract': flow.CONTRACT, 'task_id': plan['task_id'],
        'plan_sha256': flow.canonical(plan), 'allowed': True,
        'reason': None, 'updated_epoch': time.time(),
    })
    flow.save(windows / 'plan.json', plan)
    flow.save(windows / 'plan.json.seal', {
        'sha256': flow.digest(windows / 'plan.json')})

    def importer(path, scope, environ, **kwargs):
        receipt = {'status': 'BACKFILL_VERIFIED', 'run_id': request['run_id'],
                   'manifest_sha256': request['manifest_sha256'],
                   'scope': scope.evidence(),
                   'audit': {'status': 'PASS', 'ack_eligible': True}}
        receipt_path = remote / 'receipts' / (request['run_id'] + '.json')
        atomic_json(receipt_path, receipt)
        return {**receipt, 'receipt_path': str(receipt_path),
                'receipt_sha256': sha256_file(receipt_path)}

    assert stream.linux_cycle(remote, windows / 'plan.json', {}, importer=importer)[
        'status'] == 'DAY_ACKS_PUBLISHED'


def test_old_quality_review_is_retried_under_native_source_policy(tmp_path):
    windows, remote, plan, tasks, _, publisher = prepared(tmp_path)
    task = tasks[0]
    record = read_json(windows / 'tasks' / (flow.key(task) + '.json'))
    review = dict(flow.identity(plan, task, record['report_sha256']),
                  status='REVIEW_REQUIRED',
                  reason='day member counts/daily comparison requires review',
                  details={'old_policy': True})
    flow.save(windows / 'reviews' / (flow.key(task) + '.json'), review)
    result = windows_cycle(windows, plan, Sftp(), str(remote).replace('\\', '/'),
                           publisher)
    assert result['published_days'] == 1
    request = read_json(remote / 'day_requests' / (task['date'] + '.json'))
    assert [member['symbol'] for member in request['descriptor']['members']] == [
        value['symbol'] for value in tasks]
    assert not (remote / 'reviews' / (flow.key(task) + '.json')).exists()
