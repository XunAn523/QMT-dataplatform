import errno
from pathlib import Path
import time
from types import SimpleNamespace

import pytest

from ..collection import backfill_flow_state as flow
from ..delivery import stream_backfill_pipeline as stream
from ..delivery.stream_heartbeat import Heartbeat, transient_network_error
from .test_stream_backfill import seal, plan, Sftp


@pytest.mark.parametrize('allowed,reason', [(False, None), (False, ''), (None, None), (1, None), (True, 'DENIED')])
def test_invalid_permit_never_allows(allowed, reason):
    p = plan()
    value = dict(contract=flow.CONTRACT, task_id=p['task_id'], plan_sha256=flow.canonical(p),
                 updated_epoch=100, allowed=allowed, reason=reason)
    assert flow.permit_reason(value, p, now=100)


@pytest.mark.parametrize('stamp', [None, '100', float('nan'), float('inf'), True])
def test_invalid_permit_timestamp(stamp):
    p = plan()
    value = dict(contract=flow.CONTRACT, task_id=p['task_id'], plan_sha256=flow.canonical(p),
                 updated_epoch=stamp, allowed=True)
    assert flow.permit_reason(value, p, now=100) == 'COORDINATION_INVALID'


def test_plan_cache_is_deeply_immutable_and_detects_file_change(tmp_path, monkeypatch):
    seal(tmp_path)
    p = flow.load_plan(tmp_path/'plan.json')
    with pytest.raises(TypeError): p['tasks'][0]['date'] = '20260905'
    with pytest.raises(TypeError): p['tasks'].append({})
    with pytest.raises(TypeError): p.update(task_id='changed')
    assert flow.contains_task(p, plan()['tasks'][0])
    with monkeypatch.context() as m:
        m.setattr(flow.json, 'dumps', lambda *a, **k: pytest.fail('whole plan reserialized'))
        assert flow.load_plan(tmp_path/'plan.json') is p
        for _ in range(1000):
            assert flow.identity(p, p['tasks'][0], 'a'*64)['plan_sha256'] == p.content_sha256
    flow.save(tmp_path/'plan.json', dict(plan(), task_id='tampered'))
    with pytest.raises(ValueError, match='seal'):
        flow.load_plan(tmp_path/'plan.json')


def test_retained_evidence_does_not_fill_payload_budget(tmp_path):
    seal(tmp_path)
    p = plan()
    flow.save(tmp_path/'permit.json', dict(contract=flow.CONTRACT, task_id=p['task_id'],
              plan_sha256=flow.canonical(p), updated_epoch=time.time(), allowed=True))
    flow.save(tmp_path/'source'/'done'/'report.json', {'evidence': 'x'*2000})
    flow.save(tmp_path/'delivery'/'comparison_reviews'/'old.json', {'evidence': 'x'*2000})
    assert flow.admission(str(tmp_path), p, str(tmp_path), min_free_bytes=0, max_bytes=100) is None
    (tmp_path/'source'/'done'/'orphan.csv').write_bytes(b'x'*101)
    assert flow.admission(str(tmp_path), p, str(tmp_path), min_free_bytes=0, max_bytes=100) == 'BACKLOG_BYTES'


def test_day_admission_skips_task_scan_but_keeps_live_gates(tmp_path, monkeypatch):
    p = plan()
    permit = dict(contract=flow.CONTRACT, task_id=p['task_id'],
                  plan_sha256=flow.canonical(p), updated_epoch=time.time(), allowed=True)
    flow.save(tmp_path / 'permit.json', permit)
    monkeypatch.setattr(flow, 'key', lambda *a: pytest.fail('whole plan task scan'))
    source = tmp_path / 'source'
    source.mkdir()
    (source / 'data.csv').write_bytes(b'x' * 101)
    options = dict(max_batches=None, min_free_bytes=0, max_bytes=100)
    assert flow.admission(str(tmp_path), p, str(tmp_path), **options) == 'BACKLOG_BYTES'
    options['skip_spool_scan'] = True
    monkeypatch.setattr(flow.os, 'scandir', lambda *a: pytest.fail('repeated spool scan'))
    assert flow.admission(str(tmp_path), p, str(tmp_path), **options) is None
    flow.save(tmp_path / 'permit.json', dict(permit, allowed=False, reason='DAILY_PRIORITY'))
    assert flow.admission(str(tmp_path), p, str(tmp_path), **options) == 'DAILY_PRIORITY'
    flow.save(tmp_path / 'permit.json', permit)
    options['min_free_bytes'] = 10**30
    assert flow.admission(str(tmp_path), p, str(tmp_path), **options) == 'DISK_LOW'
    (tmp_path / 'STOP').write_text('stop')
    assert flow.admission(str(tmp_path), p, str(tmp_path), **options) == 'MANUAL_STOP'


def test_spool_scan_reuses_directory_metadata_for_retained_evidence(tmp_path, monkeypatch):
    seal(tmp_path)
    p = plan()
    flow.save(tmp_path/'permit.json', dict(contract=flow.CONTRACT, task_id=p['task_id'],
              plan_sha256=flow.canonical(p), updated_epoch=time.time(), allowed=True))
    for index in range(1000):
        flow.save(tmp_path/'source'/('batch_%04d' % index)/'report.json', {'done': True})
    monkeypatch.setattr(flow.os.path, 'islink', lambda *_: pytest.fail(
        'admission must not repeat path-level link system calls'))
    assert flow.admission(str(tmp_path), p, str(tmp_path), min_free_bytes=0) is None


def test_admission_ignores_access_denial_only_for_confirmed_cleanup(tmp_path, monkeypatch):
    seal(tmp_path)
    p = plan()
    flow.save(tmp_path/'permit.json', dict(contract=flow.CONTRACT, task_id=p['task_id'],
              plan_sha256=flow.canonical(p), updated_epoch=time.time(), allowed=True))
    blocked = tmp_path/'source'/'batch_owned'/'600584.SH'
    blocked.mkdir(parents=True)
    flow.save(tmp_path/'day_source_cleanup'/'20260904.json', {
        'contract': 'backfill_day_source_cleanup_v1',
        'task_id': p['task_id'], 'plan_sha256': flow.canonical(p),
        'status': 'CLEANING', 'sources': ['batch_owned']})
    original = flow.os.scandir
    def temporarily_denied(path):
        if Path(path) == blocked:
            error = PermissionError(13, 'delete pending', str(path))
            error.winerror = 5
            raise error
        return original(path)
    monkeypatch.setattr(flow.os, 'scandir', temporarily_denied)
    assert flow.admission(str(tmp_path), p, str(tmp_path), min_free_bytes=0) is None

    (tmp_path/'day_source_cleanup'/'20260904.json').unlink()
    with pytest.raises(PermissionError):
        flow.admission(str(tmp_path), p, str(tmp_path), min_free_bytes=0)


def heartbeat_fixture(tmp_path):
    seal(tmp_path)
    p = flow.load_plan(tmp_path/'plan.json')
    remote, reasons = {}, [None]
    def connector():
        return SimpleNamespace(close=lambda: None), SimpleNamespace(close=lambda: None)
    def publish(sftp, path, value, immutable=False):
        remote[path] = value
    h = Heartbeat(tmp_path, p, '/stream', connector, lambda: reasons[0], publish,
                  lambda *args: {'runtime': flow.RUNTIME_VERSION, 'plan_sha256': flow.canonical(p)})
    return h, remote, reasons


def test_heartbeat_refreshes_daily_independently_of_work(tmp_path):
    h, remote, reasons = heartbeat_fixture(tmp_path)
    h.interval = .01
    with h:
        deadline = time.monotonic()+2
        while not remote.get('/stream/permit.json', {}).get('allowed') and time.monotonic() < deadline:
            time.sleep(.01)
        assert remote['/stream/permit.json']['allowed']
        reasons[0] = 'DAILY_PENDING'
        while remote['/stream/permit.json']['allowed'] and time.monotonic() < deadline:
            time.sleep(.01)
        assert remote['/stream/permit.json']['reason'] == 'DAILY_PENDING'
    assert flow.read(tmp_path/'permit.json')['allowed'] is False


def test_heartbeat_failure_and_runtime_mismatch_deny(tmp_path):
    h, remote, reasons = heartbeat_fixture(tmp_path)
    h.get_remote = lambda *args: {'runtime': 'old'}
    h.tick()
    assert remote['/stream/permit.json']['reason'] == 'LINUX_RUNTIME_NOT_READY'
    def broken(): raise TimeoutError('network')
    h.connector = broken
    with pytest.raises(TimeoutError): h.tick()
    assert not flow.read(tmp_path/'permit.json')['allowed']


def test_retry_classification_is_narrow():
    assert transient_network_error(TimeoutError())
    assert transient_network_error(ConnectionResetError())
    assert not transient_network_error(OSError(errno.ENOSPC, 'disk full'))
    assert not transient_network_error(Exception('authentication/trust failure'))


def test_fatal_worker_exit_is_visible_without_exception_text(tmp_path):
    result = stream.persist_stopped_status(tmp_path, 'linux', ValueError('secret detail'))
    assert result == {'status': 'STOPPED_ERROR', 'error_type': 'ValueError'}
    assert flow.read(tmp_path/'worker_status.json') == result
    visible = flow.read(tmp_path/'linux_status.json')
    assert visible['status'] == 'STOPPED_ERROR'
    assert visible['error_type'] == 'ValueError'
    assert 'secret detail' not in str(visible)


def test_quarantined_task_does_not_block_later_delivery_and_never_gets_ack(tmp_path):
    from .test_backfill_pipeline import setup
    from .test_backfill_current_state_adapter import ScopedFake
    from ..importer.linux_backfill_import_cli import run_one
    _, env = setup(tmp_path)
    root, remote = tmp_path/'stream', tmp_path/'remote'
    p = plan()
    first = dict(p['tasks'][0], date='20260827')
    p['listed_dates']['600584.SH'] = '20260827'
    p['calendars']['SH'].insert(1, '20260827')
    p['tasks'].insert(0, first)
    flow.save(root/'plan.json', p)
    flow.save(root/'plan.json.seal', {'sha256': flow.digest(root/'plan.json')})
    empty_path = root/'source'/'empty'/'report.json'
    flow.save(empty_path, {'symbol':first['symbol'], 'target_date':first['date'], 'routes':[]})
    empty = dict(first, status='EMPTY_REQUIRES_REVIEW', report_path=str(empty_path), report_sha256=flow.digest(empty_path))
    flow.save(root/'tasks'/(flow.key(first)+'.json'), empty)
    flow.save(root/'pending'/(flow.key(first)+'.json'), first)
    data = root/'source'/'data'
    (tmp_path/'probe').rename(data)
    task = p['tasks'][1]
    record = dict(task, status='COLLECTED', report_path=str(data/'report.json'), report_sha256=flow.digest(data/'report.json'))
    flow.save(root/'tasks'/(flow.key(task)+'.json'), record)
    windows_progress = stream.StreamProgress(root, p, 'windows')
    linux_progress = stream.StreamProgress(remote, p, 'linux')
    def windows(): return stream.windows_cycle(root, Sftp(), remote.as_posix(), None, progress=windows_progress)
    assert windows()['status'] == 'TASK_QUARANTINED'
    assert windows()['status'] == 'WAITING_FOR_ACK'
    fake = ScopedFake()
    def importer(*a, **k):
        k.update(transport_factory=lambda _:fake, health=lambda *_:None, cleanup_intermediates=False)
        return run_one(*a, **k)
    assert stream.linux_cycle(remote, root/'plan.json', env, importer, linux_progress)['status'] == 'ACK_PUBLISHED'
    assert windows()['status'] == 'DELIVERY_CONFIRMED'
    assert windows()['status'] == 'WAITING_FOR_COLLECTOR'
    assert not (root/'confirmed'/(flow.key(first)+'.json')).exists()
    assert (root/'pending'/(flow.key(first)+'.json')).exists()
    assert flow.review_pending(str(root), p, first, empty)
    # A normal cycle no longer revisits the old confirmed task.
    assert windows_progress.index == 2


def test_linux_revisits_deferred_index_without_rewinding_cursor(tmp_path):
    p = plan()
    progress = stream.StreamProgress(tmp_path, p, 'linux')
    progress.review(0)
    progress.advance(1)
    assert list(progress.indices(p)) == []
    flow.save(tmp_path/'requests'/(flow.key(p['tasks'][0])+'.json'), {})
    assert list(progress.indices(p)) == [0]
    progress.resolved(0)
    progress.advance(0)
    assert progress.index == 2 and progress.review_count == 0


def test_corrupt_source_is_fatal_not_quarantined(tmp_path):
    from .test_backfill_pipeline import setup
    setup(tmp_path)
    root = tmp_path/'stream'
    seal(root)
    source = root/'source'/'probe'
    source.parent.mkdir(parents=True)
    (tmp_path/'probe').rename(source)
    task = plan()['tasks'][0]
    record = dict(task, status='COLLECTED', report_path=str(source/'report.json'),
                  report_sha256=flow.digest(source/'report.json'))
    flow.save(root/'tasks'/(flow.key(task)+'.json'), record)
    csv = next(source.glob('*.csv'))
    csv.write_bytes(csv.read_bytes()+b'corrupt')
    progress = stream.StreamProgress(root, plan(), 'windows')
    with pytest.raises(ValueError):
        stream.windows_cycle(root, Sftp(), (tmp_path/'remote').as_posix(), None, progress=progress)
    assert progress.index == 0
    assert not (root/'reviews').exists()
    assert not (root/'confirmed').exists()
