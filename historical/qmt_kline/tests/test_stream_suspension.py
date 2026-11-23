import ast
import json
from pathlib import Path

import pytest

from ..collection import backfill_flow_state as flow
from ..collection import backfill_suspension as suspension
from ..delivery import stream_backfill_pipeline as stream
from .test_stream_backfill import Sftp
from ..importer.linux_daily_inbox_cli import _new_queue


def setup(tmp_path):
    root, remote = tmp_path / 'local', tmp_path / 'remote'
    task = {'date': '20240307', 'symbol': '688027.SH'}
    plan = {'contract': flow.CONTRACT, 'task_id': 'empty_test',
            'start_date': '20240307', 'end_date': '20260904',
            'symbols': ['688027.SH'], 'listed_dates': {'688027.SH': '20200101'},
            'calendars': {'SH': ['20240307', '20260904']},
            'tasks': [task, dict(task, date='20260904')]}
    flow.save(root / 'plan.json', plan)
    flow.save(root / 'plan.json.seal', {'sha256': flow.digest(root / 'plan.json')})
    report = {'symbol': task['symbol'], 'target_date': task['date'],
              'status': 'PROBE_COMPLETE_REQUIRES_REVIEW', 'total_rows': 0, 'total_bytes': 0,
              'historical_calendar': {'000001.SH': ['20240307']},
              'routes': [dict(route=p+'_'+a, symbol=task['symbol'], rows=0,
                              empty=[task['symbol']], missing=[], schema=None, first=None, last=None)
                         for p in ('1m', '5m', '15m', '30m', '1h', '1d')
                         for a in ('none', 'qfq', 'hfq')]}
    source = root / 'source' / 'empty' / 'report.json'
    flow.save(source, report)
    record = dict(task, status='EMPTY_REQUIRES_REVIEW', report_path=str(source),
                  report_sha256=flow.digest(source))
    flow.save(root / 'tasks' / (flow.key(task)+'.json'), record)
    flow.save(root / 'pending' / (flow.key(task)+'.json'), task)
    queue, incoming = tmp_path / 'queue.json', tmp_path / 'daily'
    incoming.mkdir()
    flow.save(queue, _new_queue())
    env = {'QMT_DAILY_LINUX_QUEUE_FILE': str(queue), 'QMT_DAILY_LINUX_INCOMING_ROOT': str(incoming)}
    return root, remote, plan, task, record, env


def test_empty_roundtrip_no_database_and_interrupted_cleanup(tmp_path, monkeypatch):
    root, remote, plan, task, record, env = setup(tmp_path)
    def windows():
        return stream.windows_cycle(root, Sftp(), remote.as_posix(), None)
    def linux():
        return stream.linux_cycle(remote, root/'plan.json', env,
                                  importer=lambda *a, **k: pytest.fail('no database import'))
    before = Path(record['report_path']).read_bytes()
    assert windows()['status'] == 'WAITING_FOR_ACK'
    assert linux()['status'] == 'EMPTY_ACK_PUBLISHED'
    assert linux()['status'] == 'WAITING_FOR_DELIVERY'
    original = stream.cleanup
    monkeypatch.setattr(stream, 'cleanup', lambda *a: (_ for _ in ()).throw(OSError('interrupted')))
    with pytest.raises(OSError):
        windows()
    assert flow.confirmed(str(root), plan, task, record)
    monkeypatch.setattr(stream, 'cleanup', original)
    assert windows()['status'] == 'CLEANED'
    assert windows()['status'] == 'WAITING_FOR_COLLECTOR'
    assert Path(record['report_path']).read_bytes() == before
    assert flow.read(root/'tasks'/(flow.key(task)+'.json')) == record
    assert not list((root/'pending').glob('*.json'))
    ack = flow.read(root/'confirmed'/(flow.key(task)+'.json'))
    assert ack['payload']['status'] == 'BACKFILL_EMPTY_VERIFIED'
    assert ack['payload']['database_written'] is False
    ack['payload']['status'] = 'BACKFILL_VERIFIED'
    ack['sha256'] = flow.canonical(ack['payload'])
    with pytest.raises(ValueError):
        flow.validate_ack(ack, flow.identity(plan, task, record['report_sha256']))


@pytest.mark.parametrize('mode', ['stale', 'daily', 'partial'])
def test_empty_ack_respects_daily(tmp_path, mode):
    root, remote, plan, task, record, env = setup(tmp_path)
    stream.windows_cycle(root, Sftp(), remote.as_posix(), None)
    if mode == 'stale':
        permit = flow.read(remote/'permit.json')
        flow.save(remote/'permit.json', dict(permit, updated_epoch=0))
    elif mode == 'daily':
        queue = _new_queue()
        queue['runs']['daily'] = {'status': 'READY_FOR_PREFLIGHT'}
        flow.save(env['QMT_DAILY_LINUX_QUEUE_FILE'], queue)
    else:
        (Path(env['QMT_DAILY_LINUX_INCOMING_ROOT'])/'upload.partial').mkdir()
    assert stream.linux_cycle(remote, root/'plan.json', env)['status'] == 'WAITING_FOR_DAILY'
    assert not list((remote/'acks').glob('*.json'))


@pytest.mark.parametrize('change', ['evidence', 'source', 'nonempty', 'routes', 'symbol', 'date'])
def test_empty_rejects_bad_evidence(tmp_path, change):
    root, remote, plan, task, record, env = setup(tmp_path)
    value = suspension.request(plan, task, record)
    if change == 'evidence':
        value['evidence'] = dict(value['evidence'], end_date='20240312')
    elif change == 'source':
        value['source_text'] += ' '
    elif change in ('symbol', 'date'):
        value[change] = '688028.SH' if change == 'symbol' else '20240312'
    else:
        report = json.loads(value['source_text'])
        if change == 'nonempty':
            report['routes'][0]['file'] = 'hidden.csv'
        else:
            report['routes'].pop()
        with pytest.raises(ValueError):
            suspension.validate_empty(json.dumps(report), task)
        return
    with pytest.raises(ValueError):
        suspension.validate_request(value)


def test_suspension_module_python36_ascii():
    ast.parse(Path(suspension.__file__).read_bytes().decode('ascii'), feature_version=(3, 6))


def test_reviewed_empty_accepts_day_batch_source_report(tmp_path):
    root, remote, plan, task, record, env = setup(tmp_path)
    source = Path(record['report_path'])
    report = flow.read(source)
    # Day-batch reports bind one completed symbol but intentionally omit the
    # legacy single-probe aggregate counters and historical calendar snapshot.
    report.pop('total_rows')
    report.pop('total_bytes')
    report.pop('historical_calendar')
    report.update(symbols=[task['symbol']], completed_symbols=[task['symbol']])
    flow.save(source, report)
    record['report_sha256'] = flow.digest(source)

    request = suspension.request(plan, task, record)
    suspension.validate_request(request)


@pytest.mark.parametrize('change', ['member', 'partial_legacy'])
def test_reviewed_empty_rejects_malformed_day_batch_source_report(tmp_path, change):
    root, remote, plan, task, record, env = setup(tmp_path)
    source = Path(record['report_path'])
    report = flow.read(source)
    report.pop('total_rows')
    report.pop('total_bytes')
    report.pop('historical_calendar')
    report.update(symbols=[task['symbol']], completed_symbols=[task['symbol']])
    if change == 'member':
        report['completed_symbols'] = []
    else:
        report['total_rows'] = 0
    flow.save(source, report)
    record['report_sha256'] = flow.digest(source)

    with pytest.raises(ValueError, match='suspension source report'):
        suspension.request(plan, task, record)


def test_windows_unknown_empty_is_quarantined_without_ack(tmp_path, monkeypatch):
    root, remote, plan, task, record, env = setup(tmp_path)
    monkeypatch.setattr(suspension, 'evidence_for', lambda task: None)
    assert stream.windows_cycle(root, Sftp(), remote.as_posix(), None)['status'] == 'TASK_QUARANTINED'
    assert not list((remote/'requests').glob('*.json'))


def test_linux_independently_refuses_changed_registry(tmp_path, monkeypatch):
    root, remote, plan, task, record, env = setup(tmp_path)
    stream.windows_cycle(root, Sftp(), remote.as_posix(), None)
    monkeypatch.setattr(suspension, 'evidence_for', lambda task: None)
    with pytest.raises(ValueError, match='locally approved'):
        stream.linux_cycle(remote, root/'plan.json', env)
    assert not list((remote/'acks').glob('*.json'))


def test_windows_daily_protection_blocks_empty_request(tmp_path):
    root, remote, plan, task, record, env = setup(tmp_path)
    result = stream.windows_cycle(root, Sftp(), remote.as_posix(), 'DAILY_PENDING')
    assert result['status'] == 'PAUSED'
    assert not list((remote/'requests').glob('*.json'))
