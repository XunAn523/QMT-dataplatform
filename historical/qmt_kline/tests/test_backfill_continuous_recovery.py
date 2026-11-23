"""Consolidated recovery checks; no live QMT, SFTP or database operations."""
import errno
import os
from pathlib import Path

import pytest
import httpx

from ..collection import backfill_flow_state as flow
from ..collection import backfill_day_state as day
from ..collection import backfill_day_collector as collector
from ..collection import backfill_retry as retry
from ..importer.clickhouse_daily_adapter import (
    ClickHouseTransportError, ExactReconcileCapabilityError,
    ClickHouseConfig, HttpxClickHouseTransport,
)
from ..delivery.stream_day_runtime import windows_cycle
from ..delivery.backfill_day_protocol import member_payload
from .test_stream_runtime import heartbeat_fixture
from .test_stream_day_runtime import prepared
from .test_backfill_day_batch import run


def banner_failure(cause):
    # Match Paramiko's public exception identity without installing SSH/crypto
    # dependencies into the offline test interpreter.
    ssh_error = type('SSHException', (Exception,), {'__module__': 'paramiko.ssh_exception'})
    try:
        raise cause
    except Exception:
        try:
            raise ssh_error('Error reading SSH protocol banner')
        except Exception as wrapped:
            return wrapped


@pytest.mark.parametrize('cause', [EOFError(), TimeoutError(), ConnectionResetError()])
def test_wrapped_banner_network_failure_is_retryable(cause):
    from ..delivery.stream_heartbeat import transient_network_error
    failure = banner_failure(cause)
    assert retry.retryable(failure)
    assert transient_network_error(failure)


def test_banner_classifier_does_not_hide_security_or_protocol_errors():
    assert not retry.retryable(banner_failure(ValueError('invalid protocol')))
    assert not retry.retryable(banner_failure(PermissionError(errno.EACCES, 'denied')))
    failure = banner_failure(EOFError())
    for name in ('AuthenticationException', 'BadHostKeyException', 'IncompatiblePeer'):
        security_error = type(name, (type(failure),), {'__module__': 'paramiko.ssh_exception'})
        error = security_error('Error reading SSH protocol banner')
        error.__cause__ = EOFError()
        assert not retry.retryable(error)
    error = type(failure)('Error reading SSH protocol banner')
    assert not retry.retryable(error)  # No network evidence.
    error.__context__ = error
    assert not retry.retryable(error)  # Malformed chains cannot loop forever.


def test_interrupted_clickhouse_signature_stream_is_retryable():
    class Response:
        status_code = 200

        def __enter__(self): return self
        def __exit__(self, *_args): return False

        def iter_lines(self):
            yield ''
            raise httpx.RemoteProtocolError(
                'peer closed connection without sending complete message body'
            )

    class Client:
        def stream(self, *_args, **_kwargs): return Response()

    transport = HttpxClickHouseTransport(ClickHouseConfig(), client=Client())
    transport._transport_errors = (httpx.TransportError,)
    with pytest.raises(ClickHouseTransportError, match='signature stream failed') as failure:
        list(transport._iter_actual_signatures(
            ('qmt_history_dev.qmt_kline_1d_raw',), 'sealed-run'))
    assert retry.retryable(failure.value)

    # A ClickHouse/protocol rejection without network evidence still needs review.
    assert not retry.retryable(ClickHouseTransportError('HTTP 400: invalid query'))
    error = ClickHouseTransportError('invalid JSONEachRow')
    error.__cause__ = ValueError('invalid JSON')
    assert not retry.retryable(error)
    error = ExactReconcileCapabilityError('unsupported external table')
    error.__cause__ = httpx.RemoteProtocolError('connection closed')
    assert not retry.retryable(error)


def send_ack(remote, request):
    entries = []
    for member in request['descriptor']['members']:
        payload = member_payload(request, member, 'c' * 64)
        ack = {'payload': payload, 'sha256': flow.canonical(payload)}
        flow.save(remote / 'acks' / (flow.key(member) + '.json'), ack)
        entries.append({'task': flow.key(member), 'sha256': ack['sha256']})
    if request.get('ack_transport') == 'DAY_AGGREGATE_V1':
        hashes = [entry['sha256'] for entry in entries]
        flow.save(remote / 'day_acks' / (request['run_id'] + '.json'), {
            'contract': 'backfill_day_ack_bundle_v1',
            'status': 'DAY_ACKS_PUBLISHED',
            'task_id': request['task_id'],
            'plan_sha256': request['plan_sha256'],
            'date': request['date'],
            'run_id': request['run_id'],
            'request_sha256': flow.canonical(request),
            'receipt_sha256': 'c' * 64,
            'members': len(entries),
            'entries': entries,
            'ack_set_sha256': flow.canonical(sorted(hashes)),
        })


@pytest.mark.parametrize('failure', [ConnectionResetError(), retry.ReplaceBusy(13, 'busy'),
                                     banner_failure(EOFError())])
def test_heartbeat_survives_more_than_five_failed_cycles_then_recovers(tmp_path, monkeypatch, failure):
    heartbeat, remote, _ = heartbeat_fixture(tmp_path)
    tick = heartbeat.tick
    count = [0]
    def interrupted_tick():
        count[0] += 1
        if count[0] <= 7:
            raise failure
        tick()
        heartbeat.stop_event.set()
    heartbeat.tick = interrupted_tick
    class Event:
        stopped = False
        def is_set(self): return self.stopped
        def set(self): self.stopped = True
        def wait(self, seconds): return self.stopped
    heartbeat.stop_event = Event()
    original = flow.save
    def locked_marker(path, value):
        if count[0] <= 7:
            raise retry.ReplaceBusy(13, 'busy')
        original(path, value)
    monkeypatch.setattr(flow, 'save', locked_marker)
    heartbeat.run()
    assert count[0] == 8 and heartbeat.error is None and not heartbeat.waiting
    assert remote['/stream/permit.json']['allowed']
    assert flow.permit_reason(flow.read(tmp_path / 'permit.json'), heartbeat.plan) is None


def test_cleanup_lock_never_completes_day_and_release_resumes(tmp_path, monkeypatch):
    root, remote, plan, tasks, sftp, publisher = prepared(tmp_path)
    cycle = lambda: windows_cycle(root, plan, sftp, remote.as_posix(), publisher)
    cycle()
    request = flow.read(root / 'day_requests' / (tasks[0]['date'] + '.json'))
    send_ack(remote, request)
    original = Path.unlink
    def locked(path, *args, **kwargs):
        if path.suffix == '.csv':
            error = PermissionError(13, 'busy')
            error.winerror = 32
            raise error
        return original(path, *args, **kwargs)
    with monkeypatch.context() as context:
        context.setattr(Path, 'unlink', locked)
        result = cycle()
        assert result['completed_days'] == 0
        assert not day.confirmed_day(root, plan, tasks[0]['date'])
        assert list((root / 'source').rglob('*.csv'))
    result = cycle()
    assert result['completed_days'] == 1
    assert not list((root / 'source').rglob('*.csv'))


def test_isolated_member_is_supplemented_without_republishing_confirmed_member(tmp_path):
    root, remote, plan, tasks, sftp, publisher = prepared(tmp_path)
    sftp.posix_rename = os.replace
    date = tasks[0]['date']
    record = flow.read(root / 'tasks' / (flow.key(tasks[0]) + '.json'))
    csv = next(Path(record['report_path']).parent.glob('*.csv'))
    original = csv.read_bytes()
    csv.write_bytes(original + b'corrupt')
    cycle = lambda: windows_cycle(root, plan, sftp, remote.as_posix(), publisher)
    cycle()
    first = flow.read(root / 'day_requests' / (date + '.json'))
    assert [m['symbol'] for m in first['descriptor']['members']] == [tasks[1]['symbol']]
    send_ack(remote, first)
    cycle()
    csv.write_bytes(original)
    cycle()  # Retain the cleaned first request and open its supplement.
    cycle()
    second = flow.read(root / 'day_requests' / (day.delivery_key(root, date) + '.json'))
    assert second['run_id'] != first['run_id']
    assert [m['symbol'] for m in second['descriptor']['members']] == [tasks[0]['symbol']]
    assert flow.read(remote / 'day_requests' / (date + '.json')) == first
    assert flow.read(remote / 'day_requests' / (second['run_id'] + '.json')) == second
    send_ack(remote, second)
    assert cycle()['completed_days'] == 1


def test_failed_qmt_member_does_not_prevent_other_member_export_and_can_resume(tmp_path, monkeypatch):
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, _, check = args
    root = tmp_path / 'stream'
    day.pin_window(root, plan)
    failed = [True]
    def download(symbol, *args):
        if failed[0] and symbol == tasks[0]['symbol']:
            raise OSError('QMT unavailable')
    from ..collection import backfill_day_batch
    original_acquire = backfill_day_batch.acquire_batch
    monkeypatch.setattr(collector, 'acquire_batch',
                        lambda *a, **k: original_acquire(*a, **dict(k, sleep=lambda _: None)))
    first = collector.collect_day(C, root, plan, tasks[0]['date'], helpers, inspector, download, check)
    assert first['status'] == 'DAY_COLLECTION_PARTIAL'
    assert len(first['members']) == 1 and first['members'][0]['symbol'] == tasks[1]['symbol']
    saved = (root / 'tasks' / (flow.key(tasks[1]) + '.json')).read_bytes()
    failed[0] = False
    result = collector.collect_day(C, root, plan, tasks[0]['date'], helpers, inspector, download, check)
    assert result['status'] == 'DAY_COLLECTED' and len(result['members']) == 2
    assert (root / 'tasks' / (flow.key(tasks[1]) + '.json')).read_bytes() == saved


def test_recovery_never_classifies_integrity_or_auth_as_transient():
    assert retry.retryable(OSError(errno.ENOSPC, 'disk full'))
    assert not retry.retryable(PermissionError(errno.EACCES, 'wrong permissions'))
    assert not retry.retryable(ValueError('ACK identity mismatch'))
