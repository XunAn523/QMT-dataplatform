from pathlib import Path

from ..collection import backfill_day_collector as collector
from ..collection import backfill_day_state as day
from ..collection import backfill_flow_state as flow
from ..contracts.common import atomic_json, read_json, sha256_file
from ..delivery.backfill_day_delivery import prepare_day
from ..delivery.backfill_day_protocol import (publish_day, confirm_member,
                                               cleanup_day, member_payload,
                                               validate_day_ack_bundle)
from .test_backfill_day_batch import run


def test_day_import_once_and_fans_out_verified_member_acks(tmp_path):
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    windows = tmp_path / 'stream'
    day.pin_window(windows, plan)
    collector.collect_day(C, windows, plan, tasks[0]['date'], helpers,
                          inspector, downloader, check)
    delivery, request = prepare_day(windows, plan, tasks[0]['date'])
    linux = tmp_path / 'linux'
    calls = []
    def importer(path, scope, environ, **kwargs):
        calls.append(scope)
        receipt = {'status': 'BACKFILL_VERIFIED', 'run_id': request['run_id'],
                   'manifest_sha256': request['manifest_sha256'],
                   'scope': scope.evidence(), 'audit': {'status': 'PASS', 'ack_eligible': True}}
        receipt_path = linux / 'receipts' / (request['run_id'] + '.json')
        atomic_json(receipt_path, receipt)
        return {**receipt, 'receipt_path': str(receipt_path),
                'receipt_sha256': sha256_file(receipt_path)}
    result = publish_day(linux, plan, request, delivery, {}, importer=importer)
    assert result['status'] == 'DAY_ACKS_PUBLISHED'
    assert len(calls) == 1
    for task in tasks[:2]:
        ack = read_json(linux / 'acks' / (task['date'] + '_' + task['symbol'] + '.json'))
        assert ack['payload']['status'] == 'BACKFILL_DAY_VERIFIED'
    bundle = read_json(linux / 'day_acks' / (request['run_id'] + '.json'))
    assert len(validate_day_ack_bundle(plan, request, bundle)) == len(
        request['descriptor']['members'])
    assert all(set(entry) == {'task', 'sha256'} for entry in bundle['entries'])
    altered = dict(bundle, entries=[dict(entry) for entry in bundle['entries']])
    altered['entries'][0]['sha256'] = '0' * 64
    import pytest
    with pytest.raises(ValueError, match='member hash changed'):
        validate_day_ack_bundle(plan, request, altered)
    assert publish_day(linux, plan, request, delivery, {}, importer=importer) == result
    assert len(calls) == 1


def test_partial_day_request_binds_period_scope_into_ack(tmp_path):
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    plan['periods'] = ['1m']
    windows = tmp_path / 'stream'
    day.pin_window(windows, plan)
    collector.collect_day(C, windows, plan, tasks[0]['date'], helpers,
                          inspector, downloader, check)
    delivery, request = prepare_day(windows, plan, tasks[0]['date'])
    linux = tmp_path / 'linux'
    calls = []
    def importer(path, scope, environ, **kwargs):
        calls.append(scope)
        receipt = {'status': 'BACKFILL_VERIFIED', 'run_id': request['run_id'],
                   'manifest_sha256': request['manifest_sha256'],
                   'scope': scope.evidence(), 'audit': {'status': 'PASS', 'ack_eligible': True}}
        receipt_path = linux / 'receipts' / (request['run_id'] + '.json')
        atomic_json(receipt_path, receipt)
        return {**receipt, 'receipt_path': str(receipt_path),
                'receipt_sha256': sha256_file(receipt_path)}
    assert publish_day(linux, plan, request, delivery, {}, importer=importer)[
        'status'] == 'DAY_ACKS_PUBLISHED'
    assert calls[0].evidence()['periods'] == ['1m']


def test_forged_replay_proof_does_not_publish_acks(tmp_path):
    import pytest
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    windows = tmp_path / 'stream'
    day.pin_window(windows, plan)
    collector.collect_day(C, windows, plan, tasks[0]['date'], helpers,
                          inspector, downloader, check)
    delivery, request = prepare_day(windows, plan, tasks[0]['date'])
    linux = tmp_path / 'linux'
    receipt = {'status': 'FAILED', 'run_id': request['run_id'],
               'manifest_sha256': request['manifest_sha256'],
               'scope': {'bad': True}, 'audit': {'status': 'PASS', 'ack_eligible': True}}
    receipt_path = linux / 'receipts' / (request['run_id'] + '.json')
    atomic_json(receipt_path, receipt)
    atomic_json(linux / 'day_verified' / (request['run_id'] + '.json'),
                {'request': request, 'receipt': receipt,
                 'receipt_sha256': sha256_file(receipt_path)})
    with pytest.raises(ValueError, match='not verified'):
        publish_day(linux, plan, request, delivery, {}, importer=lambda *a, **k: None)
    assert not (linux / 'acks').exists()


def test_qmt_day_ack_validator_is_python36_ascii():
    import ast
    from pathlib import Path
    from ..collection import backfill_day_ack
    ast.parse(Path(backfill_day_ack.__file__).read_bytes().decode('ascii'),
              feature_version=(3, 6))


def test_member_ack_cleans_owned_csv_then_whole_day_delivery(tmp_path, monkeypatch):
    from ..delivery import backfill_day_protocol as protocol
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    windows = tmp_path / 'stream'
    day.pin_window(windows, plan)
    collector.collect_day(C, windows, plan, tasks[0]['date'], helpers,
                          inspector, downloader, check)
    delivery, request = prepare_day(windows, plan, tasks[0]['date'])
    linux = tmp_path / 'linux'
    def importer(path, scope, environ, **kwargs):
        receipt = {'status': 'BACKFILL_VERIFIED', 'run_id': request['run_id'],
                   'manifest_sha256': request['manifest_sha256'],
                   'scope': scope.evidence(), 'audit': {'status': 'PASS', 'ack_eligible': True}}
        receipt_path = linux / 'receipts' / (request['run_id'] + '.json')
        atomic_json(receipt_path, receipt)
        return {**receipt, 'receipt_path': str(receipt_path),
                'receipt_sha256': sha256_file(receipt_path)}
    publish_day(linux, plan, request, delivery, {}, importer=importer)
    first_report = read_json(windows / 'tasks' / (tasks[0]['date'] + '_' + tasks[0]['symbol'] + '.json'))
    first_csv = next(Path(first_report['report_path']).parent.glob('*.csv'))
    validation_calls = []
    original_validate = protocol.validate_request
    def validate_once(*args):
        validation_calls.append(1)
        return original_validate(*args)
    monkeypatch.setattr(protocol, 'validate_request', validate_once)
    shared_cache = {}
    for task in tasks[:2]:
        ack = read_json(linux / 'acks' / (task['date'] + '_' + task['symbol'] + '.json'))
        confirm_member(windows, plan, request, task, ack, source_cache=shared_cache)
    assert len(validation_calls) == 1
    assert not first_csv.exists()
    assert Path(first_report['report_path']).exists()
    assert cleanup_day(windows, plan, request)
    assert not Path(first_report['report_path']).exists()
    assert read_json(windows / 'day_source_cleanup' / (tasks[0]['date'] + '.json'))[
        'status'] == 'CLEANED'
    assert not any(delivery.iterdir())
    assert not Path(first_report['report_path']).parent.exists()
    compacted = read_json(windows / 'day_source_cleanup' / (tasks[0]['date'] + '.json'))
    assert compacted['status'] == 'CLEANED'
    assert len(compacted['sources']) == 1
    compact_ack = read_json(windows / 'confirmed' / (flow.key(tasks[0]) + '.json'))
    assert compact_ack['contract'] == flow.COMPACT_CONFIRMATION_CONTRACT
    assert flow.confirmed(windows, plan, tasks[0], first_report)
    assert cleanup_day(windows, plan, request)
    # Completed-day checks use the compact proof and no longer reopen every
    # member task/ACK on each collector and sender cycle.
    (windows / 'confirmed' / (flow.key(tasks[0]) + '.json')).unlink()
    assert day.confirmed_day(windows, plan, tasks[0]['date'])


def test_data_delivery_cleanup_waits_for_separate_empty_member_ack(tmp_path):
    from .test_backfill_day_state import ack as save_other_ack
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    windows = tmp_path / 'stream'
    day.pin_window(windows, plan)
    collector.collect_day(C, windows, plan, tasks[0]['date'], helpers,
                          inspector, downloader, check)
    delivery, full_request = prepare_day(windows, plan, tasks[0]['date'])
    member = full_request['descriptor']['members'][0]
    descriptor = dict(full_request['descriptor'], members=[member])
    source_sha = flow.canonical(descriptor)
    request = dict(full_request, descriptor=descriptor, source_sha256=source_sha,
                   run_id='backfill_' + tasks[0]['date'] + '_' + source_sha[:16])
    # This fixture models a one-member pinned package plus a separate empty ACK.
    flow.save(windows / 'day_requests' / (tasks[0]['date'] + '.json'), request)
    renamed_delivery = delivery.parent / request['run_id']
    delivery.rename(renamed_delivery)
    payload = member_payload(request, member, 'c' * 64)
    confirm_member(windows, plan, request, member,
                   {'payload': payload, 'sha256': flow.canonical(payload)})
    assert cleanup_day(windows, plan, request) is False
    assert not (windows / 'day_confirmed' / (tasks[0]['date'] + '.json')).exists()
    save_other_ack(windows, plan, tasks[1])
    assert cleanup_day(windows, plan, request) is True
    assert day.confirmed_day(windows, plan, tasks[0]['date'])
