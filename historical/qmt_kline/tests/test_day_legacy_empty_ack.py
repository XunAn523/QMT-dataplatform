"""Replay a pinned day package overlapping an older single-stock empty ACK."""
from copy import deepcopy
from pathlib import Path

import pytest

from ..collection import backfill_day_state as day
from ..collection import backfill_flow_state as flow
from ..contracts.common import ADJUSTMENTS
from ..delivery import stream_backfill_pipeline as stream
from ..delivery.backfill_day_protocol import (
    confirm_member, cleanup_day, publish_day, validate_member_ack)
from ..importer.backfill_current_state_adapter import BackfillScope
from .test_stream_backfill import Sftp
from .test_stream_suspension import setup


def overlapping(tmp_path):
    root, remote, plan, task, record, env = setup(tmp_path)
    stream.windows_cycle(root, Sftp(), remote.as_posix(), None)
    assert stream.linux_cycle(remote, root / 'plan.json', env)[
        'status'] == 'EMPTY_ACK_PUBLISHED'
    ack = flow.read(remote / 'acks' / (flow.key(task) + '.json'))
    member = dict(task, report_sha256=record['report_sha256'],
                  collection_completed_at='2024-03-07T15:01:00+08:00',
                  empty_routes=sorted(p + '_' + a for p in flow.plan_periods(plan)
                                      for a in ADJUSTMENTS), missing_routes=[])
    descriptor = dict(contract='backfill_day_delivery_v1', task_id=plan['task_id'],
                      plan_sha256=flow.canonical(plan), date=task['date'], members=[member])
    source_sha = flow.canonical(descriptor)
    request = dict(contract='backfill_day_request_v1', task_id=plan['task_id'],
                   plan_sha256=flow.canonical(plan), date=task['date'],
                   descriptor=descriptor, source_sha256=source_sha,
                   run_id='backfill_' + task['date'] + '_' + source_sha[:16])
    delivery = root / 'delivery' / 'days' / 'ready' / request['run_id']
    flow.save(delivery / 'manifest.json', {'source_manifest_sha256': source_sha})
    request['manifest_sha256'] = flow.digest(delivery / 'manifest.json')
    flow.save(root / 'day_requests' / (task['date'] + '.json'), request)
    day.pin_window(root, plan)
    day.reserve_day(root, plan, task['date'])
    return root, remote, plan, task, record, request, member, ack


def test_old_empty_ack_confirms_pinned_day_and_cleanup_resumes(tmp_path):
    root, remote, plan, task, record, request, member, ack = overlapping(tmp_path)
    for _ in range(2):
        confirm_member(root, plan, request, task, ack)
    assert cleanup_day(root, plan, request)
    assert cleanup_day(root, plan, request)
    assert not Path(record['report_path']).exists()
    assert flow.read(root / 'confirmed' / (flow.key(task) + '.json')) == ack
    assert flow.read(root / 'cleanup' / (flow.key(task) + '.json'))['files'] == []
    assert day.confirmed_day(str(root), plan, task['date'])


@pytest.mark.parametrize('change', ['nonempty', 'missing', 'report', 'checksum', 'run'])
def test_empty_compatibility_does_not_accept_different_evidence(tmp_path, change):
    root, remote, plan, task, record, request, member, ack = overlapping(tmp_path)
    member, ack = deepcopy(member), deepcopy(ack)
    if change == 'nonempty':
        member['empty_routes'].pop()
    elif change == 'missing':
        member['missing_routes'] = [member['empty_routes'].pop()]
    elif change == 'report':
        member['report_sha256'] = 'f' * 64
    elif change == 'checksum':
        ack['sha256'] = 'f' * 64
    else:
        ack['payload']['status'] = 'BACKFILL_VERIFIED'
        ack['payload'].pop('kind')
        ack['sha256'] = flow.canonical(ack['payload'])
    with pytest.raises(ValueError):
        validate_member_ack(plan, request, member, ack)
    assert not (root / 'confirmed' / (flow.key(task) + '.json')).exists()


def test_linux_day_fanout_preserves_verified_legacy_empty_ack(tmp_path):
    root, remote, plan, task, record, request, member, ack = overlapping(tmp_path)
    scope = BackfillScope(task['date'], (task['symbol'],), flow.plan_periods(plan))
    receipt = dict(status='BACKFILL_VERIFIED', run_id=request['run_id'],
                   manifest_sha256=request['manifest_sha256'], scope=scope.evidence(),
                   audit={'status': 'PASS', 'ack_eligible': True})
    receipt_path = remote / 'receipts' / (request['run_id'] + '.json')
    flow.save(receipt_path, receipt)
    flow.save(remote / 'day_verified' / (request['run_id'] + '.json'),
              dict(request=request, receipt=receipt, receipt_sha256=flow.digest(receipt_path)))
    result = publish_day(remote, plan, request, root / 'unused', {},
                         importer=lambda *a, **k: pytest.fail('verified replay must not reimport'))
    assert result['status'] == 'DAY_ACKS_PUBLISHED'
    assert flow.read(remote / 'acks' / (flow.key(task) + '.json')) == ack
