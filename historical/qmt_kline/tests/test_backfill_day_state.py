import ast
from pathlib import Path

import pytest

from ..collection import backfill_day_state as day
from ..collection import backfill_flow_state as flow
from .test_stream_backfill import plan


def many_days():
    value = plan()
    dates = ['202403%02d' % n for n in range(7, 30)] + ['20260904']
    value['listed_dates'] = {'600584.SH': '20000101'}
    value['calendars'] = {'SH': dates}
    value['tasks'] = [dict(date=d, symbol='600584.SH') for d in dates]
    return value


def ack(root, value, task):
    record = dict(task, report_sha256='a' * 64)
    payload = dict(flow.identity(value, task, record['report_sha256']),
                   status='BACKFILL_VERIFIED', run_id='backfill_' + task['date'] + '_' + 'a' * 16,
                   manifest_sha256='b' * 64, receipt_sha256='c' * 64)
    name = flow.key(task) + '.json'
    flow.save(root / 'tasks' / name, record)
    flow.save(root / 'confirmed' / name, {'payload': payload, 'sha256': flow.canonical(payload)})


def test_legacy_acceptance_window_migrates_to_all_frozen_dates(tmp_path):
    value = many_days()
    first = day.pin_window(tmp_path, value)
    assert len(first['dates']) == 24
    assert len(flow.read(tmp_path / 'day_window.json')['dates']) == 20
    assert len(day.runtime_window(tmp_path, value)['dates']) == 24
    assert day.runtime_window(tmp_path, value)['dates'][0] == max(first['dates'])
    assert day.runtime_window(tmp_path, value)['dates'][-1] == min(first['dates'])
    assert first['batch_days'] == 20
    assert day.pin_window(tmp_path, value) == first
    with pytest.raises(ValueError, match='evidence changed'):
        day.pin_window(tmp_path, value, 21)
    assert day.reserve_day(tmp_path, value, value['tasks'][20]['date'])[
        'status'] == 'DAY_RESERVED'


def test_old_ascending_window_evidence_runs_newest_first(tmp_path):
    value = many_days()
    all_dates = sorted(set(task['date'] for task in value['tasks']))
    flow.save(tmp_path / 'day_window.json', {
        'contract': 'backfill_day_window_v1', 'task_id': value['task_id'],
        'plan_sha256': flow.canonical(value), 'day_limit': 20,
        'max_pending_days': 10, 'dates': all_dates[:20]})
    flow.save(tmp_path / 'day_rolling_window.json', {
        'contract': 'backfill_day_rolling_window_v2', 'task_id': value['task_id'],
        'plan_sha256': flow.canonical(value), 'batch_days': 20,
        'max_pending_days': 10, 'dates': all_dates})
    runtime = day.runtime_window(tmp_path, value)
    assert runtime['dates'] == sorted(all_dates, reverse=True)
    assert flow.read(tmp_path / 'day_window.json')['dates'] == all_dates[:20]
    assert flow.read(tmp_path / 'day_rolling_window.json')['dates'] == all_dates


def test_sealed_plan_builds_one_date_index(tmp_path):
    value = many_days()
    day.pin_window(tmp_path, value)
    sealed = flow.SealedPlan(value)
    sealed.content_sha256 = flow.canonical(value)
    day._DAY_TASK_INDEX_CACHE.clear()
    assert day._tasks(tmp_path, sealed, value['tasks'][0]['date'])
    index = day._DAY_TASK_INDEX_CACHE[flow.canonical(sealed)]
    assert len(index) == 24
    assert day._tasks(tmp_path, sealed, value['tasks'][23]['date'])
    assert day._DAY_TASK_INDEX_CACHE[flow.canonical(sealed)] is index


def test_ten_partial_days_block_eleventh_until_validated_ack(tmp_path):
    value = many_days()
    day.pin_window(tmp_path, value)
    for task in value['tasks'][:10]:
        assert day.reserve_day(tmp_path, value, task['date'])['status'] == 'DAY_RESERVED'
    assert day.reserve_day(tmp_path, value, value['tasks'][10]['date'])['reason'] == 'BACKLOG_DAYS'
    assert day.reserve_day(tmp_path, value, value['tasks'][0]['date'])['status'] == 'DAY_RESERVED'
    assert day.confirm_day(tmp_path, value, value['tasks'][0]['date'])['status'] == 'WAITING_FOR_DAY_MEMBERS'
    ack(tmp_path, value, value['tasks'][0])
    assert day.confirm_day(tmp_path, value, value['tasks'][0]['date'])['status'] == 'DAY_MEMBERS_VERIFIED'
    assert day.reserve_day(tmp_path, value, value['tasks'][10]['date'])['status'] == 'DAY_RESERVED'


def test_review_only_days_do_not_consume_ack_pipeline_slots(tmp_path):
    value = many_days()
    day.pin_window(tmp_path, value)
    for task in value['tasks'][:10]:
        day.reserve_day(tmp_path, value, task['date'])
        record = dict(task, status='QUALITY_REQUIRES_REVIEW',
                      report_sha256='a' * 64)
        flow.save(tmp_path / 'tasks' / (flow.key(task) + '.json'), record)
        review = dict(flow.identity(value, task, record['report_sha256']),
                      status='REVIEW_REQUIRED', reason='isolated', details={})
        flow.save(tmp_path / 'reviews' / (flow.key(task) + '.json'), review)
    assert day.reserve_day(tmp_path, value, value['tasks'][10]['date'])[
        'status'] == 'DAY_RESERVED'


def test_existing_ack_skips_without_source_files(tmp_path):
    value = plan()
    day.pin_window(tmp_path, value)
    task = value['tasks'][0]
    ack(tmp_path, value, task)
    assert day.remaining_tasks(tmp_path, value, task['date']) == []


def test_forged_or_changed_ack_never_releases_day(tmp_path):
    value = plan()
    day.pin_window(tmp_path, value)
    task = value['tasks'][0]
    day.reserve_day(tmp_path, value, task['date'])
    ack(tmp_path, value, task)
    day.confirm_day(tmp_path, value, task['date'])
    path = tmp_path / 'confirmed' / (flow.key(task) + '.json')
    saved = flow.read(path)
    saved['payload']['receipt_sha256'] = 'd' * 64
    saved['sha256'] = flow.canonical(saved['payload'])
    flow.save(path, saved)
    with pytest.raises(ValueError, match='no longer matches'):
        day.confirmed_day(tmp_path, value, task['date'])


def test_invalid_member_status_prevents_confirmation(tmp_path):
    value = plan()
    day.pin_window(tmp_path, value)
    task = value['tasks'][0]
    day.reserve_day(tmp_path, value, task['date'])
    ack(tmp_path, value, task)
    path = tmp_path / 'confirmed' / (flow.key(task) + '.json')
    saved = flow.read(path)
    saved['payload']['status'] = 'COLLECTED'
    saved['sha256'] = flow.canonical(saved['payload'])
    flow.save(path, saved)
    with pytest.raises(ValueError, match='not verified'):
        day.confirm_day(tmp_path, value, task['date'])
    assert not (tmp_path / 'day_confirmed' / (task['date'] + '.json')).exists()


def test_day_state_python36_ascii():
    ast.parse(Path(day.__file__).read_bytes().decode('ascii'), feature_version=(3, 6))


def test_missing_one_of_two_members_blocks_whole_day(tmp_path):
    from .test_backfill_day_batch import two_symbol_plan
    value = two_symbol_plan()
    day.pin_window(tmp_path, value)
    task = value['tasks'][0]
    day.reserve_day(tmp_path, value, task['date'])
    ack(tmp_path, value, task)
    assert day.confirm_day(tmp_path, value, task['date'])['status'] == 'WAITING_FOR_DAY_MEMBERS'
    ack(tmp_path, value, value['tasks'][1])
    assert day.confirm_day(tmp_path, value, task['date'])['members'] == 2


def test_sealed_plan_day_members_are_cached_but_returned_as_copies(tmp_path):
    value = many_days()
    flow.save(tmp_path / 'plan.json', value)
    flow.save(tmp_path / 'plan.json.seal', {'sha256': flow.digest(tmp_path / 'plan.json')})
    sealed = flow.load_plan(tmp_path / 'plan.json')
    day.pin_window(tmp_path, sealed)
    first = day._tasks(tmp_path, sealed, sealed['tasks'][0]['date'])
    first[0]['symbol'] = 'CHANGED'
    assert day._tasks(tmp_path, sealed, sealed['tasks'][0]['date'])[0]['symbol'] == '600584.SH'
