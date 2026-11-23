import json
import ast
from types import SimpleNamespace
import pytest

from ..collection import backfill_day_state as day
from ..collection import backfill_flow_state as flow
from ..collection import prepare_stream_plan as preparer
from ..collection import prepare_remaining_stream_plan as plan_entry


def test_remaining_market_plan_derives_days_without_serialized_tasks(tmp_path):
    dates = ['20240307', '20260904']
    inventory = {
        'status': 'INVENTORY_REQUIRES_REVIEW', 'fixed_end_date': '20260904',
        'completed_symbols': ['600002.SH'],
        'missing_completed_symbols': [],
        'unresolved_metadata': [{'symbol': '301686.SZ', 'status': 'REQUIRES_REVIEW',
                                 'metadata': {'OpenDate': '19700101',
                                              'CreateDate': '20260910'}}],
        'phases': {
            'star': [{'symbol': '688001.SH', 'listed_date': '20200101'}],
            'remaining': [
                {'symbol': '000001.SZ', 'listed_date': '20200101'},
                {'symbol': '600000.SH', 'listed_date': '20200101'},
                {'symbol': '600001.SH', 'listed_date': '20260904'},
                {'symbol': '600002.SH', 'listed_date': '20200101'},
                {'symbol': '920000.BJ', 'listed_date': '20200101'},
            ],
        },
    }

    class Calendar:
        def get_trading_dates(self, *args):
            return dates

    helpers = SimpleNamespace(_validate_calendar_api_dates=lambda raw, *args: raw)
    value = preparer.prepare(Calendar(), inventory, 'remaining_all_v1',
                             'remaining', helpers, completed_after_inventory=(),
                             markets=('SH', 'SZ'), derived_tasks=True,
                             scope_exceptions=plan_entry.SCOPE_EXCEPTIONS)
    assert value['symbols'] == ['000001.SZ', '600000.SH', '600001.SH']
    assert value['task_count'] == 5
    assert 'tasks' not in value
    assert value['scope_exceptions'] == list(plan_entry.SCOPE_EXCEPTIONS)
    path = tmp_path / 'plan.json'
    flow.save(path, value)
    flow.save(str(path) + '.seal', {'sha256': flow.digest(path)})
    plan = flow.load_plan(path)
    assert len(plan['tasks']) == 5
    assert list(plan['tasks']) == [
        {'date': '20240307', 'symbol': '000001.SZ'},
        {'date': '20240307', 'symbol': '600000.SH'},
        {'date': '20260904', 'symbol': '000001.SZ'},
        {'date': '20260904', 'symbol': '600000.SH'},
        {'date': '20260904', 'symbol': '600001.SH'},
    ]
    assert 'tasks' not in json.loads(json.dumps(plan))
    assert flow.contains_task(plan, {'date': '20260904', 'symbol': '600001.SH'})
    assert not flow.contains_task(plan, {'date': '20240307', 'symbol': '600001.SH'})
    window = day.pin_window(str(tmp_path), plan)
    assert window['dates'] == ['20260904', '20240307']
    assert day._tasks(str(tmp_path), plan, '20260904') == list(plan['tasks'])[-3:]
    with pytest.raises(ValueError, match='invalid out-of-range'):
        preparer.prepare(Calendar(), inventory, 'bad_scope', 'remaining', helpers,
                         completed_after_inventory=(), markets=('SH', 'SZ'),
                         derived_tasks=True, scope_exceptions=[dict(
                             plan_entry.SCOPE_EXCEPTIONS[0], issue_date='20260904')])


def test_remaining_qmt_entry_injects_downloader_and_uses_python36(monkeypatch):
    from ..collection import prepare_remaining_stream_plan as plan_entry
    from ..collection import stream_day_remaining_backfill_collector as entry
    from ..collection import stream_day_backfill_collector as collector

    assert plan_entry.TASK_ID == 'remaining_all_v1'
    for module in (plan_entry, entry):
        ast.parse(open(module.__file__, encoding='ascii').read(), feature_version=(3, 6))
    downloader, context = object(), object()
    calls = []
    monkeypatch.setattr(entry, '_RAN', False)
    monkeypatch.setattr(entry, 'download_history_data', downloader, raising=False)
    monkeypatch.setattr(collector, 'run_after_init',
                        lambda c, root, injected: calls.append((c, root, injected)))
    entry.after_init(context)
    assert calls == [(context, entry.STATE_ROOT, downloader)]
