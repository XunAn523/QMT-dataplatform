import ast
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from ..collection import backfill_day_state
from ..collection import backfill_day_collector
from ..collection import backfill_flow_state as flow
from ..collection import daily_incremental_collector
from ..collection import stream_backfill_collector
from ..collection import backfill_shared_source
from ..collection import stream_day_backfill_collector as strategy
from .test_stream_backfill import plan


def test_strategy_fixed_safety_limits_and_python36_ascii():
    assert strategy.DAY_LIMIT == 20
    assert strategy.MAX_PENDING_DAYS == 10
    assert strategy.MAX_SPOOL_BYTES == 20 * 1024**3
    assert strategy.MIN_FREE_BYTES == 100 * 1024**3
    assert strategy.REQUIRED_RUNTIME == 'stream_runtime_v6'
    assert strategy.REQUIRED_DAY_RUNTIME == 'backfill_day_runtime_v4'
    ast.parse(Path(strategy.__file__).read_bytes().decode('ascii'), feature_version=(3, 6))


def test_beijing_entrypoints_are_isolated_and_python36_ascii():
    from ..collection import prepare_bj_stream_plan as plan_entry
    from ..collection import stream_day_bj_backfill_collector as collector_entry

    assert plan_entry.TASK_ID == 'bj_v1'
    from ..collection import prepare_stream_plan as preparer
    assert preparer.PREPARER_VERSION == 'stream_plan_preparer_v2'
    assert collector_entry.STATE_ROOT.endswith(
        os.path.join('runtime', 'backfill_stream', 'bj_v1'))
    for module in (plan_entry, collector_entry):
        source = Path(module.__file__).read_bytes().decode('ascii')
        ast.parse(source, feature_version=(3, 6))


def test_beijing_entry_passes_qmt_downloader_to_shared_collector(monkeypatch):
    from ..collection import stream_day_bj_backfill_collector as entry

    downloader = object()
    calls = []
    monkeypatch.setattr(entry, '_RAN', False)
    monkeypatch.setattr(entry, 'download_history_data', downloader, raising=False)
    monkeypatch.setattr(strategy, 'run_after_init',
                        lambda context, root, injected: calls.append(
                            (context, root, injected)))

    context = object()
    entry.after_init(context)

    assert calls == [(context, entry.STATE_ROOT, downloader)]


def test_new_day_uses_switch_only_with_sender_capability(tmp_path, monkeypatch):
    value = plan()
    date = value['calendars']['SH'][0]
    monkeypatch.setattr(flow, 'load_plan', lambda path: value)
    monkeypatch.setattr(backfill_day_state, 'pin_window', lambda *args: {'dates': [date]})
    monkeypatch.setattr(backfill_day_state, 'confirmed_day', lambda *args: False)
    monkeypatch.setattr(stream_backfill_collector, 'observe_calendar', lambda *args: None)
    monkeypatch.setattr(flow, 'permit_reason', lambda *args: None)
    monkeypatch.setattr(daily_incremental_collector, '_windows_resources', lambda: ({
        'available_memory_bytes': 100 * 1024**3, 'current_working_set_bytes': 1}, []))
    monkeypatch.setattr(strategy.shutil, 'disk_usage',
                        lambda path: SimpleNamespace(free=200 * 1024**3))
    permit = {'task_id': value['task_id'], 'plan_sha256': flow.canonical(value),
              'source_formats': [backfill_shared_source.FORMAT]}
    flow.save(tmp_path / 'permit.json', permit)
    backfill_shared_source.set_enabled(tmp_path, value, True)
    observed = []
    def collect(*args, **kwargs):
        observed.append(kwargs.get('source_format'))
        raise RuntimeError('stop test')
    monkeypatch.setattr(backfill_day_collector, 'collect_day', collect)
    with pytest.raises(RuntimeError, match='stop test'):
        strategy.collect(None, None, state_root=str(tmp_path))
    assert observed == [backfill_shared_source.FORMAT]


def test_fatal_collector_exit_is_visible_and_timestamped(tmp_path, monkeypatch):
    value = plan()
    monkeypatch.setattr(flow, 'load_plan', lambda path: value)
    monkeypatch.setattr(backfill_day_state, 'pin_window', lambda *args: {'dates': []})
    monkeypatch.setattr(stream_backfill_collector, 'observe_calendar',
                        lambda *args: (_ for _ in ()).throw(ValueError('broken')))
    with pytest.raises(ValueError, match='broken'):
        strategy.collect(None, None, state_root=str(tmp_path))
    status = flow.read(tmp_path/'collector_status.json')
    assert status['status'] == 'STOPPED_ERROR'
    assert status['reason'] == 'ValueError'
    assert isinstance(status['updated_epoch'], float)


def test_collector_does_not_rebuild_sender_day_confirmations(tmp_path, monkeypatch):
    value = plan()
    dates = value['calendars']['SH'][:2]
    monkeypatch.setattr(flow, 'load_plan', lambda path: value)
    monkeypatch.setattr(backfill_day_state, 'pin_window',
                        lambda *args: {'dates': dates})
    monkeypatch.setattr(stream_backfill_collector, 'observe_calendar', lambda *args: None)
    monkeypatch.setattr(daily_incremental_collector, '_windows_resources', lambda: ({
        'available_memory_bytes': 100 * 1024**3,
        'current_working_set_bytes': 1,
    }, []))
    monkeypatch.setattr(strategy.shutil, 'disk_usage',
                        lambda path: SimpleNamespace(free=200 * 1024**3))
    flow.save(tmp_path / 'permit.json', {})
    monkeypatch.setattr(flow, 'permit_reason', lambda *args: None)
    for date in dates:
        flow.save(tmp_path / 'day_reserved' / (date + '.json'), {})
    flow.save(tmp_path / 'day_confirmed' / (dates[0] + '.json'), {})
    calls = []
    monkeypatch.setattr(backfill_day_state, 'confirmed_day',
                        lambda root, plan, date: date == dates[0])
    monkeypatch.setattr(backfill_day_state, 'confirm_day',
                        lambda root, plan, date: calls.append(date))
    completed = []
    def collect(*args, **kwargs):
        completed.append(set(kwargs['completed_dates']))
        raise RuntimeError('stop test')
    monkeypatch.setattr(backfill_day_collector, 'collect_day', collect)
    with pytest.raises(RuntimeError, match='stop test'):
        strategy.collect(None, None, state_root=str(tmp_path))
    assert calls == []
    assert completed == [{dates[0]}]


def test_short_qmt_calls_share_one_second_coordination_sample(tmp_path, monkeypatch):
    value = plan()
    date = value['calendars']['SH'][0]
    monkeypatch.setattr(flow, 'load_plan', lambda path: value)
    monkeypatch.setattr(backfill_day_state, 'pin_window',
                        lambda *args: {'dates': [date]})
    monkeypatch.setattr(backfill_day_state, 'confirmed_day', lambda *args: False)
    observed = []
    monkeypatch.setattr(stream_backfill_collector, 'observe_calendar',
                        lambda *args: observed.append(1))
    denied = [False]
    monkeypatch.setattr(flow, 'permit_reason',
                        lambda *args: 'DAILY_PRIORITY' if denied[0] else None)
    clock = [0.0]
    monkeypatch.setattr(strategy.time, 'monotonic', lambda: clock[0])
    monkeypatch.setattr(daily_incremental_collector, '_windows_resources', lambda: ({
        'available_memory_bytes': 100 * 1024**3,
        'current_working_set_bytes': 1,
    }, []))
    monkeypatch.setattr(strategy.shutil, 'disk_usage',
                        lambda path: SimpleNamespace(free=200 * 1024**3))
    flow.save(tmp_path / 'permit.json', {})

    def many_calls(*args, **kwargs):
        check = args[7]
        for _ in range(100):
            check()
        assert len(observed) == 1
        denied[0] = True
        clock[0] += 1.0
        with pytest.raises(strategy.Paused, match='DAILY_PRIORITY'):
            check()
        denied[0] = False
        check()
        (tmp_path / 'STOP').write_text('stop')
        with pytest.raises(strategy.Paused, match='MANUAL_STOP'):
            check()
        raise RuntimeError('stop test')

    monkeypatch.setattr(backfill_day_collector, 'collect_day', many_calls)
    with pytest.raises(RuntimeError, match='stop test'):
        strategy.collect(None, None, state_root=str(tmp_path))
    assert len(observed) == 3


def test_spool_scan_reuse_expires_and_failures_are_not_cached(tmp_path, monkeypatch):
    value = plan()
    monkeypatch.setattr(flow, 'load_plan', lambda path: value)
    monkeypatch.setattr(backfill_day_state, 'pin_window',
                        lambda *a: {'dates': [value['tasks'][0]['date']]})
    monkeypatch.setattr(backfill_day_state, 'confirmed_day', lambda *a: False)
    monkeypatch.setattr(stream_backfill_collector, 'observe_calendar', lambda *a: None)
    monkeypatch.setattr(flow, 'permit_reason', lambda *a: None)
    monkeypatch.setattr(daily_incremental_collector, '_windows_resources', lambda: ({
        'available_memory_bytes': 100 * 1024**3, 'current_working_set_bytes': 1}, []))
    monkeypatch.setattr(strategy.shutil, 'disk_usage',
                        lambda p: SimpleNamespace(free=200 * 1024**3))
    clock, reason, scans = [0.0], [None], []
    monkeypatch.setattr(strategy.time, 'monotonic', lambda: clock[0])
    flow.save(tmp_path / 'permit.json', {})

    def admission(*a, **kw):
        assert kw['max_batches'] is None
        scans.append(kw['skip_spool_scan'])
        if isinstance(reason[0], Exception):
            raise reason[0]
        return reason[0]

    monkeypatch.setattr(flow, 'admission', admission)

    def collect(*a, **kw):
        admit = kw['admit']
        assert admit() is None
        clock[0] = 4.9
        assert admit() is None
        clock[0] = 5.0
        reason[0] = 'BACKLOG_BYTES'
        assert admit() == 'BACKLOG_BYTES'
        reason[0] = None
        assert admit() is None
        reason[0] = OSError('locked')
        with pytest.raises(OSError):
            admit()
        reason[0] = None
        assert admit() is None
        kw['progress']({'event': 'CALL_COMPLETE', 'kind': 'download',
                        'elapsed_seconds': 0.25})
        kw['progress']({'event': 'EXPORT_COMPLETE', 'kind': 'export',
                        'elapsed_seconds': 0.5})
        raise RuntimeError('stop test')

    monkeypatch.setattr(backfill_day_collector, 'collect_day', collect)
    with pytest.raises(RuntimeError, match='stop test'):
        strategy.collect(None, None, state_root=str(tmp_path))
    assert scans == [False, True, False, False, True, False]
    state = flow.read(tmp_path / 'collector_status.json')
    assert state['session_stage_seconds']['download'] == 0.25
    assert state['session_stage_seconds']['export'] == 0.5
    assert state['session_stage_calls']['admission'] == 6
