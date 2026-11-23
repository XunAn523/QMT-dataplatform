import ast
import time
from pathlib import Path

import pandas as pd
import pytest

from ..collection import backfill_shared_source as shared
from ..collection import backfill_day_batch as batch
from ..collection import backfill_day_collector as collector
from ..collection import backfill_day_state as day
from ..collection import backfill_flow_state as flow
from ..delivery.backfill_day_delivery import _load_member, _expected_routes, prepare_day
from ..delivery.backfill_day_protocol import confirm_member, member_payload, cleanup_day, cleanup_day_sources
from .test_backfill_day_batch import run


def test_shared_output_matches_legacy_and_resumes(tmp_path):
    args, _ = run(tmp_path)
    args = list(args)
    symbols = ['600%03d.SH' % index for index in range(580, 600)]
    args[1]['symbols'] = symbols
    args[1]['listed_dates'] = {symbol: '20260828' for symbol in symbols}
    args[1]['tasks'] = [dict(date=date, symbol=symbol)
                         for date in ('20260828', '20260904') for symbol in symbols]
    args[2] = args[1]['tasks'][:20]
    original = args[0].get_market_data_ex
    def distinct(fields, selected, **options):
        frames = original(fields, selected, **options)
        for symbol, frame in frames.items():
            frame['close'] += symbols.index(symbol)
        return frames
    args[0].get_market_data_ex = distinct
    started = time.perf_counter()
    old = batch.acquire_batch(*args, max_symbols=20)
    old_seconds = time.perf_counter() - started
    started = time.perf_counter()
    new = batch.acquire_batch(*args, max_symbols=20, source_format=shared.FORMAT)
    new_seconds = time.perf_counter() - started
    print('shared-source synthetic 20 stocks: legacy=%.3fs shared=%.3fs CSV=360->18' %
          (old_seconds, new_seconds))
    assert len(list(Path(new[0]).parent.parent.glob('*.csv'))) == 18
    assert not list(Path(new[0]).parent.parent.rglob('events.jsonl'))
    assert len(list(Path(old[0]).parent.parent.rglob('*.csv'))) == 360
    cache = {}
    for task, legacy, current in zip(args[2], old, new):
        def load(path, cache):
            record = dict(task, report_path=path, report_sha256=flow.digest(path))
            return _load_member(record, task, _expected_routes(args[1]), cache)
        expected = load(legacy, {})
        actual = load(current, cache)
        assert actual[2:] == expected[2:]
        for route in expected[0]:
            pd.testing.assert_frame_equal(expected[0][route].reset_index(drop=True),
                                          actual[0][route].reset_index(drop=True))
    reads = len(args[0].reads)
    assert batch.acquire_batch(*args, max_symbols=20, source_format=shared.FORMAT) == new
    assert len(args[0].reads) == reads
    ast.parse(Path(shared.__file__).read_text('ascii'), feature_version=(3, 6))


def test_v1_shared_report_keeps_event_and_new_reader_accepts_it(tmp_path):
    args, _ = run(tmp_path)
    reports = batch.acquire_batch(
        *args, source_format=shared.LEGACY_FORMAT)
    report = flow.read(reports[0])
    assert report['source_format'] == shared.LEGACY_FORMAT
    assert 'collection_completed_at' not in report
    assert (Path(reports[0]).parent / 'events.jsonl').exists()
    task = args[2][0]
    record = dict(task, report_path=reports[0],
                  report_sha256=flow.digest(reports[0]))
    frames, completed, _, _ = _load_member(
        record, task, _expected_routes(args[1]))
    assert frames and completed


def test_partial_ack_retains_shared_source_and_cleanup_recovers(tmp_path, monkeypatch):
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    root = tmp_path / 'stream'
    date = tasks[0]['date']
    day.pin_window(root, plan)
    collector.collect_day(C, root, plan, date, helpers, inspector, downloader, check,
                          source_format=shared.FORMAT)
    delivery, request = prepare_day(root, plan, date)
    files = list((root / 'source').rglob('*.csv'))
    def confirm(member):
        payload = member_payload(request, member, 'c' * 64)
        confirm_member(root, plan, request, member,
                       {'payload': payload, 'sha256': flow.canonical(payload)})
    members = request['descriptor']['members']
    confirm(members[0])
    assert cleanup_day(root, plan, request) is False
    assert all(path.exists() for path in files)
    confirm(members[0])  # Replay must retain sibling data.
    confirm(members[1])
    assert all(path.exists() for path in files)
    from ..delivery import backfill_day_protocol as protocol
    remove = protocol._remove_source_directory
    def locked(path):
        error = PermissionError('file occupied')
        error.winerror = 32
        raise error
    monkeypatch.setattr(protocol, '_remove_source_directory', locked)
    with pytest.raises(OSError):
        cleanup_day(root, plan, request)
    assert flow.read(root / 'day_source_cleanup' / (date + '.json'))['status'] == 'CLEANING'
    monkeypatch.setattr(protocol, '_remove_source_directory', remove)
    assert cleanup_day_sources(root, plan, date)
    confirm(members[0])  # ACK replay also works after compact source removal.
    assert not any(path.exists() for path in files)
    assert cleanup_day_sources(root, plan, date)
    assert all(flow.read(path)['status'] == 'CLEANED' for path in (root / 'cleanup').glob('*.json'))


def test_old_started_day_keeps_original_format(tmp_path):
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    root = tmp_path / 'stream'
    date = tasks[0]['date']
    day.pin_window(root, plan)
    flow.save(root / 'day_started' / (date + '.json'),
              {'date': date, 'batch_symbols': 20, 'started_epoch': 1})
    collector.collect_day(C, root, plan, date, helpers, inspector, downloader, check,
                          source_format=shared.FORMAT)
    for path in (root / 'source').rglob('report.json'):
        assert 'source_format' not in flow.read(path)


def test_shared_stream_preserves_values_and_schema_without_concat(tmp_path):
    prepared = []
    for index in range(20):
        frame = pd.DataFrame({'qmt_symbol': ['688%03d.SH' % index] * 2,
                              'value': [9007199254740993, 9007199254740993],
                              'text': ['a,quoted\nline', '0001']})
        if index == 19:
            frame['extra'] = 'different schema'
        prepared.append(({'symbol': '688%03d.SH' % index}, frame))
    shared.write_route(str(tmp_path), '1m_none', prepared)
    assert len(list(tmp_path.glob('*.csv'))) == 2
    for filename in {row['file'] for row, frame in prepared}:
        frames = [frame for row, frame in prepared if row['file'] == filename]
        expected = frames[0].head(0).to_csv(index=False) + ''.join(
            frame.to_csv(index=False, header=False) for frame in frames)
        assert (tmp_path / filename).read_bytes() == expected.encode('utf-8')


def test_shared_member_parsing_matches_legacy_when_other_member_changes_inferred_dtype(tmp_path):
    args, _ = run(tmp_path)
    original = args[0].get_market_data_ex
    def mixed_numbers(fields, symbols, **options):
        frames = original(fields, symbols, **options)
        for symbol, frame in frames.items():
            value = '9007199254740993' if symbol == args[2][0]['symbol'] else '1.5'
            frame['volume'] = pd.Series([value] * len(frame), index=frame.index, dtype=object)
        return frames
    args[0].get_market_data_ex = mixed_numbers
    legacy = batch.acquire_batch(*args)
    current = batch.acquire_batch(*args, source_format=shared.FORMAT)
    task = args[2][0]
    def load(path):
        record = dict(task, report_path=path, report_sha256=flow.digest(path))
        return _load_member(record, task, _expected_routes(args[1]))[0]
    expected, actual = load(legacy[0]), load(current[0])
    for route in expected:
        pd.testing.assert_frame_equal(expected[route], actual[route])


def test_day_ack_hashes_each_shared_file_once(tmp_path, monkeypatch):
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    root, date = tmp_path / 'stream', tasks[0]['date']
    day.pin_window(root, plan)
    collector.collect_day(C, root, plan, date, helpers, inspector, downloader, check,
                          source_format=shared.FORMAT)
    _, request = prepare_day(root, plan, date)
    original, hashed = flow.digest, []
    def count(path):
        if str(path).endswith('.csv'):
            hashed.append(str(path))
        return original(path)
    monkeypatch.setattr(flow, 'digest', count)
    cache = {}
    for member in request['descriptor']['members']:
        payload = member_payload(request, member, 'c' * 64)
        confirm_member(root, plan, request, member,
                       {'payload': payload, 'sha256': flow.canonical(payload)},
                       source_cache=cache)
    assert len(hashed) == len(set(hashed)) == 18


def test_shared_route_write_interruption_resumes_without_redownload_of_committed_routes(tmp_path, monkeypatch):
    args, _ = run(tmp_path)
    save = batch.flow.save
    failed = []
    def interrupt(path, value):
        if str(path).endswith('1m_qfq.json') and not failed:
            failed.append(True)
            raise OSError('simulated interruption before route commit')
        return save(path, value)
    monkeypatch.setattr(batch.flow, 'save', interrupt)
    with pytest.raises(OSError):
        batch.acquire_batch(*args, source_format=shared.FORMAT)
    monkeypatch.setattr(batch.flow, 'save', save)
    batch.acquire_batch(*args, source_format=shared.FORMAT)
    # The completed first route is reused; the uncommitted second is retried.
    assert len(args[0].reads) == 19


def test_shared_capability_is_opt_in_and_bound_to_current_permit(tmp_path):
    from ..delivery.stream_heartbeat import Heartbeat
    args, _ = run(tmp_path)
    heartbeat = Heartbeat(tmp_path, args[1], '/unused', None, None, None, None)
    assert shared.configured_format(tmp_path, args[1]) is None
    assert 'source_formats' not in heartbeat.payload(None)
    heartbeat.source_formats = (shared.FORMAT,)
    permit = heartbeat.payload(None)
    assert permit['source_formats'] == [shared.FORMAT]
    assert flow.permit_reason(permit, args[1]) is None
    with pytest.raises(ValueError, match='reader is not active'):
        shared.set_enabled(tmp_path, args[1], True)
    flow.save(tmp_path / 'permit.json', permit)
    assert shared.set_enabled(tmp_path, args[1], True)['enabled'] is True
    assert shared.configured_format(tmp_path, args[1]) == shared.FORMAT
    assert shared.set_enabled(tmp_path, args[1], False)['enabled'] is False
    assert shared.configured_format(tmp_path, args[1]) is None


def test_v1_switch_stays_readable_and_enable_migrates_new_dates_to_v2(tmp_path):
    args, _ = run(tmp_path)
    plan = args[1]
    flow.save(tmp_path / shared.SWITCH_FILE,
              shared._switch(plan, True, shared.LEGACY_FORMAT))
    assert shared.configured_format(tmp_path, plan) == shared.LEGACY_FORMAT
    flow.save(tmp_path / 'permit.json', {
        'task_id': plan['task_id'], 'plan_sha256': flow.canonical(plan),
        'source_formats': list(shared.FORMATS)})
    assert shared.set_enabled(tmp_path, plan, True)['source_format'] == shared.FORMAT
    assert shared.configured_format(tmp_path, plan) == shared.FORMAT
