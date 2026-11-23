import ast
import os
from pathlib import Path

import pandas as pd
import pytest

from ..collection import backfill_day_batch as batch
from ..collection import backfill_day_collector as day_collector
from ..collection import backfill_day_state as day_state
from ..collection import daily_incremental_collector as helpers
from ..delivery.backfill_delivery_cli import prepare, SourceReviewRequired
from ..prototypes.backfill import PROTOTYPE_holdings_probe as inspector
from .test_backfill_pipeline import source_probe
from .test_stream_backfill import plan


def two_symbol_plan():
    value = plan()
    value['symbols'] = ['600584.SH', '688001.SH']
    value['listed_dates']['688001.SH'] = '20260828'
    value['tasks'] = [dict(date=d, symbol=s) for d in ('20260828', '20260904')
                      for s in value['symbols']]
    return value


class Context:
    def __init__(self, source):
        self.source = source
        self.reads = []

    def get_market_data_ex(self, fields, symbols, **kwargs):
        self.reads.append((symbols, kwargs))
        adjustment = {'none': 'none', 'front': 'qfq', 'back': 'hfq'}[kwargs['dividend_type']]
        raw = pd.read_csv(self.source / (kwargs['period'] + '_' + adjustment + '.csv'),
                          dtype={'qmt_index': str, 'stime': str})
        raw = raw.set_index('qmt_index').drop(columns=['qmt_symbol'])
        return {symbol: raw.copy() for symbol in symbols}


def run(tmp_path, check=lambda: None):
    source = source_probe(tmp_path).parent
    context = Context(source)
    downloads = []
    value = two_symbol_plan()
    args = (context, value, value['tasks'][:2], tmp_path / 'batches',
            helpers, inspector, lambda *a: downloads.append(a), check)
    return args, downloads


def test_batch_reads_once_per_route_and_reports_convert(tmp_path):
    args, downloads = run(tmp_path)
    reports = batch.acquire_batch(*args)
    assert len(args[0].reads) == 18  # Not 18 * 2 individual QMT calls.
    assert len(downloads) == 6
    assert all(call[0] == args[1]['symbols'] for call in args[0].reads)
    for report in reports:
        assert prepare(report, tmp_path / 'delivery', frozen_plan=args[1]).is_dir()
    before = [Path(p).read_bytes() for p in reports]
    batch.acquire_batch(*args)
    assert len(args[0].reads) == 18
    assert len(downloads) == 6
    assert before == [Path(p).read_bytes() for p in reports]


def test_batch_collects_only_frozen_period_subset(tmp_path):
    args, downloads = run(tmp_path)
    args[1]['periods'] = ['1m']
    reports = batch.acquire_batch(*args)
    assert len(args[0].reads) == 3
    assert len(downloads) == 1 * len(args[1]['symbols'])
    assert {row['route'] for row in batch.flow.read(reports[0])['routes']} == {
        '1m_none', '1m_qfq', '1m_hfq'}


def test_priority_batch_temporary_path_fits_legacy_windows_limit():
    output = (r'D:\projects\pro\data-platform\artifacts\historical\qmt_kline\runtime'
              r'\backfill_priority_holdings\holdings_20260911_920029_920060_v1'
              r'\phase_1m\source')
    identity = {
        'contract': 'backfill_day_batch_v1',
        'plan_sha256': 'f' * 64,
        'tasks': [{'date': '20241119', 'symbol': '920060.BJ'}],
    }
    root = batch._batch_root(output, identity)
    temporary = os.path.join(
        root, '920060.BJ', '1m_none.csv.' + 'f' * 32 + '.partial'
    )
    assert len(temporary) < 260


def test_batch_does_not_call_legacy_row_quality_gate(tmp_path, monkeypatch):
    args, _ = run(tmp_path)
    monkeypatch.setattr(args[5], 'inspect_export', lambda *values: (_ for _ in ()).throw(
        AssertionError('legacy quality gate called')))
    reports = batch.acquire_batch(*args)
    assert len(reports) == 2
    assert 'quality' not in batch.flow.read(reports[0])['routes'][0]


def test_partial_routes_resume_without_rewriting_completed_route(tmp_path):
    args, _ = run(tmp_path)
    count = [0]
    original = args[0].get_market_data_ex

    def interrupted(*a, **kw):
        count[0] += 1
        if 2 <= count[0] <= 5:
            raise RuntimeError('simulated interruption')
        return original(*a, **kw)

    args[0].get_market_data_ex = interrupted
    with pytest.raises(RuntimeError, match='interruption'):
        batch.acquire_batch(*args, sleep=lambda seconds: None)
    csv = next((tmp_path / 'batches').glob('batch_*/600584.SH/1m_none.csv'))
    before = csv.read_bytes(), csv.stat().st_mtime_ns
    args[0].get_market_data_ex = original
    batch.acquire_batch(*args, sleep=lambda seconds: None)
    assert before == (csv.read_bytes(), csv.stat().st_mtime_ns)
    assert len(args[0].reads) == 18


def test_priority_denial_stops_before_qmt_call(tmp_path):
    def denied():
        raise RuntimeError('DAILY_PRIORITY')
    args, downloads = run(tmp_path, denied)
    with pytest.raises(RuntimeError, match='DAILY_PRIORITY'):
        batch.acquire_batch(*args)
    assert not downloads and not args[0].reads


def test_corrupt_completed_csv_is_not_reread_or_overwritten(tmp_path):
    args, downloads = run(tmp_path)
    reports = batch.acquire_batch(*args)
    csv = Path(reports[0]).parent / '1m_none.csv'
    csv.write_text('corrupt')
    with pytest.raises(ValueError, match='CSV changed'):
        batch.acquire_batch(*args)
    assert len(downloads) == 6 and len(args[0].reads) == 18


def test_fixed_day_prefix_and_ten_day_backlog():
    selected = batch.select_days(two_symbol_plan(), 1)
    assert len(selected) == 1 and len(selected[0]['tasks']) == 2
    assert selected[0]['date'] == '20260904'
    dates = ['202601%02d' % n for n in range(1, 11)]
    assert batch.backlog_reason(dates, '20260111') == 'BACKLOG_DAYS'
    assert batch.backlog_reason(dates, '20260110') is None
    assert batch.backlog_reason(dates[1:], '20260111') is None
    with pytest.raises(ValueError):
        batch.select_days(two_symbol_plan(), True)


def test_batch_rejects_cross_day_before_call(tmp_path):
    args, downloads = run(tmp_path)
    changed = list(args)
    changed[2] = [args[1]['tasks'][0], args[1]['tasks'][3]]
    with pytest.raises(ValueError, match='same-day'):
        batch.acquire_batch(*changed)
    assert not downloads and not args[0].reads


def test_python36_ascii_source():
    source = Path(batch.__file__).read_bytes().decode('ascii')
    ast.parse(source, feature_version=(3, 6))


def test_twenty_symbols_still_make_only_eighteen_reads(tmp_path):
    args, downloads = run(tmp_path)
    value = two_symbol_plan()
    value['symbols'] = ['600%03d.SH' % n for n in range(580, 600)]
    value['listed_dates'] = {s: '20260828' for s in value['symbols']}
    value['tasks'] = [dict(date=d, symbol=s) for d in ('20260828', '20260904')
                      for s in value['symbols']]
    changed = list(args)
    changed[1:3] = [value, value['tasks'][:20]]
    assert len(batch.acquire_batch(*changed, max_symbols=20)) == 20
    assert len(downloads) == 60
    assert len(args[0].reads) == 18


def test_new_days_use_forty_symbols_but_started_days_keep_old_size(tmp_path):
    args, _ = run(tmp_path)
    value = two_symbol_plan()
    value['symbols'] = ['600%03d.SH' % n for n in range(560, 600)]
    value['listed_dates'] = {symbol: '20260828' for symbol in value['symbols']}
    value['tasks'] = [dict(date=date, symbol=symbol)
                      for date in ('20260828', '20260904')
                      for symbol in value['symbols']]
    date = '20260828'

    def start(root, legacy=False):
        day_state.pin_window(root, value)
        if legacy:
            batch.flow.save(root / 'day_started' / (date + '.json'),
                            {'date': date, 'started_epoch': 1.0})
        events = []
        result = day_collector.collect_day(
            args[0], root, value, date, args[4], args[5], args[6], args[7],
            admit=lambda: 'TEST_PAUSE', progress=events.append)
        return result, events

    result, events = start(tmp_path / 'new')
    assert result['status'] == 'PAUSED'
    assert events[0]['total_chunks'] == 1
    assert batch.flow.read(tmp_path / 'new' / 'day_started' / (date + '.json'))[
        'batch_symbols'] == 40

    result, events = start(tmp_path / 'legacy', legacy=True)
    assert result['status'] == 'PAUSED'
    assert events[0]['total_chunks'] == 4


def test_forty_symbols_read_each_route_once(tmp_path):
    args, downloads = run(tmp_path)
    value = two_symbol_plan()
    value['symbols'] = ['600%03d.SH' % n for n in range(560, 600)]
    value['listed_dates'] = {symbol: '20260828' for symbol in value['symbols']}
    value['tasks'] = [dict(date=date, symbol=symbol)
                      for date in ('20260828', '20260904')
                      for symbol in value['symbols']]
    changed = list(args)
    changed[1:3] = [value, value['tasks'][:40]]
    assert len(batch.acquire_batch(*changed, max_symbols=40)) == 40
    assert len(args[0].reads) == 18
    assert len(downloads) == 120


def test_twenty_symbol_exports_match_two_ten_symbol_batches(tmp_path):
    args, _ = run(tmp_path)
    C, value, _, _, helpers, inspector, downloader, check = args
    symbols = ['600%03d.SH' % n for n in range(580, 600)]
    value['symbols'] = symbols
    value['listed_dates'] = {s: '20260828' for s in symbols}
    value['tasks'] = [dict(date=d, symbol=s) for d in ('20260828', '20260904')
                      for s in symbols]
    original = C.get_market_data_ex

    def distinct_sources(fields, selected, **options):
        result = original(fields, selected, **options)
        for symbol, frame in result.items():
            # Distinct prices reveal symbol mixing; retain ordering/duplicates.
            frame['close'] = frame['close'] + symbols.index(symbol)
        return result

    C.get_market_data_ex = distinct_sources
    tasks = value['tasks'][:20]
    wide = batch.acquire_batch(C, value, tasks, tmp_path / 'wide', helpers,
                               inspector, downloader, check, max_symbols=20)
    narrow = []
    for selected in (tasks[:10], tasks[10:]):
        narrow.extend(batch.acquire_batch(C, value, selected, tmp_path / 'narrow',
                                           helpers, inspector, downloader, check))
    for wide_path, narrow_path in zip(wide, narrow):
        wide_report, narrow_report = batch.flow.read(wide_path), batch.flow.read(narrow_path)
        assert wide_report == narrow_report
        for route in wide_report['routes']:
            if route.get('file'):
                assert (Path(wide_path).parent / route['file']).read_bytes() == (
                    Path(narrow_path).parent / route['file']).read_bytes()


def test_missing_data_still_requires_review(tmp_path):
    args, _ = run(tmp_path)
    args[0].get_market_data_ex = lambda *a, **kw: {}
    reports = batch.acquire_batch(*args)
    for report in reports:
        with pytest.raises(SourceReviewRequired, match='empty/missing'):
            prepare(report, tmp_path / 'delivery', frozen_plan=args[1])


def test_acquisition_event_cannot_change_on_resume(tmp_path):
    args, _ = run(tmp_path)
    report = batch.acquire_batch(*args)[0]
    (Path(report).parent / 'events.jsonl').write_text('{}\n')
    with pytest.raises(ValueError, match='timestamp changed'):
        batch.acquire_batch(*args)


def test_crash_before_completion_retains_actual_route_acquisition(tmp_path, monkeypatch):
    args, _ = run(tmp_path)
    original = batch.flow.save
    failed = [False]

    def crash(path, value):
        if Path(path).name == 'acquired.json' and not failed[0]:
            failed[0] = True
            raise RuntimeError('completion interrupted')
        return original(path, value)

    monkeypatch.setattr(batch.flow, 'save', crash)
    with pytest.raises(RuntimeError, match='completion interrupted'):
        batch.acquire_batch(*args)
    root = next((tmp_path / 'batches').glob('batch_*'))
    original_time = max(batch.flow.read(p)['acquired_at'] for p in root.glob('*.json')
                        if p.name != 'batch.json')
    batch.acquire_batch(*args)
    assert batch.flow.read(root / 'acquired.json')['timestamp'] == original_time
    assert len(args[0].reads) == 18


def test_batch_read_retries_once_before_fallback(tmp_path):
    args, _ = run(tmp_path)
    original = args[0].get_market_data_ex
    attempts = [0]

    def transient(*values, **options):
        attempts[0] += 1
        if attempts[0] == 1:
            raise OSError('transient')
        return original(*values, **options)

    args[0].get_market_data_ex = transient
    changed = list(args)
    changed.extend([10, 2, lambda seconds: None])
    reports = batch.acquire_batch(*changed)
    assert len(reports) == 2
    assert attempts[0] == 19


def test_successful_slow_reads_are_checkpointed_without_redownload(tmp_path, monkeypatch):
    args, downloads = run(tmp_path)
    original = args[0].get_market_data_ex
    clock = [100.0]
    monkeypatch.setattr(batch.time, 'monotonic', lambda: clock[0])
    notices = []
    monkeypatch.setattr(batch, 'notice', lambda *a, **k: notices.append((a, k)))

    def slow_read(*a, **k):
        result = original(*a, **k)
        clock[0] += 61
        return result

    args[0].get_market_data_ex = slow_read
    reports = batch.acquire_batch(*args)
    assert len(reports) == 2
    assert len(notices) == 18
    batch.acquire_batch(*args)
    assert len(args[0].reads) == 18
    assert len(downloads) == 6


@pytest.mark.parametrize('legacy,size', [(True, 10), (False, 40)])
def test_multichunk_day_resumes_without_recollecting_committed_batch(
        tmp_path, legacy, size):
    args, downloads = run(tmp_path)
    C, value, _, _, helpers, inspector, downloader, check = args
    value['symbols'] = ['600%03d.SH' % n for n in range(600 - size, 601)]
    value['listed_dates'] = {s: '20260828' for s in value['symbols']}
    date = '20260828'
    value['tasks'] = [dict(date=d, symbol=s) for d in ('20260828', '20260904')
                      for s in value['symbols']]
    root = tmp_path / 'stream'
    day_state.pin_window(root, value)
    if legacy:
        batch.flow.save(root / 'day_started' / (date + '.json'),
                        {'date': date, 'started_epoch': 1.0})

    def interrupt(event):
        if event.get('event') == 'DAY_CHUNK_COMPLETE':
            raise RuntimeError('interrupt after first chunk')

    with pytest.raises(RuntimeError, match='interrupt after first chunk'):
        day_collector.collect_day(C, root, value, date, helpers, inspector,
                                  downloader, check, progress=interrupt)
    first = root / 'tasks' / (date + '_' + value['symbols'][0] + '.json')
    before = first.read_bytes()
    assert len(list((root / 'tasks').glob('*.json'))) == size
    result = day_collector.collect_day(C, root, value, date, helpers, inspector,
                                       downloader, check)
    assert result['status'] == 'DAY_COLLECTED'
    assert len(result['members']) == size + 1
    assert first.read_bytes() == before
    assert len(C.reads) == 2 * 18
    assert len(downloads) == (size + 1) * 3


def test_batch_read_falls_back_to_each_symbol_after_two_failures(tmp_path):
    args, _ = run(tmp_path)
    original = args[0].get_market_data_ex
    batch_failures = []
    fallback_calls = []

    def batch_unavailable(fields, symbols, **options):
        if len(symbols) > 1:
            batch_failures.append(options['period'] + options['dividend_type'])
            raise OSError('batch unavailable')
        fallback_calls.append(symbols[0])
        return original(fields, symbols, **options)

    args[0].get_market_data_ex = batch_unavailable
    changed = list(args)
    changed.extend([10, 2, lambda seconds: None])
    reports = batch.acquire_batch(*changed)
    assert len(reports) == 2
    assert len(batch_failures) == 36
    assert len(fallback_calls) == 36


def test_forty_symbol_read_falls_back_to_proven_twenty_symbol_groups(tmp_path):
    args, _ = run(tmp_path)
    C, value = args[:2]
    symbols = ['600%03d.SH' % n for n in range(560, 600)]
    value['symbols'] = symbols
    value['listed_dates'] = {symbol: '20260828' for symbol in symbols}
    value['tasks'] = [dict(date=date, symbol=symbol)
                      for date in ('20260828', '20260904') for symbol in symbols]
    original = C.get_market_data_ex
    rejected = []

    def limited(fields, selected, **options):
        if len(selected) > 20:
            rejected.append(len(selected))
            raise OSError('forty symbol batch unavailable')
        return original(fields, selected, **options)

    C.get_market_data_ex = limited
    changed = list(args)
    changed[1:3] = [value, value['tasks'][:40]]
    reports = batch.acquire_batch(*changed, max_symbols=40,
                                  sleep=lambda seconds: None)
    assert len(reports) == 40
    assert rejected == [40] * 36
    assert len(C.reads) == 36
