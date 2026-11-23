import importlib.util
import json
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest


@pytest.fixture
def probe(tmp_path, monkeypatch):
    path = Path(__file__).with_name('PROTOTYPE_holdings_probe.py')
    spec = importlib.util.spec_from_file_location('holdings_probe_test', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    helpers = module.load_helpers()
    module.REPOSITORY_ROOT = str(tmp_path)
    module.MODE = 'BASELINE'
    module.CACHE_PATH = str(tmp_path)
    module.EXTERNAL_MONITOR_READY = True
    module.TARGET_DATE = '20260904'
    state = tmp_path / 'artifacts/historical/qmt_kline/runtime/state'
    (state / 'locks').mkdir(parents=True)
    (state / 'trading_calendar.json').write_text(
        json.dumps({'trade_dates': ['20260904']}))
    class Clock(datetime):
        @classmethod
        def now(cls):
            return cls(2026, 9, 7, 10)
    monkeypatch.setattr(module, 'dt', SimpleNamespace(datetime=Clock, timedelta=timedelta))
    monkeypatch.setattr(module, 'load_helpers', lambda: helpers)
    monkeypatch.setattr(module.shutil, 'disk_usage', lambda _: SimpleNamespace(free=100 * 1024**3))
    monkeypatch.setattr(helpers, '_windows_resources', lambda: ({
        'available_memory_bytes': 8 * 1024**3,
        'current_working_set_bytes': 1024**3,
        'peak_working_set_bytes': 2 * 1024**3}, []))
    calls = []
    monkeypatch.setattr(module, 'download_history_data', lambda *a: calls.append(a), raising=False)
    return module, helpers, state, calls


def test_baseline_does_not_call_sdk_or_touch_daily_state(probe):
    module, _, state, calls = probe
    before = (state / 'trading_calendar.json').read_bytes()
    output = Path(module.run_probe(None))
    assert json.loads((output / 'report.json').read_text())['status'] == 'BASELINE_COMPLETE'
    assert calls == []
    assert (state / 'trading_calendar.json').read_bytes() == before
    assert not list((state / 'locks').iterdir())


def test_live_requires_monitor_and_observed_prior_date(probe):
    module, _, _, _ = probe
    module.MODE = 'SINGLE_DAY'
    module.EXTERNAL_MONITOR_READY = False
    with pytest.raises(ValueError, match='monitor'):
        module.run_probe(None)
    module.EXTERNAL_MONITOR_READY = True
    module.TARGET_DATE = '20260903'
    with pytest.raises(ValueError, match='observed'):
        module.run_probe(None)


def test_existing_lock_is_never_stolen(probe):
    module, _, state, calls = probe
    module.MODE = 'SINGLE_DAY'
    lock = state.parent / 'backfill_vip_state/locks/qmt_heavy.lock'
    lock.mkdir(parents=True)
    (lock / 'owner.json').write_text('{"token":"other", "refreshed_epoch":0}')
    with pytest.raises(FileExistsError):
        module.run_probe(None)
    assert calls == []
    assert json.loads((lock / 'owner.json').read_text())['token'] == 'other'


def test_single_day_is_bounded_and_isolated(probe):
    module, _, state, calls = probe
    module.MODE = 'SINGLE_DAY'
    daily_lock = state / 'locks/qmt_heavy.lock'
    daily_lock.mkdir()
    daily_owner = b'{"token":"ordinary-qmt-active","refreshed_epoch":1}'
    (daily_lock / 'owner.json').write_bytes(daily_owner)
    class Context:
        def get_market_data_ex(self, fields, symbols, **kwargs):
            assert symbols == ['600584.SH']
            assert kwargs['start_time'] == kwargs['end_time'] == '20260904'
            assert kwargs['subscribe'] is False
            return {symbols[0]: pd.DataFrame({'close': [12.0]}, index=['20260904' if kwargs['period'] == '1d' else '20260904150000'])}
    output = Path(module.run_probe(Context()))
    report = json.loads((output / 'report.json').read_text())
    assert len(calls) == 3
    assert len(report['routes']) == len(list(output.glob('*.csv'))) == 18
    assert not (output / 'SUCCESS').exists()
    assert (daily_lock / 'owner.json').read_bytes() == daily_owner
    assert not (state.parent / 'backfill_vip_state/locks/qmt_heavy.lock').exists()
    assert not (state / 'ledger.json').exists()


def test_low_memory_blocks_all_downloads(probe, monkeypatch):
    module, helpers, _, calls = probe
    module.MODE = 'SINGLE_DAY'
    monkeypatch.setattr(helpers, '_windows_resources', lambda: ({
        'available_memory_bytes': 1,
        'current_working_set_bytes': 1,
        'peak_working_set_bytes': 1}, []))
    with pytest.raises(RuntimeError, match='available_memory'):
        module.run_probe(None)
    assert calls == []


def test_default_baseline_can_report_unknown_cache_without_sdk(probe):
    module, _, _, calls = probe
    module.CACHE_PATH = ''
    output = Path(module.run_probe(None))
    report = json.loads((output / 'report.json').read_text())
    assert report['status'] == 'BASELINE_INCOMPLETE_CACHE_PATH'
    assert report['baseline']['cache_free_bytes'] is None
    assert calls == []


def test_api_failure_releases_lock_and_keeps_failure_evidence(probe, monkeypatch):
    module, _, state, calls = probe
    module.MODE = 'SINGLE_DAY'
    def fail(*args):
        raise RuntimeError('fake SDK failure')
    monkeypatch.setattr(module, 'download_history_data', fail)
    with pytest.raises(RuntimeError, match='fake SDK'):
        module.run_probe(None)
    assert not (state.parent / 'backfill_vip_state/locks/qmt_heavy.lock').exists()
    reports = list(Path(module.REPOSITORY_ROOT).glob('artifacts/**/report.json'))
    assert json.loads(reports[0].read_text())['status'] == 'FAILED'


def test_nine_holdings_are_serial_and_keep_empty_evidence(probe):
    module, _, state, calls = probe
    module.MODE = 'HOLDINGS_DAY'
    reads = []
    class Context:
        def get_market_data_ex(self, fields, symbols, **kwargs):
            assert len(symbols) == 1
            symbol = symbols[0]
            reads.append(symbol)
            assert calls[-1][0] == symbol
            assert kwargs['start_time'] == kwargs['end_time'] == '20260904'
            if symbol == module.HOLDINGS[0]:
                return {symbol: pd.DataFrame()}
            return {symbol: pd.DataFrame({'close': [12.]}, index=['20260904' if kwargs['period'] == '1d' else '20260904150000'])}
    output = Path(module.run_probe(Context()))
    report = json.loads((output / 'report.json').read_text())
    assert reads == [s for s in module.HOLDINGS for _ in range(18)]
    assert len(calls) == 27
    assert len(report['routes']) == 162
    assert report['completed_symbols'] == list(module.HOLDINGS)
    assert report['pending_symbols'] == []
    assert all(r['empty'] == [module.HOLDINGS[0]] for r in report['routes'][:18])
    assert len(list(output.glob('*/symbol_report.json'))) == 9
    assert len(list(output.glob('*/*.csv'))) == 8 * 18
    assert not list((state / 'locks').iterdir())
    assert report['resource_summary']['max_current_working_set_bytes'] == 1024**3


def test_nine_holdings_failure_stops_remaining_symbols(probe, monkeypatch):
    module, _, state, calls = probe
    module.MODE = 'HOLDINGS_DAY'
    def download(symbol, *args):
        calls.append(symbol)
        if symbol == module.HOLDINGS[1]:
            raise RuntimeError('second symbol failed')
    monkeypatch.setattr(module, 'download_history_data', download)
    class Context:
        def get_market_data_ex(self, fields, symbols, **kwargs):
            return {symbols[0]: pd.DataFrame({'close': [12.]}, index=['20260904' if kwargs['period'] == '1d' else '20260904150000'])}
    with pytest.raises(RuntimeError, match='second symbol'):
        module.run_probe(Context())
    report_path = next(Path(module.REPOSITORY_ROOT).glob('artifacts/**/report.json'))
    report = json.loads(report_path.read_text())
    assert report['completed_symbols'] == [module.HOLDINGS[0]]
    assert report['failed_symbol'] == module.HOLDINGS[1]
    assert report['pending_symbols'] == list(module.HOLDINGS[1:])
    assert set(calls) == set(module.HOLDINGS[:2])
    assert len(list(report_path.parent.glob('*/*.csv'))) == 18
    assert not (state.parent / 'backfill_vip_state/locks/qmt_heavy.lock').exists()


def test_five_days_validate_all_dates_before_downloading(probe):
    module, _, _, calls = probe
    module.MODE = 'FIVE_DAYS'
    with pytest.raises(ValueError, match='observed'):
        module.run_probe(None)
    assert calls == []
    assert module.MODE == 'FIVE_DAYS'


def test_five_days_independent_daily_blocks(probe):
    module, _, state, calls = probe
    module.MODE = 'FIVE_DAYS'
    (state / 'trading_calendar.json').write_text(json.dumps({'trade_dates': list(module.PROBE_DATES)}))
    class Context:
        def get_market_data_ex(self, fields, symbols, **kwargs):
            assert symbols == ['600584.SH']
            assert kwargs['start_time'] == kwargs['end_time']
            return {symbols[0]: pd.DataFrame({'close': [12.]}, index=[kwargs['start_time'] + ('' if kwargs['period'] == '1d' else '150000')])}
    output = Path(module.run_probe(Context()))
    summary = json.loads((output / 'report.json').read_text())
    assert summary['completed_dates'] == list(module.PROBE_DATES)
    assert summary['pending_dates'] == []
    assert len(calls) == 15
    assert len(summary['runs']) == 5
    assert len({r['report_path'] for r in summary['runs']}) == 5
    assert sum(len(r['report']['routes']) for r in summary['runs']) == 90
    assert module.MODE == 'FIVE_DAYS'
    assert module._SEQUENCE_STARTED is None


@pytest.mark.parametrize('calendar_ok', [True, False])
def test_historical_day_calendar_gates_download_without_daily_mutation(probe, calendar_ok):
    module, _, state, calls = probe
    module.MODE = 'HISTORICAL_DAY'
    module.TARGET_DATE = '20250904'
    before = (state / 'trading_calendar.json').read_bytes()
    class Context:
        def get_trading_dates(self, reference, start, end, count, period):
            assert calls == []
            assert start == end == '20250904'
            assert count == 1 and period == '1d'
            return ['20250904'] if calendar_ok else []
        def get_market_data_ex(self, fields, symbols, **kwargs):
            assert kwargs['start_time'] == kwargs['end_time'] == '20250904'
            return {symbols[0]: pd.DataFrame({'close': [12.]}, index=['20250904' if kwargs['period'] == '1d' else '20250904150000'])}
    if calendar_ok:
        report = json.loads((Path(module.run_probe(Context())) / 'report.json').read_text())
        assert len(calls) == 3
        assert len(report['routes']) == 18
        assert report['historical_calendar'] == {'000001.SH': ['20250904'], '600584.SH': ['20250904']}
    else:
        with pytest.raises(ValueError, match='not observed'):
            module.run_probe(Context())
        assert calls == []
    assert (state / 'trading_calendar.json').read_bytes() == before


def test_historical_request_allowed_after_two_pm(probe):
    module, _, _, _ = probe
    module.MODE = 'HISTORICAL_DAY'
    module.TARGET_DATE = '20240904'
    module.validate_request(datetime(2026, 9, 7, 15, 30), {'trade_dates': []})


def test_empty_stock_date_list_does_not_prevent_history_download(probe):
    module, _, state, calls = probe
    module.MODE = 'HISTORICAL_DAY'
    module.TARGET_DATE = '20240904'
    class Context:
        def get_trading_dates(self, reference, *args):
            return ['20240904'] if reference == '000001.SH' else []
        def get_market_data_ex(self, fields, symbols, **kwargs):
            return {symbols[0]: pd.DataFrame({'close': [12.]}, index=['20240904' if kwargs['period'] == '1d' else '20240904150000'])}
    report = json.loads((Path(module.run_probe(Context())) / 'report.json').read_text())
    assert len(calls) == 3
    assert report['historical_calendar']['600584.SH'] == []
    assert report['total_rows'] == 18


@pytest.mark.parametrize('fail_second', [False, True])
def test_range_survey_aggregates_samples_without_claiming_exact_bounds(probe, monkeypatch, fail_second):
    module, helpers, state, calls = probe
    module.MODE = 'RANGE_SURVEY'
    module.HOLDINGS = ('600584.SH',)
    module.SURVEY_DATES = ('20240904', '20230904')
    def child(context):
        date = module.TARGET_DATE
        if fail_second and date == '20230904':
            raise RuntimeError('sample download failed')
        directory = Path(module.REPOSITORY_ROOT) / date
        directory.mkdir()
        row = {'route': '1m_none', 'rows': 1 if date == '20240904' else 0,
               'first': date+'093000' if date == '20240904' else None,
               'last': date+'150000' if date == '20240904' else None,
               'empty': [] if date == '20240904' else ['600584.SH'], 'missing': []}
        helpers._atomic_json(str(directory / 'report.json'), {
            'status': 'PROBE_COMPLETE_REQUIRES_REVIEW', 'elapsed_seconds': 1,
            'resource_summary': {}, 'routes': [row]})
        return str(directory)
    monkeypatch.setattr(module, 'run_probe', child)
    if fail_second:
        with pytest.raises(RuntimeError, match='sample download'):
            module.run_range_survey(None)
        report_path = next(Path(module.REPOSITORY_ROOT).glob('artifacts/**/range_survey_*/report.json'))
    else:
        report_path = Path(module.run_range_survey(None)) / 'report.json'
    report = json.loads(report_path.read_text())
    assert report['exact_boundary_proven'] is False
    assert report['coverage']['600584.SH/1m_none']['earliest_returned_sample'] == '20240904093000'
    assert module.MODE == 'RANGE_SURVEY' and module._SEQUENCE_STARTED is None
    if fail_second:
        assert report['completed_count'] == 1
        assert report['pending_tasks'] == [{'symbol':'600584.SH','date':'20230904'}]
    else:
        assert report['completed_count'] == 2
        assert report['coverage']['600584.SH/1m_none']['empty_or_missing_dates'] == ['20230904']


def test_listing_plan_handles_missing_metadata_and_adds_gap(probe):
    module, helpers, _, _ = probe
    module.HOLDINGS = ('600584.SH', '920181.BJ')
    class Context:
        def get_instrumentdetail(self, symbol):
            return {'OpenDate': '20250904' if symbol == '600584.SH' else '0'}
        def get_trading_dates(self, reference, start, end, count, period):
            return ['20250902', '20250903', '20250904', '20250905', '20250908']
    summary = {}
    tasks = module.listing_tasks(Context(), helpers, lambda label, fn: fn(), summary)
    assert tasks[:5] == [('600584.SH', d) for d in ('20250902','20250903','20250904','20250905','20250908')]
    assert tasks[5:] == [('688981.SH', d) for d in ('20250903','20250904','20250905')]
    assert summary['unresolved_metadata'] == ['920181.BJ']


def test_raw_quality_rejects_duplicates_and_wrong_dates(probe):
    module, _, _, _ = probe
    frame = pd.DataFrame({'qmt_index': ['20240904093000','20240904093000','20240905093000'],
                          'qmt_symbol': ['600584.SH']*3})
    result = module.inspect_export(frame, '600584.SH', '20240904', '1m')
    assert result == {'duplicate_keys':1, 'invalid_times':1,'wrong_symbol_rows':0,'pass':False}


def test_raw_quality_preserves_valid_0930_bar(probe):
    module, _, _, _ = probe
    frame = pd.DataFrame({'qmt_index': ['20240904093000','20240904093100'],
                          'qmt_symbol': ['600584.SH']*2})
    assert module.inspect_export(frame, '600584.SH', '20240904', '1m')['pass']


def test_fixed_start_plan_uses_listing_and_does_not_roll(probe):
    module, helpers, _, _ = probe
    class Context:
        def get_trading_dates(self, reference, start, end, count, period):
            date = datetime.strptime(start, '%Y%m%d')
            return [(date + timedelta(days=i)).strftime('%Y%m%d') for i in range(15)
                    if (date + timedelta(days=i)).weekday() < 5]
    summary = {}
    tasks = module.fixed_start_tasks(Context(), helpers, lambda label, fn: fn(), summary)
    assert len(tasks) == 27
    assert summary['effective_starts']['600584.SH'] == '20240307'
    assert summary['effective_starts']['920181.BJ'] == '20260410'
    assert all(d >= max('20240307', module.LISTED_DATES[s]) for s,d in tasks)
    module._FIXED_CHECK_ACTIVE = True
    module.MODE = 'HISTORICAL_DAY'
    module.TARGET_DATE = '20240306'
    with pytest.raises(ValueError, match='frozen'):
        module.validate_request(datetime(2026, 9, 10), {'trade_dates': []})


def test_activity_detects_2003_placeholder_pattern(probe):
    module, _, _, _ = probe
    frame = pd.DataFrame({'open':[13.7]*241,'high':[13.7]*240+[14.05],
                          'low':[13.7]*240+[13.52],'close':[13.7]*240+[13.74],
                          'volume':[0]*240+[271496],'amount':[0]*240+[373927394.]})
    result = module.inspect_activity(frame, '1m')
    assert result['positive_volume_bars'] == 1
    assert result['flat_zero_bars'] == 240
    assert result['suspected_close_only_placeholder'] and result['needs_review']
    frame.loc[1,'volume'] = 10
    assert not module.inspect_activity(frame, '1m')['suspected_close_only_placeholder']


def test_month_uses_all_observed_dates_and_rejects_not_yet_listed(probe):
    module, helpers, _, calls = probe
    class Context:
        def get_trading_dates(self, reference, start, end, count, period):
            assert (reference, start, end) == ('000001.SH', '20240307', '20240406')
            return ['20240307', '20240308', '20240311', '20240403']
    summary = {}
    assert module.month_tasks(Context(), helpers, lambda label, fn: fn(), summary) == [
        ('600584.SH', d) for d in ('20240307', '20240308', '20240311', '20240403')]
    assert summary['chunk_unit'] == 'symbol_trade_date'
    module.SYMBOL = '920181.BJ'
    with pytest.raises(ValueError, match='after listing'):
        module.month_tasks(Context(), helpers, lambda label, fn: fn(), {})
    assert not calls


def test_daily_review_retains_amount_difference_and_flags_gaps(probe):
    module, _, _, _ = probe
    rows = []
    for p, count in [('1m',241),('5m',48),('15m',16),('30m',8),('1h',4),('1d',1)]:
        for a in ('none','qfq','hfq'):
            rows.append({'route':p+'_'+a, 'rows':count, 'quality':{'pass':True},
                         'activity':{'open':10.,'high':12.,'low':9.,'close':11.,
                                     'volume':100.,'amount':1000. if p=='1d' else 999.,
                                     'needs_review':False}})
    result = module.review_day({'routes':rows}, '600584.SH', '20240307')
    assert not result['needs_review']
    assert result['comparisons'][0]['minus_daily']['amount'] == -1.
    rows[0]['rows'] = 1
    rows[1]['activity']['volume'] = 99.
    result = module.review_day({'routes':rows}, '600584.SH', '20240307')
    assert '1m_none' in result['issues']
    assert '1m_qfq:daily_mismatch' in result['issues']
