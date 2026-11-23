import ast
from pathlib import Path

from ..collection import priority_holdings_backfill_collector as priority


class Context:
    def get_instrumentdetail(self, symbol):
        return {'OpenDate': {'920029.BJ': '20250328',
                             '920060.BJ': '20241119'}[symbol]}

    def get_trading_dates(self, *args):
        return ['20240307', '20241119', '20250328', '20260904']


class Helpers:
    @staticmethod
    def _validate_calendar_api_dates(raw, *args):
        return raw


def test_priority_plans_freeze_two_holdings_and_two_period_stages():
    first = priority._plan(Context(), Helpers(), 'phase_1m', ('1m',))
    second = priority._plan(Context(), Helpers(), 'phase_other',
                            ('5m', '15m', '30m', '1h', '1d'))
    assert first['symbols'] == second['symbols'] == ['920029.BJ', '920060.BJ']
    assert first['periods'] == ['1m']
    assert second['periods'] == ['5m', '15m', '30m', '1h', '1d']
    assert first['tasks'][0] == {'date': '20241119', 'symbol': '920060.BJ'}


def test_priority_collector_does_not_open_second_stage_before_first_ack(monkeypatch):
    from ..collection import stream_day_backfill_collector as stream
    monkeypatch.setattr(priority, 'prepare_plans', lambda *args: ['phase_1m', 'phase_other'])
    calls = []
    monkeypatch.setattr(stream, 'collect', lambda *args, **kwargs: (
        calls.append(kwargs['state_root']) or {'status': 'PAUSED'}))
    assert priority.collect(None, None)['phase'] == 'phase_1m'
    assert calls == ['phase_1m']


def test_priority_collector_opens_other_periods_only_after_first_stage_complete(monkeypatch):
    from ..collection import stream_day_backfill_collector as stream
    monkeypatch.setattr(priority, 'prepare_plans', lambda *args: ['phase_1m', 'phase_other'])
    calls = []
    monkeypatch.setattr(stream, 'collect', lambda *args, **kwargs: (
        calls.append(kwargs['state_root']) or {'status': 'DAY_WINDOW_COMPLETE'}))
    assert priority.collect(None, None)['status'] == 'PRIORITY_HOLDINGS_COMPLETE'
    assert calls == ['phase_1m', 'phase_other']


def test_priority_qmt_strategy_is_python36_ascii():
    source = Path(priority.__file__).read_bytes().decode('ascii')
    ast.parse(source, feature_version=(3, 6))


def test_linux_wrapper_does_not_require_executable_script_mode():
    wrapper = Path(
        'deploy/historical/qmt_kline/linux/run-priority-holdings-backfill.sh'
    ).read_text(encoding='utf-8')
    assert (
        'bash "$package_root/deploy/historical/qmt_kline/linux/'
        'run-stream-backfill.sh"' in wrapper
    )
