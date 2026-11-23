import datetime as dt
from types import SimpleNamespace

import pytest

from ..collection import backfill_flow_state as flow
from ..collection import stream_backfill_collector as collector
from ..collection.daily_incremental_collector import _validate_calendar_api_dates
from ..delivery.stream_backfill_pipeline import daily_permission


def test_bj_empty_does_not_block(tmp_path, monkeypatch):
    calls = []
    today = '20260911'  # Fixed Friday; this test must not fail on weekends.
    class FixedDateTime(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 9, 11, tzinfo=tz)
    monkeypatch.setattr(collector.dt, 'datetime', FixedDateTime)
    class Context:
        def get_trading_dates(self, symbol, start, end, count, period):
            calls.append(symbol)
            return [] if symbol.endswith('.BJ') else [today]
    probe = SimpleNamespace(load_helpers=lambda: SimpleNamespace(
        _validate_calendar_api_dates=_validate_calendar_api_dates))
    collector.observe_calendar(Context(), probe, str(tmp_path))
    assert calls == ['000001.SH', '399001.SZ']
    assert flow.read(tmp_path/'calendar.json')['trade_dates'] == [today]
    flow.save(tmp_path/'queue.json', {'runs': {}})
    now = dt.datetime.strptime(today+'1515', '%Y%m%d%H%M')
    assert daily_permission(tmp_path/'queue.json', tmp_path/'calendar.json', tmp_path, now) == 'DAILY_PROTECTED_WINDOW'


@pytest.mark.parametrize('response', [[], None, ['19700101']])
def test_sh_sz_invalid_still_blocks(tmp_path, response):
    class Context:
        def get_trading_dates(self, symbol, start, end, count, period):
            return [start] if symbol.endswith('.SH') else response
    probe = SimpleNamespace(load_helpers=lambda: SimpleNamespace(
        _validate_calendar_api_dates=_validate_calendar_api_dates))
    with pytest.raises((ValueError, TypeError)):
        collector.observe_calendar(Context(), probe, str(tmp_path))
    assert not (tmp_path/'calendar.json').exists()
