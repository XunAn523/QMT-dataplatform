from dataclasses import replace
from decimal import Decimal
import json

from realtime.intraday_quote_bars.l1_minute_commit import make_minute_row
from realtime.intraday_quote_bars.rollup import MinuteBar
from realtime.split_runtime.gateway_service import restore_bars
from realtime.split_runtime.protocol import MINUTE, timestamp
from realtime.split_runtime.storage import SplitClickHouseBackend


def test_day_recovery_keeps_old_epoch_minutes_but_does_not_mix_epochs_in_5m(monkeypatch):
    day, symbol = '2026-11-02', '600900.SH'
    base = timestamp(day, 13)
    from realtime.split_runtime import gateway_service
    monkeypatch.setattr(gateway_service.time, 'time_ns', lambda: base + 6 * MINUTE)
    rows = []
    for index in range(1,6):
        bar = MinuteBar(symbol=symbol, trading_date=day, label_ns=base + index * MINUTE,
            generation=1 if index<5 else 2, revision=1, committed=False,
            open=Decimal(10), high=Decimal(11), low=Decimal(9), close=Decimal(10),
            volume=Decimal(1), amount=Decimal(10), quality='COMPLETE', unit_contract='synthetic')
        row = make_minute_row(bar, session_id='old' if index<5 else 'new', written_at_utc_ns=1)
        row.pop('written_at_utc_ns')
        rows.append(row)
    class Backend(SplitClickHouseBackend):
        def _query(self, sql, parameters=None):
            assert 'source_session_id=' not in sql
            requested = json.loads(parameters['param_labels'])
            return '\n'.join(json.dumps(row) for row in rows if row['label_ns'] in requested)
    backend = Backend(endpoint='http://127.0.0.1:8123', database='data_platform_realtime',
                      credentials=lambda: ('test','test'), timeout_seconds=1)
    recovered = restore_bars({}, backend, day, symbol, '1m', 60)
    assert len(recovered['bars']) == 5
    assert recovered['bars'][0]['source_session_id'] == 'old'
    assert recovered['bars'][-1]['source_session_id'] == 'new'
    assert restore_bars({}, backend, day, symbol, '5m', 60)['bars'] == []
