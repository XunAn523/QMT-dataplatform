from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from realtime.intraday_quote_bars.l1_committed_history import CommittedHistory, HistoryUnavailable
from realtime.intraday_quote_bars.emit_coordinator import emit_minute
from realtime.tests.runtime.test_l1_minute_commit import bar


class Backend:
    def __init__(self, rows): self.rows = rows
    def read_versions(self, key, labels):
        return tuple(item for item in self.rows if item['label_ns'] in labels)


def as_row(minute, *, session='s1', content='a' * 64):
    return dict(trading_date=minute.trading_date, symbol=minute.symbol, period_minutes=1,
                label_ns=minute.label_ns, source_session_id=session, generation=minute.generation,
                revision=minute.revision, open=str(minute.open), high=str(minute.high),
                low=str(minute.low), close=str(minute.close), amount=str(minute.amount),
                volume=str(minute.volume), quality=minute.quality, unit_contract=minute.unit_contract,
                source=minute.source, quality_scope=minute.quality_scope, content_sha256=content)


def test_history_selects_latest_confirmed_versions_in_order():
    rows = [as_row(bar(i, committed=True)) for i in range(1, 5)]
    revised = replace(bar(3, committed=True), revision=2, close=Decimal('13.75'))
    rows.append(as_row(revised, content='b' * 64))
    history = CommittedHistory(Backend(rows), session_id='s1')
    result = history(period=5, current=bar(5, committed=False))
    assert [item.label_ns for item in result] == [bar(i, committed=True).label_ns for i in range(1, 5)]
    assert result[2].revision == 2 and all(item.committed for item in result)


def test_missing_or_conflicting_latest_version_fails_closed():
    rows = [as_row(bar(i, committed=True)) for i in range(1, 5)]
    with pytest.raises(HistoryUnavailable, match='missing'):
        CommittedHistory(Backend(rows[:-1]), session_id='s1')(period=5, current=bar(5, committed=False))
    rows.append(as_row(replace(bar(3, committed=True), close=Decimal('13.6')), content='b' * 64))
    with pytest.raises(HistoryUnavailable, match='conflict'):
        CommittedHistory(Backend(rows), session_id='s1')(period=5, current=bar(5, committed=False))


def test_partial_or_wrong_session_never_becomes_committed_history():
    rows = [as_row(bar(i, committed=True)) for i in range(1, 5)]
    rows[1]['quality'] = 'PARTIAL'
    with pytest.raises(HistoryUnavailable):
        CommittedHistory(Backend(rows), session_id='s1')(period=5, current=bar(5, committed=False))
    rows[1]['quality'], rows[1]['source_session_id'] = 'COMPLETE', 'other'
    with pytest.raises(HistoryUnavailable):
        CommittedHistory(Backend(rows), session_id='s1')(period=5, current=bar(5, committed=False))


def test_first_morning_rollup_includes_opening_auction_minute():
    opening = int(datetime(2026, 10, 30, 9, 30, tzinfo=ZoneInfo('Asia/Shanghai')).timestamp()) * 1_000_000_000
    rows = [as_row(replace(bar(i + 1, committed=True), label_ns=opening + i * 60_000_000_000))
            for i in range(5)]
    current = replace(bar(5, committed=False), label_ns=opening + 5 * 60_000_000_000)
    result = CommittedHistory(Backend(rows), session_id='s1')(period=5, current=current)
    assert [item.label_ns for item in result] == [opening + i * 60_000_000_000 for i in range(5)]


def test_confirmed_history_is_used_before_current_minute_is_queued_for_write():
    rows = [as_row(bar(i, committed=True)) for i in range(1, 5)]
    history = CommittedHistory(Backend(rows), session_id='s1')
    events = []
    class Gate:
        def reserve(self, **kwargs): return True
    result = emit_minute(current=bar(5, committed=False), periods=(5,), gate=Gate(),
        history=history, send=lambda period, value: events.append(period) or True,
        persist=lambda value: events.append('persist') or True)
    assert events == ['1m', '5m', 'persist']
    assert result.sent == ('1m', '5m') and result.persistence_queued
