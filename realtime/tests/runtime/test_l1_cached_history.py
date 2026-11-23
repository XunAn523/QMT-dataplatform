from dataclasses import replace
from threading import Event
import time

import pytest

from realtime.intraday_quote_bars.emit_coordinator import emit_minute
from realtime.intraday_quote_bars.l1_committed_history import HistoryUnavailable
from realtime.split_runtime.l1_history import CachedCommittedHistory
from realtime.tests.runtime.test_l1_committed_history import as_row
from realtime.tests.runtime.test_l1_minute_commit import bar
from realtime.intraday_quote_bars.l1_minute_commit import make_minute_row


def confirmed_row(index):
    return make_minute_row(bar(index, committed=False), session_id='s1', written_at_utc_ns=1)


def wait_until(predicate):
    end = time.monotonic() + 2
    while not predicate():
        assert time.monotonic() < end
        time.sleep(.002)


def test_slow_read_is_off_thread_and_never_makes_pending_current_committed():
    entered, release = Event(), Event()
    class Backend:
        def read_versions(self, key, labels):
            entered.set()
            assert release.wait(2)
            return [confirmed_row(i) for i in range(1, 5)]
    history = CachedCommittedHistory(Backend(), session_id='s1')
    try:
        history.prepare(period=5, current=bar(5, committed=False))
        assert entered.wait(1)
        with pytest.raises(HistoryUnavailable):
            history(period=5, current=bar(5, committed=False))
        release.set()
        wait_until(lambda: history.metrics()['rows'] == 4)
        assert len(history(period=5, current=bar(5, committed=False))) == 4
        history.invalidate(bar(3, committed=False))
        with pytest.raises(HistoryUnavailable, match='pending'):
            history(period=5, current=bar(5, committed=False))
        history.confirm(bar(3, committed=False), session_id='s1', written_at=1)
        assert len(history(period=5, current=bar(5, committed=False))) == 4
    finally:
        release.set()
        history.close()


def test_old_inflight_read_cannot_restore_invalidated_minute():
    entered, release = Event(), Event()
    class Backend:
        def read_versions(self, key, labels):
            entered.set()
            assert release.wait(2)
            return [confirmed_row(i) for i in range(1, 5)]
    history = CachedCommittedHistory(Backend(), session_id='s1')
    try:
        history.prepare(period=5, current=bar(5, committed=False))
        assert entered.wait(1)
        history.invalidate(replace(bar(3, committed=False), revision=2))
        release.set()
        wait_until(lambda: history.metrics()['fetch_completed'] == 1)
        with pytest.raises(HistoryUnavailable, match='pending'):
            history(period=5, current=bar(5, committed=False))
        history.confirm(replace(bar(3, committed=False), revision=2), session_id='s1', written_at=1)
        assert history(period=5, current=bar(5, committed=False))[2].revision == 2
    finally:
        release.set()
        history.close()


def test_unknown_current_suppresses_without_any_history_call_or_late_repush():
    class Gate:
        seen = set()
        def reserve(self, **key):
            identity = tuple(sorted(key.items()))
            if identity in self.seen: return False
            self.seen.add(identity)
            return True
    def forbidden(**kwargs): raise AssertionError('unknown current must not query CH')
    current = replace(bar(5, committed=False), quality='PARTIAL', unit_contract='UNVERIFIED', amount=None, volume=None)
    gate, sent = Gate(), []
    result = emit_minute(current=current, periods=(5,), gate=gate, history=forbidden,
        send=lambda period, value: sent.append(period) or True, persist=lambda value: True)
    assert result.errors == ('5m:CURRENT_UNIT_UNVERIFIED',)
    again = emit_minute(current=bar(5, committed=False), periods=(5,), gate=gate,
        history=forbidden, send=lambda *args: True, persist=lambda value: True)
    assert again.sent == () and sent == ['1m']


def test_cache_rejects_epoch_mix_conflicting_versions_and_hard_budget():
    class Backend:
        def read_versions(self, key, labels): return ()
    history = CachedCommittedHistory(Backend(), session_id='s1', max_rows=4, max_bytes=16384)
    try:
        for i in range(1, 5): history.confirm(bar(i, committed=False), session_id='s1', written_at=1)
        with pytest.raises(HistoryUnavailable, match='session'):
            history.confirm(bar(5, committed=False), session_id='other', written_at=1)
        with pytest.raises(HistoryUnavailable, match='conflict'):
            history.confirm(replace(bar(3, committed=False), close=bar(3, committed=False).close - 1),
                            session_id='s1', written_at=1)
        with pytest.raises(HistoryUnavailable, match='budget'):
            history.confirm(bar(5, committed=False), session_id='s1', written_at=1)
        assert history.metrics()['rows'] <= 4
    finally:
        history.close()
