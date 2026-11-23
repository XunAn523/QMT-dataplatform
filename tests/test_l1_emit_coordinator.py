from dataclasses import replace
import pytest

from realtime.intraday_quote_bars.emit_coordinator import emit_minute
from realtime.intraday_quote_bars.rollup import MINUTE_NS
from tests.test_l1_intraday_rollup import PM, bar


class Gate:
    def __init__(self): self.keys = set()
    def reserve(self, **kwargs):
        key = (kwargs['symbol'], kwargs['period'], kwargs['label_ns'])
        if key in self.keys: return False
        self.keys.add(key)
        return True


def test_send_current_then_rollup_then_enqueue_current_persistence():
    order, gate = [], Gate()
    current = bar(5, committed=False)
    def history(*, period, current):
        order.append(('history', period))
        return tuple(bar(i) for i in range(1, 5))
    def send(period, value): order.append(('send', period)); return True
    def persist(value): order.append(('persist', value.label_ns)); return True
    result = emit_minute(current=current, periods=(5,), gate=gate,
                         history=history, send=send, persist=persist)
    assert order == [('send', '1m'), ('history', 5), ('send', '5m'), ('persist', PM + 5 * MINUTE_NS)]
    assert result.sent == ('1m', '5m') and result.persistence_queued


def test_missing_history_suppresses_that_window_permanently_but_still_persists_current():
    gate, sent = Gate(), []
    current = bar(5, committed=False)
    result = emit_minute(current=current, periods=(5,), gate=gate,
                         history=lambda **kw: (), send=lambda p, v: sent.append(p) or True,
                         persist=lambda value: True)
    assert result.sent == ('1m',) and result.suppressed == ('5m',)
    again = emit_minute(current=current, periods=(5,), gate=gate,
                        history=lambda **kw: tuple(bar(i) for i in range(1, 5)),
                        send=lambda p, v: sent.append(p) or True, persist=lambda value: True)
    assert again.sent == () and sent == ['1m']


def test_send_failure_or_exception_never_repeats_and_persistence_is_still_attempted():
    gate, persisted = Gate(), []
    current = bar(1, committed=False)
    result = emit_minute(current=current, periods=(), gate=gate,
                         history=lambda **kw: (), send=lambda *a: (_ for _ in ()).throw(RuntimeError('offline')),
                         persist=lambda value: persisted.append(value) or True)
    assert result.errors == ('1m:SEND_FAILED',) and len(persisted) == 1
    again = emit_minute(current=current, periods=(), gate=gate,
                        history=lambda **kw: (), send=lambda *a: True, persist=lambda value: True)
    assert again.sent == ()


def test_unverified_history_and_writer_failure_are_visible():
    current = bar(5, committed=False)
    result = emit_minute(current=current, periods=(5,), gate=Gate(),
                         history=lambda **kw: tuple(replace(bar(i), committed=False) for i in range(1, 5)),
                         send=lambda *a: True, persist=lambda value: False)
    assert result.suppressed == ('5m',) and not result.persistence_queued
    assert '5m:HISTORY_OR_ROLLUP_FAILED' in result.errors
    assert '1m:PERSISTENCE_NOT_QUEUED' in result.errors


def test_caller_cannot_defer_a_due_high_period_for_later_replay():
    with pytest.raises(ValueError):
        emit_minute(current=bar(5, committed=False), periods=(), gate=Gate(),
                    history=lambda **kw: (), send=lambda *a: True, persist=lambda value: True)
