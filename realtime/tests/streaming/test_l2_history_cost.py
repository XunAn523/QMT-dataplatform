"""Exact legacy history bytes/ownership, including Unicode and old recovery."""
import pytest
import realtime.streaming.l2_fit as module
from realtime.streaming.l2_fit import L2Fitter
from realtime.tests.streaming.test_l2_snapshot_alignment import apply, quote, order, aligned


def test_fixed_order_state_clone_needs_no_dataclass_reflection(monkeypatch):
    f=aligned()
    apply(f,1,1,quote(100))
    apply(f,2,1,order(200))
    def forbidden(*args,**kwargs): raise AssertionError("generic dataclass clone in hot history")
    monkeypatch.setattr(module,"replace",forbidden,raising=False)
    apply(f,3,2,order(300,qty=5,direction=3))
    apply(f,4,2,quote(250,120))


@pytest.mark.parametrize("key", ["a", "x"*10000, "订单😀\n'\\\x00", "\ud800", "e\u0301"])
def test_history_budget_is_exact_legacy_utf8_repr_not_estimate(key):
    f=aligned(max_recent_bytes=1_000_000)
    apply(f,1,1,quote(100))
    apply(f,2,1,order(200,key))
    apply(f,3,2,order(300,key,qty=5,direction=3))
    state=next(iter(f._states.values()))
    expected=0
    for event,_,before,size in state.recent:
        assert size == len(repr((event,before)).encode("utf-8"))
        expected += size
    assert state.recent_bytes == expected
    # Current mutable order must not alias a retained before-image.
    saved=state.recent[-1][2][key]
    assert saved.remaining == 20
    state.orders[key].remaining=1
    assert saved.remaining == 20
