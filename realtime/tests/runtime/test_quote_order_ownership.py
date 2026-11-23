"""Quote reconciliation must not clone every private order or mutate old output."""
from copy import deepcopy

from realtime.streaming.l2_fit import _OrderState
from realtime.tests.runtime.test_l2_working_increment import working
from realtime.tests.runtime.test_safe_l2_fitter import apply, quote, order


def test_quote_without_replay_does_not_copy_all_orders(tmp_path, monkeypatch):
    _, fitter = working(tmp_path)
    apply(fitter, 1, 1, quote(100, 100))
    for index in range(20):
        apply(fitter, index + 2, index + 1, order(200 + index, key=str(index), qty=1))
    copies = []
    original = _OrderState.copy
    monkeypatch.setattr(_OrderState, 'copy', lambda value: copies.append(value) or original(value))
    result = apply(fitter, 22, 2, quote(300, 101))
    assert result['bids'][0]['quantity'] == 10100
    assert copies == []


def test_quote_rewind_and_later_cancel_preserve_retained_output(tmp_path):
    _, fitter = working(tmp_path)
    apply(fitter, 1, 1, quote(100, 100))
    apply(fitter, 2, 1, order(200, qty=700))
    retained = apply(fitter, 3, 2, order(300, qty=200, side=3))
    saved = deepcopy(retained)
    rewind = apply(fitter, 4, 2, quote(250, 107))
    assert rewind['bids'][0]['quantity'] == 10500
    final = apply(fitter, 5, 3, order(400, qty=500, side=3))
    assert final['bids'][0]['quantity'] == 10000
    assert retained == saved
