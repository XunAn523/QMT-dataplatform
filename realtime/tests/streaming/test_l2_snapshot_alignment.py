"""Offline, explicit-cut mock cases; no SDK, sockets or production files."""
import hashlib

import pytest

from realtime.streaming.contracts import FeedKind, L2BookEvent, PriceLevel
from realtime.streaming.l2_fit import L2Fitter
from realtime.streaming.l2_checkpoint import InMemoryL2CheckpointStore, L2CheckpointError
from realtime.tests.streaming.test_l2_book import _raw


def quote(t, qty=100):
    return L2BookEvent(t, "quote", bids=(PriceLevel(10, qty),), asks=(PriceLevel(11, 100),))


def order(t, key="a", qty=20, direction=1):
    return L2BookEvent(t, "order", order_id=key, direction=direction,
                       order_type=1, price=10, quantity=qty)


def apply(f, seq, fs, event):
    feed = {"quote": FeedKind.L2_QUOTE, "order": FeedKind.L2_ORDER,
            "transaction": FeedKind.L2_TRANSACTION}[event.kind]
    return f.apply(_raw(seq, fs, feed, event))


def aligned(**kw):
    return L2Fitter(max_depth=10, snapshot_profile=L2Fitter.ALIGNED_SNAPSHOT_PROFILE, **kw)


def test_unconfirmed_late_quote_does_not_overwrite_newer_book():
    f = L2Fitter(max_depth=10)
    apply(f, 1, 1, quote(100))
    apply(f, 2, 1, order(300))
    p = apply(f, 3, 2, quote(200, 80))
    assert p["bids"][0]["quantity"] == 120
    assert p["calibrated_by_quote"] is False
    assert "snapshot_cut_unproven" in p["quality_reasons"]
    assert "event_time_regression" not in p["quality_reasons"]


def test_proven_cut_replays_only_newer_delta_once_and_keeps_reference():
    f = aligned()
    apply(f, 1, 1, quote(100))
    apply(f, 2, 1, order(300))
    p = apply(f, 3, 2, quote(200, 80))
    assert p["bids"][0]["quantity"] == 100  # independent oracle: 80 + 20
    assert p["quality"] == "COMPLETE"
    p = apply(f, 4, 2, order(400, qty=5, direction=3))
    assert p["bids"][0]["quantity"] == 95
    assert "unmatched_cancel_reference" not in p["quality_reasons"]


def test_quote_keeps_covered_reference_without_adding_it_again():
    f = aligned()
    apply(f, 1, 1, quote(100))
    apply(f, 2, 1, order(200))
    p = apply(f, 3, 2, quote(300, 110))
    assert p["bids"][0]["quantity"] == 110
    p = apply(f, 4, 2, order(400, qty=5, direction=3))
    assert p["bids"][0]["quantity"] == 105
    assert p["quality"] == "COMPLETE"


def test_partial_trade_reference_rewound_then_replayed():
    f = aligned()
    apply(f, 1, 1, quote(100))
    apply(f, 2, 1, order(150))
    trade = L2BookEvent(300, "transaction", price=10, quantity=5,
                        buy_order_id="a", trade_flag=2, trade_type=0)
    apply(f, 3, 1, trade)
    p = apply(f, 4, 2, quote(200, 120))
    assert p["bids"][0]["quantity"] == 115
    p = apply(f, 5, 2, order(400, qty=15, direction=3))
    assert p["bids"][0]["quantity"] == 100
    assert p["quality"] == "COMPLETE"


def test_same_feed_regression_is_still_reported():
    f = aligned()
    apply(f, 1, 1, quote(300))
    p = apply(f, 2, 2, quote(200, 1))
    assert p["bids"][0]["quantity"] == 100
    assert "event_time_regression" in p["quality_reasons"]


def test_quote_feed_gap_is_not_cleared_by_calibration():
    f = aligned()
    apply(f, 1, 1, quote(100))
    p = apply(f, 2, 3, quote(300))
    assert p["quality_state"] == "GAP"
    assert "input_sequence_gap" in p["quality_reasons"]


def test_boundary_increment_is_not_counted_twice():
    f = aligned()
    apply(f, 1, 1, quote(100))
    p = apply(f, 2, 1, order(100))
    assert p["bids"][0]["quantity"] == 100
    assert "snapshot_boundary_ambiguous" in p["quality_reasons"]


@pytest.mark.parametrize("limits", [dict(max_recent_events=1), dict(max_recent_bytes=1),
                                    dict(recent_window_ns=10)])
def test_evicted_history_cannot_be_guessed(limits):
    f = aligned(**limits)
    apply(f, 1, 1, quote(100))
    apply(f, 2, 1, order(300))
    apply(f, 3, 2, order(400, "b"))
    p = apply(f, 4, 2, quote(200))
    assert "snapshot_history_unavailable" in p["quality_reasons"]
    s = next(iter(f._states.values()))
    assert len(s.recent) <= f._max_recent_events
    assert s.recent_bytes <= f._max_recent_bytes


def test_out_of_order_increment_journal_does_not_guess_order():
    f = aligned()
    apply(f, 1, 1, quote(100))
    apply(f, 2, 1, order(400))
    apply(f, 3, 2, order(300, "b"))
    p = apply(f, 4, 2, quote(200))
    assert "snapshot_increment_order_ambiguous" in p["quality_reasons"]


def test_reference_capacity_is_bounded_and_visible():
    f = aligned(max_orders=1)
    apply(f, 1, 1, quote(100))
    apply(f, 2, 1, order(200))
    p = apply(f, 3, 2, order(300, "b"))
    assert "order_reference_capacity" in p["quality_reasons"]
    assert len(next(iter(f._states.values())).orders) == 1


def test_unprovable_reference_is_not_used_to_consume_snapshot():
    f = aligned()
    apply(f, 1, 1, quote(100))
    apply(f, 2, 1, order(200))
    p = apply(f, 3, 2, quote(300, 1))
    assert p["bids"][0]["quantity"] == 1
    assert "snapshot_order_reference_unproven" in p["quality_reasons"]
    assert not next(iter(f._states.values())).orders


def test_restart_requires_fresh_cut_because_journal_is_not_checkpointed():
    store = InMemoryL2CheckpointStore()
    f = aligned(checkpoint_store=store)
    apply(f, 1, 1, quote(100))
    apply(f, 2, 1, order(300))
    f = aligned(checkpoint_store=store)
    p = apply(f, 3, 2, quote(200))
    assert "snapshot_history_unavailable" in p["quality_reasons"]
    p = apply(f, 4, 3, quote(400, 120))
    assert p["quality"] == "COMPLETE"


def test_profile_cannot_change_silently_across_restart():
    store = InMemoryL2CheckpointStore()
    apply(aligned(checkpoint_store=store), 1, 1, quote(100))
    with pytest.raises(L2CheckpointError, match="profile"):
        L2Fitter(max_depth=10, checkpoint_store=store)


def test_v3_migration_preserves_book_but_requires_alignment_evidence():
    store = InMemoryL2CheckpointStore()
    f = L2Fitter(max_depth=10, checkpoint_store=store)
    apply(f, 1, 1, quote(100))
    key, doc = store.load_all()[0]
    doc = dict(doc, fit_revision="book-state-v3")
    for k in ("alignment_profile", "feed_event_times", "snapshot_time_ns", "history_floor_ns"):
        doc.pop(k)
    store.save(key, doc)
    restored = L2Fitter(max_depth=10, checkpoint_store=store)
    p = restored.current_events(source_id="qmt", symbols=("600000.SH",))[0][1]
    assert p["bids"][0]["quantity"] == 100
    assert "checkpoint_alignment_unproven" in p["quality_reasons"]


def test_raw_identity_bytes_are_never_modified_and_duplicate_is_ignored():
    f = aligned()
    raw = _raw(1, 1, FeedKind.L2_QUOTE, quote(100))
    before = (raw.raw_payload, hashlib.sha256(raw.raw_payload).hexdigest())
    f.apply(raw)
    assert f.apply(raw) is None
    assert (raw.raw_payload, hashlib.sha256(raw.raw_payload).hexdigest()) == before


def test_unknown_profile_is_rejected():
    with pytest.raises(ValueError, match="profile"):
        L2Fitter(max_depth=10, snapshot_profile="guess-100x")


@pytest.mark.parametrize("before,after,phase", [
    ((9, 24), (9, 30), "continuous"),
    ((14, 56), (14, 57), "closing_auction"),
])
def test_rejected_late_quote_does_not_roll_back_book_market_phase(before, after, phase):
    from realtime.tests.streaming.test_l2_book import _market_ns
    store = InMemoryL2CheckpointStore()
    f = L2Fitter(max_depth=10, checkpoint_store=store)
    t0, t1 = _market_ns(*before), _market_ns(*after)
    apply(f, 1, 1, quote(t0))
    p = apply(f, 2, 1, order(t1))
    assert p["market_phase"] == phase
    p = apply(f, 3, 2, quote(t0 + 1, 1))
    assert p["bids"][0]["quantity"] == 120
    assert p["market_phase"] == phase
    # Preserve the actual trigger timestamp; never make a late vendor input fresh.
    assert p["event_time_ns"] == t0 + 1
    assert "snapshot_cut_unproven" in p["quality_reasons"]
    assert p["quality"] == "PARTIAL"
    restored = L2Fitter(max_depth=10, checkpoint_store=store)
    assert restored.current_events(source_id="qmt", symbols=("600000.SH",))[0][1]["market_phase"] == phase


@pytest.mark.parametrize("clock,expected", [
    ((9, 15, 0), "opening_auction"), ((9, 29, 59), "opening_auction"),
    ((9, 30, 0), "continuous"), ((14, 56, 59), "continuous"),
    ((14, 57, 0), "closing_auction"), ((15, 0, 0), "closing_auction"),
    ((15, 0, 1), "outside_session"),
])
def test_l2_phase_boundaries(clock, expected):
    from realtime.streaming.l2_fit import _market_phase
    from realtime.tests.streaming.test_l2_book import _market_ns
    assert _market_phase(_market_ns(*clock)) == expected
