"""Opening auction exemptions stop at 09:30, including cached WS bootstrap."""
from datetime import datetime

import pytest
from fastapi.testclient import TestClient

from realtime.legacy_compat import native_hub, quote_selection
from realtime.legacy_compat.app import LegacyCompatibilityConfig, create_legacy_candidate_app
from realtime.legacy_compat.native_hub import NativePollerHub
from realtime.legacy_compat.quote_selection import (
    NativeQuoteSourceSelector, normalize_selected_quote, quote_market_phase,
)
from realtime.streaming import FeedKind, RealtimeService, SourceCapability, SourceCatalog, StreamKind
import json

SYMBOL = "688008.SH"


def ms(clock, day="2026-09-30"):
    return int(datetime.fromisoformat(f"{day}T{clock}+08:00").timestamp() * 1000)


def book(at, price=10.0):
    return {"time": at, "lastPrice": price, "volume": 0,
            "bidPrice": [10.0] + [0.0] * 9, "askPrice": [10.0] + [0.0] * 9,
            "bidVol": [500] + [0] * 9, "askVol": [500] + [0] * 9}


def select(selector, at, l2, l1=None):
    context = {"now_ms": at}
    return selector.select(SYMBOL, selector.evaluate_l2(SYMBOL, l2, context), l1, context).to_dict()


@pytest.mark.parametrize("clock,phase", [
    ("09:14:59.999", "CLOSED"), ("09:15:00", "OPENING_AUCTION"),
    ("09:24:59.999", "OPENING_AUCTION"), ("09:25:00", "PRE_OPEN"),
    ("09:29:59.999", "PRE_OPEN"), ("09:30:00", "OPEN"),
    ("09:30:00.001", "OPEN"), ("11:29:59.999", "OPEN"),
    ("11:30:00", "CLOSED"), ("12:59:59.999", "CLOSED"), ("13:00:00", "OPEN"),
    ("14:56:59.999", "OPEN"), ("14:57:00", "CLOSING_AUCTION"),
    ("14:59:59.999", "CLOSING_AUCTION"), ("15:00:00", "CLOSED"), ("15:01:00", "CLOSED"),
])
def test_shanghai_continuous_and_auction_boundaries(clock, phase):
    assert quote_market_phase(ms(clock)) == phase


@pytest.mark.parametrize("clock", ["09:15:00", "09:20:00", "09:25:00", "09:29:59.999",
                                  "14:57:00", "14:59:59.999", "15:00:00", "15:01:00"])
def test_no_age_fallback_in_opening_or_preopen(clock):
    at = ms(clock)
    selector = NativeQuoteSourceSelector()
    payload = book(at - 30_000)
    for _ in range(5):
        result = select(selector, at, payload)
        assert result["selected_source"] == "L2"
        assert result["source_state"] == "L2_PRIMARY"
        assert result["source_age_ms"] == 30_000  # never hide actual age
        assert result["fallback_reason"] is None
        assert result["book_fresh"] and not result["stale"]
        assert not normalize_selected_quote(result, SYMBOL, now_ms=at)["stale"]


def test_zero_auction_trade_price_keeps_book_without_fabricating_price():
    selector = NativeQuoteSourceSelector()
    l2 = book(ms("09:15:00"), price=0.0)
    l1 = book(ms("09:15:00"), price=9.8)
    result = select(selector, ms("09:21:00"), l2, l1)
    assert result["selected_source"] == "L2"
    assert result["source_state"] == "L2_PRIMARY"
    assert result["last_price"] is None
    assert result["price_source_ts_ms"] is None and not result["price_fresh"]
    assert result["book_fresh"] and result["bids"][0]["price"] == 10
    assert l2["lastPrice"] == 0.0 and "event_seq" not in l2
    assert not normalize_selected_quote(result, SYMBOL, now_ms=ms("09:29:59"))["price_fresh"]


def test_l1_fallback_does_not_expire_by_age_before_open():
    selector = NativeQuoteSourceSelector()
    for _ in range(4):
        result = select(selector, ms("09:21:00"), None, book(ms("09:15:00")))
    assert result["source_state"] == "L1_FALLBACK"
    assert result["l1_status"] == "FRESH" and not result["stale"]
    assert result["fallback_reason"] == "l2_missing"  # structural absence is not waived


def test_open_reinstates_ttl_for_selector_and_cached_dto_without_callback():
    selector = NativeQuoteSourceSelector()
    l2 = book(ms("09:25:00"))
    before = select(selector, ms("09:29:59.999"), l2)
    assert not before["stale"]
    cached = normalize_selected_quote(before, SYMBOL, now_ms=ms("09:30:00"))
    assert cached["market_phase"] == "OPEN" and cached["stale"]
    assert not cached["book_fresh"] and not cached["price_fresh"]
    assert before["market_phase"] == "PRE_OPEN" and not before["stale"]
    for _ in range(3):
        after = select(selector, ms("09:30:00"), l2)
    assert after["source_state"] == "NO_FRESH_SOURCE"
    assert after["fallback_reason"] == "l2_stale"
    healthy = select(selector, ms("09:30:00"), book(ms("09:30:00")))
    assert healthy["source_state"] == "L2_PRIMARY" and not healthy["stale"]


def test_zero_price_exception_does_not_apply_at_continuous_open():
    selector = NativeQuoteSourceSelector()
    result = selector.evaluate_l2(SYMBOL, book(ms("09:30:00"), 0), {"now_ms": ms("09:30:00")})
    assert not result.valid and result.reason == "l2_invalid"


def test_cached_dto_recomputes_closing_phase_and_next_continuous_open():
    result = select(NativeQuoteSourceSelector(), ms("14:56:55"), book(ms("14:56:55")))
    for clock, phase in (("14:57:00", "CLOSING_AUCTION"), ("15:01:00", "CLOSED")):
        cached = normalize_selected_quote(result, SYMBOL, now_ms=ms(clock))
        assert cached['market_phase'] == phase and not cached['stale']
        assert cached['source_age_ms'] > 0
    assert normalize_selected_quote(result, SYMBOL, now_ms=ms("09:30:00", '2026-10-01'))['stale']


def test_closing_exemption_does_not_accept_prior_day_or_missing_source():
    at = ms('14:58:00')
    selector = NativeQuoteSourceSelector()
    old = book(ms('15:00:00', '2026-09-29'))
    assert not selector.evaluate_l2(SYMBOL, old, {'now_ms': at}).valid
    assert not selector.evaluate_l2(SYMBOL, None, {'now_ms': at}).valid


@pytest.mark.parametrize("changes", [
    {"symbol": "000001.SZ"}, {"stale": True}, {"lastPrice": -1},
    {"lastPrice": "bad"}, {"lastPrice": None}, {"time": None},
    {"bidPrice": [], "askPrice": []}, {"subscription_status": "not-entitled"},
    {"subscription_status": "not-subscribed"}, {"status": "circuit-open"},
])
def test_opening_does_not_waive_structural_invalidity(changes):
    at = ms("09:20:00")
    result = NativeQuoteSourceSelector().evaluate_l2(SYMBOL, {**book(at, 0), **changes}, {"now_ms": at})
    assert not result.valid


def test_prior_day_data_not_promoted_by_opening_exemption():
    at = ms("09:20:00")
    previous = book(ms("15:00:00", day="2026-09-29"))
    selector = NativeQuoteSourceSelector()
    for _ in range(3):
        result = select(selector, at, previous, previous)
    assert result["selected_source"] == "NONE" and result["stale"]
    old = select(NativeQuoteSourceSelector(), ms("15:01:00", day="2026-09-29"), previous)
    assert normalize_selected_quote(old, SYMBOL, now_ms=at)["stale"]


def publish(hub, at, value, seq=1, feed="l2_quote"):
    hub.publish(source_id="qmt", stream=StreamKind.RAW, event_type="raw.frame",
                payload={"symbol": SYMBOL, "feed_kind": feed, "source_session_id": "epoch",
                         "source_sequence": seq, "feed_sequence": seq,
                         "received_at_utc_ns": at * 1_000_000},
                published_at_utc_ns=at * 1_000_000,
                binary_payload=json.dumps({"vendor_payload": value}).encode())


def test_real_ws_bootstrap_updates_and_open_boundary(monkeypatch):
    now = [ms("09:20:00")]
    monkeypatch.setattr(native_hub, "time_ns", lambda: now[0] * 1_000_000)
    monkeypatch.setattr(quote_selection, "time_ns", lambda: now[0] * 1_000_000)
    hub = NativePollerHub()
    service = RealtimeService(catalog=SourceCatalog((SourceCapability(
        source_id="qmt", enabled=True, feeds=frozenset(FeedKind), max_depth=10),)), hub=hub)
    app = create_legacy_candidate_app(service, native_only=True,
                                     config=LegacyCompatibilityConfig(heartbeat_seconds=.01))
    original = book(ms("09:15:00"), 0)
    publish(hub, now[0], original)
    with TestClient(app).websocket_connect("/ws/quote?symbols=" + SYMBOL) as ws:
        first = ws.receive_json()["data"][SYMBOL]
        assert first["source_state"] == "L2_PRIMARY" and first["book_fresh"]
        assert first["last_price"] is None and not first["price_fresh"]
        now[0] = ms("09:25:00")
        publish(hub, now[0], book(now[0]), seq=2, feed="l1_tick")
        while (frame := ws.receive_json())["type"] == "heartbeat":
            pass
        assert frame["partial"] and frame["data"][SYMBOL]["selected_source"] == "L2"
        assert frame["data"][SYMBOL]["market_phase"] == "PRE_OPEN"
    assert hub.current((SYMBOL,))[SYMBOL]["l2_quote"]["records"] == [original]
    now[0] = ms("09:30:00")  # no new callback: bootstrap must still expire
    with TestClient(app).websocket_connect("/ws/quote?symbols=" + SYMBOL) as ws:
        first = ws.receive_json()["data"][SYMBOL]
        assert first["stale"] and not first["book_fresh"] and first["market_phase"] == "OPEN"


def test_source_gap_still_invalidates_auction_quote(monkeypatch):
    at = ms("09:20:00")
    monkeypatch.setattr(native_hub, "time_ns", lambda: at * 1_000_000)
    hub = NativePollerHub()
    publish(hub, at, book(ms("09:15:00"), 0))
    hub.publish(source_id="qmt", stream=StreamKind.RAW, event_type="raw.gap",
                payload={"symbol": SYMBOL, "feed_kind": "l2_quote"}, published_at_utc_ns=at * 1_000_000)
    assert "selected" not in hub.current((SYMBOL,))[SYMBOL]
