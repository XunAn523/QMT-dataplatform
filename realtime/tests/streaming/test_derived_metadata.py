from dataclasses import replace
from hashlib import sha256
import json

import pytest

from realtime.streaming.bars import BarBuilder
from realtime.streaming.contracts import FeedKind, L2BookEvent, PriceLevel
from realtime.streaming.derived_metadata import DerivedNumericProfile, DerivedMetadataError
from realtime.streaming.l2_fit import L2Fitter
from realtime.tests.streaming.test_bar_calendar import raw, shanghai_ns


def profile(**changes):
    return replace(DerivedNumericProfile(
        source_id="qmt", symbol="688525.SH", exchange="SH", sdk_release="fixture",
        field_schema_revision="fixture", revision="mock-approved-v1", price_tick="0.01",
        quote_quantity_scale="100", order_quantity_scale="1", transaction_quantity_scale="1",
        l1_quantity_scale="1", amount_scale="1", quantity_unit="share", amount_unit="CNY"), **changes)


def test_tick_cleanup_only_affects_derived_copy():
    original = raw(1, event_time_ns=shanghai_ns(13, 1), price=10.100000000000001)
    digest = sha256(original.raw_payload).hexdigest()
    normalized = profile().normalize(original)
    assert normalized.trade.price == 10.1
    assert original.trade.price != normalized.trade.price
    assert normalized.raw_payload is original.raw_payload
    assert sha256(normalized.raw_payload).hexdigest() == digest
    assert original.metadata == {}
    assert normalized.metadata["derived_numeric_profile"] == profile().fingerprint
    event = BarBuilder(periods=("1m",)).apply(normalized, approved_input_feed=FeedKind.L1_TICK)[0]
    assert event["open"] == event["high"] == event["low"] == event["close"] == 10.1
    assert "10.100000000000001" not in json.dumps(event)


def test_explicit_mock_units_align_quote_and_order_for_fitter():
    original = replace(raw(1, event_time_ns=shanghai_ns(13, 1)), trade=None,
                       feed_kind=FeedKind.L2_QUOTE,
                       l2_book_event=L2BookEvent(100, "quote", bids=(PriceLevel(10.1, 2),),
                                                  asks=(PriceLevel(10.2, 3),)))
    fitter = L2Fitter(max_depth=10, snapshot_profile=L2Fitter.ALIGNED_SNAPSHOT_PROFILE)
    first = fitter.apply(profile().normalize(original))
    assert first["bids"][0]["quantity"] == 200
    addition = replace(original, source_sequence=2, feed_kind=FeedKind.L2_ORDER,
                       l2_book_event=L2BookEvent(200, "order", price=10.100000000000001,
                                                  quantity=20, order_id="a", direction=1, order_type=1))
    second = fitter.apply(profile().normalize(addition))
    assert second["bids"][0] == {"level": 1, "price": 10.1, "quantity": 220}
    assert original.l2_book_event.bids[0].quantity == 2


@pytest.mark.parametrize("value", [10.105, float("nan"), float("inf"), -1, 0])
def test_off_tick_or_invalid_prices_fail_closed(value):
    with pytest.raises(DerivedMetadataError):
        profile().price(value)


def test_non_cent_tick_is_metadata_driven():
    assert profile(price_tick="0.001").price(10.123000000000001) == 10.123
    with pytest.raises(DerivedMetadataError):
        profile().price(10.123)


@pytest.mark.parametrize("field,value", [("price_tick", "0"), ("price_tick", "NaN"),
    ("order_quantity_scale", "-1"), ("quantity_unit", ""), ("price_tolerance_ticks", "0.5")])
def test_unknown_invalid_metadata_is_not_guessed(field, value):
    with pytest.raises(DerivedMetadataError):
        profile(**{field: value})


def test_profile_identity_and_repeated_conversion_fail_closed():
    original = raw(1, event_time_ns=shanghai_ns(13, 1))
    with pytest.raises(DerivedMetadataError, match="identity"):
        profile(sdk_release="other").normalize(original)
    with pytest.raises(DerivedMetadataError, match="already_marked"):
        profile().normalize(profile().normalize(original))


def test_amount_conversion_is_explicit_and_profile_changes_are_auditable():
    original = raw(1, event_time_ns=shanghai_ns(13, 1), feed=FeedKind.L2_TRANSACTION)
    original = replace(original, trade=replace(original.trade, amount=2))
    configured = profile(transaction_quantity_scale="100", amount_scale="1000")
    converted = configured.normalize(original)
    assert converted.trade.quantity == 100
    assert converted.trade.amount == 2000
    assert configured.fingerprint != profile().fingerprint
