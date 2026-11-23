"""2026-11-04 vendor type-6 regression; no SDK or network calls."""
from dataclasses import replace
from hashlib import sha256
import json
from types import SimpleNamespace

import pytest

from realtime.providers.qmt.normalizer import (
    QMT_CALLBACK_ENCODING,
    normalize_qmt_callback,
    normalize_qmt_raw,
)
from realtime.split_runtime.l2 import L2Lane
from realtime.streaming.contracts import FeedKind, L2BookEvent, PriceLevel, RealtimeContractError
from realtime.streaming.l2_fit import L2Fitter
from realtime.tests.streaming.test_l2_book import _raw


# Exact 224-byte market callback recovered by source identity and payload hash.
# No WS envelope, resume token, credentials or operator metadata is included.
VENDOR_RAW = (
    b'{"derived_policy":"raw_only","event_time_ns":1793756479530000000,'
    b'"feed_kind":"l2_order","vendor_payload":{"entrustDirection":2,'
    b'"entrustNo":6550712,"entrustType":6,"price":0.0,"seq":6550712,'
    b'"time":1793756479530,"volume":300}}'
)
VENDOR_SHA256 = 'aaf144942e9fd9f3532cf4f3f37909ae56d5498af6682b402f9228c1c82c1edb'
MOMENT = 1793756479530000000


def production_fact():
    return replace(_raw(2, 1, FeedKind.L2_ORDER, None), symbol='000858.SZ', exchange='SZSE',
                   raw_payload=VENDOR_RAW, received_at_utc_ns=MOMENT)


def test_exact_vendor_type6_zero_price_normalizes_as_an_order_not_a_trade():
    assert len(VENDOR_RAW) == 224 and sha256(VENDOR_RAW).hexdigest() == VENDOR_SHA256
    value = normalize_qmt_callback(raw_payload=VENDOR_RAW, payload_encoding=QMT_CALLBACK_ENCODING,
                                   feed_kind=FeedKind.L2_ORDER)
    assert value.trade is None
    event = value.l2_book_event
    assert (event.kind, event.order_id, event.order_type, event.direction) == ('order', '6550712', 6, 2)
    assert event.price == 0 and event.quantity == 300


def test_type6_raw_bytes_and_identity_survive_normalization_without_a_decode_gap():
    raw = production_fact()
    normalized, gap = normalize_qmt_raw(raw)
    assert gap is None
    assert normalized.raw_payload == raw.raw_payload == VENDOR_RAW
    for field in ('source_id', 'symbol', 'source_session_id', 'source_generation',
                  'source_sequence', 'feed_sequence', 'received_at_utc_ns'):
        assert getattr(normalized, field) == getattr(raw, field)
    assert normalized.metadata['normalization_status'] == 'normalized'
    assert normalized.l2_book_event.order_type == 6
    assert normalized.trade is None


@pytest.mark.parametrize('direction', [1, 2])
def test_implicit_own_best_order_never_invents_a_price_or_a_zero_level(direction):
    fitter = L2Fitter(max_depth=10, checkpoint_writes_enabled=False)
    before = fitter.apply(_raw(1, 1, FeedKind.L2_QUOTE, L2BookEvent(
        event_time_ns=MOMENT - 1, kind='quote',
        bids=(PriceLevel(10, 100),), asks=(PriceLevel(11, 100),))))
    event = L2BookEvent(event_time_ns=MOMENT, kind='order', order_id='6550712',
                       direction=direction, order_type=6, price=0, quantity=300)
    after = fitter.apply(_raw(2, 1, FeedKind.L2_ORDER, event))
    assert (after['bids'], after['asks']) == (before['bids'], before['asks'])
    assert after['quality'] == 'PARTIAL'
    assert 'unpriced_market_order' in after['quality_reasons']
    assert 'callback_decode_failure' not in after['quality_reasons']
    assert after['book_sequence'] > before['book_sequence']
    assert all(row['price'] > 0 for row in (*after['bids'], *after['asks']) if row['quantity'] > 0)
    cancel = L2BookEvent(event_time_ns=MOMENT + 1, kind='transaction', price=0,
                         quantity=300, buy_order_id='6550712', trade_flag=3, trade_type=0)
    after_cancel = fitter.apply(_raw(3, 1, FeedKind.L2_TRANSACTION, cancel))
    assert (after_cancel['bids'], after_cancel['asks']) == (before['bids'], before['asks'])
    assert 'unmatched_szse_cancel_reference' in after_cancel['quality_reasons']


def test_split_lane_emits_vendor_raw_and_continues_fitting_after_type6():
    messages, persisted, incidents = [], [], []
    lane = L2Lane(day='2026-11-04', symbols=('000858.SZ',),
        admission=SimpleNamespace(accept=lambda **kwargs: True),
        emit=lambda stream, value: messages.append((stream, value)) or True,
        persist=lambda symbol, value: persisted.append(value) or True,
        incident=lambda *args: incidents.append(args))
    raw = production_fact()
    lane.epoch = raw.source_session_id, raw.source_generation
    quote = replace(_raw(1, 1, FeedKind.L2_QUOTE, L2BookEvent(
        event_time_ns=MOMENT - 1_000_000, kind='quote',
        bids=(PriceLevel(10, 100),), asks=(PriceLevel(11, 100),))),
        symbol=raw.symbol, exchange=raw.exchange, received_at_utc_ns=MOMENT - 1_000_000,
        raw_payload=json.dumps(dict(vendor_payload=dict(time=MOMENT // 1_000_000 - 1))).encode())
    lane.ingest(quote, MOMENT)
    lane.ingest(raw, MOMENT)
    document = json.loads(VENDOR_RAW)
    document['event_time_ns'] += 1_000_000
    document['vendor_payload'].update(entrustNo=6550713, seq=6550713, entrustType=1,
                                      price=11, time=MOMENT // 1_000_000 + 1)
    following = replace(raw, source_sequence=3, feed_sequence=2,
                        raw_payload=json.dumps(document).encode(), received_at_utc_ns=MOMENT + 1_000_000)
    lane.ingest(following, MOMENT + 1_000_000)
    assert lane.stats['input'] == lane.stats['fitted'] == lane.stats['emitted'] == 3
    assert not incidents
    orders = [value for stream, value in messages if stream == 'l2_order']
    assert orders[0]['records'] == [json.loads(VENDOR_RAW)['vendor_payload']]
    assert persisted == []  # Zero-price handling still fits; no Book persistence.
    # Unknown three-feed quantity/cut contracts keep the known native quote;
    # receiving a subsequent valid order cannot authorize mixed-unit arithmetic.
    assert lane.books[raw.symbol]['asks'][0]['quantity'] == 100
    assert lane.books[raw.symbol]['quality'] == 'COMPLETE'
    assert lane.books[raw.symbol]['quality_scope'] == 'GENERATION_ONLY_V1'
    assert 'UNIT_UNVERIFIED' in lane.books[raw.symbol]['diagnostic_reasons']
    assert 'increment_contract_unverified' in lane.books[raw.symbol]['diagnostic_reasons']
    assert 'input_sequence_gap' not in lane.books[raw.symbol]['diagnostic_reasons']
    assert 'unpriced_market_order' in lane.books[raw.symbol]['diagnostic_reasons']


@pytest.mark.parametrize('order_type', [0, 1, 2, 3, 5, 7])
def test_unapproved_zero_price_order_types_remain_rejected(order_type):
    with pytest.raises(RealtimeContractError):
        L2BookEvent(event_time_ns=MOMENT, kind='order', order_id='1', direction=2,
                    order_type=order_type, price=0, quantity=300)


@pytest.mark.parametrize('price,quantity,direction', [(-1, 300, 2), (0, 0, 2),
                                                    (0, -1, 2), (0, 300, 3), (0, 300, 4)])
def test_type6_negative_price_invalid_quantity_and_zero_price_cancels_remain_rejected(price, quantity, direction):
    with pytest.raises(RealtimeContractError):
        L2BookEvent(event_time_ns=MOMENT, kind='order', order_id='1', direction=direction,
                    order_type=6, price=price, quantity=quantity)
