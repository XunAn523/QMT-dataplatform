"""Provider cancellation regression, based on the 2026-11-03 raw record."""
import json
from dataclasses import replace

import pytest

from realtime.providers.qmt.normalizer import normalize_qmt_callback, QMT_CALLBACK_ENCODING
from realtime.streaming.contracts import FeedKind, L2BookEvent, PriceLevel, RealtimeContractError
from realtime.streaming.l2_fit import L2Fitter
from realtime.tests.streaming.test_l2_book import _raw


def test_zero_price_sz_cancel_normalizes_and_consumes_known_order_not_a_trade():
    moment = 1793682573650000000
    vendor = dict(price=0.0, volume=100, amount=0.0, buyNo=0, sellNo=25952117,
                  tradeFlag=3, tradeType=0)
    normalized = normalize_qmt_callback(raw_payload=json.dumps(dict(feed_kind='l2_transaction',
        event_time_ns=moment, price=0.0, quantity=100, amount=0.0, vendor_payload=vendor)).encode(),
        payload_encoding=QMT_CALLBACK_ENCODING, feed_kind=FeedKind.L2_TRANSACTION)
    assert normalized.trade is None
    assert normalized.l2_book_event.price == 0
    fitter = L2Fitter(max_depth=10, checkpoint_writes_enabled=False)
    fitter.apply(_raw(1, 1, FeedKind.L2_QUOTE, L2BookEvent(event_time_ns=moment-3, kind='quote',
        bids=(PriceLevel(10, 100),), asks=(PriceLevel(11, 100),))))
    fitter.apply(_raw(2, 1, FeedKind.L2_ORDER, L2BookEvent(event_time_ns=moment-2, kind='order',
        order_id='25952117', direction=2, order_type=1, price=11, quantity=100)))
    snapshot = fitter.apply(_raw(3, 1, FeedKind.L2_TRANSACTION, normalized.l2_book_event))
    assert snapshot['asks'][0]['quantity'] == 100
    assert 'unmatched_szse_cancel_reference' not in snapshot['quality_reasons']
    assert 'callback_decode_failure' not in snapshot['quality_reasons']


@pytest.mark.parametrize('flag', [0, 1, 2])
def test_zero_price_real_trade_remains_rejected(flag):
    with pytest.raises(RealtimeContractError):
        L2BookEvent(event_time_ns=1, kind='transaction', price=0, quantity=100,
                    buy_order_id='1', trade_flag=flag, trade_type=0)


def test_negative_cancel_price_and_zero_order_still_rejected():
    with pytest.raises(RealtimeContractError):
        L2BookEvent(event_time_ns=1, kind='transaction', price=-1, quantity=100,
                    buy_order_id='1', trade_flag=3, trade_type=0)
    with pytest.raises(RealtimeContractError):
        L2BookEvent(event_time_ns=1, kind='order', price=0, quantity=100,
                    order_id='1', direction=1, order_type=1)


def test_zero_price_type4_market_order_does_not_create_a_zero_level():
    # QMT entrustType=4: best-five IOC; the observed vendor price is zero.
    fitter=L2Fitter(max_depth=10,checkpoint_writes_enabled=False)
    before=fitter.apply(_raw(1,1,FeedKind.L2_QUOTE,L2BookEvent(event_time_ns=1,kind='quote',
        bids=(PriceLevel(10,100),),asks=(PriceLevel(11,100),))))
    event=L2BookEvent(event_time_ns=2,kind='order',price=0,quantity=100,
        order_id='32339809',direction=1,order_type=4)
    after=fitter.apply(_raw(2,1,FeedKind.L2_ORDER,event))
    assert after['bids']==before['bids'] and after['asks']==before['asks']
    assert after['quality']=='PARTIAL'
    assert 'unpriced_market_order' in after['quality_reasons']
    assert after['book_sequence']>before['book_sequence']
