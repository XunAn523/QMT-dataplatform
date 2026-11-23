from dataclasses import replace
from uuid import uuid4

import pytest
import zmq

from realtime.runtime.business_source_relay import BusinessRelayError, BusinessSourceRelay, lane_topics
from realtime.runtime.fact_codec import decode_live_fact
from realtime.runtime.live_stages import QmtSourceLivePublisher
from realtime.runtime.zmq_live_bus import ZmqLivePublisher, ZmqLiveSubscriber
from realtime.tests.runtime.test_live_stages import Publisher, Subscriber, fact
from realtime.streaming.contracts import FeedKind


def test_lane_topics_isolate_l1_from_three_l2_feeds():
    l1 = lane_topics('L1', shard_index=2)
    l2 = lane_topics('L2', shard_index=2)
    assert set(l1) == {'raw.qmt.s2.l1_tick', 'raw.qmt.all.l1_tick'}
    assert len(l2) == 6 and not set(l1) & set(l2)
    assert {'raw.qmt.s2.l2_quote', 'raw.qmt.s2.l2_order', 'raw.qmt.s2.l2_transaction'} <= set(l2)


def test_l1_business_relay_preserves_raw_fact_without_starting_sdk():
    source = Publisher()
    original = replace(fact(), feed_kind=FeedKind.L1_TICK, raw_payload=b'{"lastPrice":10}')
    QmtSourceLivePublisher(source).publish(original)
    output = Publisher()
    relay = BusinessSourceRelay(lane='L1', subscriber=Subscriber(source.messages), publisher=output)
    result = relay.pump(max_messages=4)
    assert result.consumed == result.emitted == 1
    actual = decode_live_fact(output.messages[0].binary_header, output.messages[0].binary_payload)
    assert actual == original


def test_l2_business_relay_forwards_transport_gap_before_following_fact():
    source = Publisher()
    QmtSourceLivePublisher(source).publish(fact())
    message = replace(source.messages[0], sequence=3, gap_start=2, gap_end=2,
                      producer_replica_id='qmt-source', producer_boot_epoch='a' * 32)
    output = Publisher()
    relay = BusinessSourceRelay(lane='L2', subscriber=Subscriber([message]), publisher=output)
    result = relay.pump(max_messages=4)
    assert result.consumed == 1 and result.emitted == 2
    gap, raw = [decode_live_fact(item.binary_header, item.binary_payload) for item in output.messages]
    assert gap.reason == 'live_transport_gap' and gap.feed_kind is FeedKind.L2_QUOTE
    assert raw.feed_kind is FeedKind.L2_QUOTE


def test_unexpected_feed_or_output_failure_is_not_silently_forwarded():
    source = Publisher()
    QmtSourceLivePublisher(source).publish(fact())
    relay = BusinessSourceRelay(lane='L1', subscriber=Subscriber(source.messages), publisher=Publisher())
    with pytest.raises(BusinessRelayError, match='feed'):
        relay.pump(max_messages=1)
    class Reject(Publisher):
        def try_publish_binary(self, *args, **kwargs): return False
    relay = BusinessSourceRelay(lane='L2', subscriber=Subscriber(source.messages), publisher=Reject())
    with pytest.raises(BusinessRelayError, match='output'):
        relay.pump(max_messages=1)
    with pytest.raises(BusinessRelayError, match='recovery is required'):
        relay.pump(max_messages=1)


def test_real_transport_routes_only_the_designated_lane():
    context = zmq.Context()
    endpoint = f'inproc://business-relay-{uuid4().hex}'
    topic_l1 = 'raw.qmt.s0.l1_tick'
    topic_l2 = 'raw.qmt.s0.l2_quote'
    try:
        with ZmqLivePublisher(endpoint, high_watermark=16, context=context,
                              observe_subscriptions=True) as publisher, \
             ZmqLiveSubscriber((endpoint,), topics=lane_topics('L1', shard_index=0),
                               high_watermark=16, context=context) as l1, \
             ZmqLiveSubscriber((endpoint,), topics=lane_topics('L2', shard_index=0),
                               high_watermark=16, context=context) as l2:
            publisher.wait_for_test_subscription(topic_l1)
            publisher.wait_for_test_subscription(topic_l2)
            source = QmtSourceLivePublisher(publisher)
            original_l1 = replace(fact(), feed_kind=FeedKind.L1_TICK, raw_payload=b'{}')
            original_l2 = fact()
            assert source.publish(original_l1) and source.publish(original_l2)
            out_l1, out_l2 = Publisher(), Publisher()
            r1 = BusinessSourceRelay(lane='L1', subscriber=l1, publisher=out_l1)
            r2 = BusinessSourceRelay(lane='L2', subscriber=l2, publisher=out_l2)
            assert r1.pump(max_messages=4, timeout_ms=1000).consumed == 1
            assert r2.pump(max_messages=4, timeout_ms=1000).consumed == 1
            assert decode_live_fact(out_l1.messages[0].binary_header, out_l1.messages[0].binary_payload) == original_l1
            assert decode_live_fact(out_l2.messages[0].binary_header, out_l2.messages[0].binary_payload) == original_l2
    finally:
        context.term()


def test_relay_fails_closed_on_unauthorized_source_epoch():
    source = Publisher()
    QmtSourceLivePublisher(source).publish(fact())
    output = Publisher()
    relay = BusinessSourceRelay(lane='L2', subscriber=Subscriber(source.messages),
                                publisher=output, authorize=lambda fact: False)
    with pytest.raises(BusinessRelayError, match='epoch'):
        relay.pump(max_messages=1)
    assert not output.messages
