import pytest
import zmq
from uuid import uuid4

from realtime.runtime.fenced_business_source import FencedBusinessSource, FencedBusinessSourceError
from realtime.runtime.fact_codec import decode_live_fact
from realtime.runtime.live_stages import QmtSourceLivePublisher
from realtime.runtime.shared_source_control import SharedSourceControlPublisher
from realtime.runtime.source_epoch_fence import SourceEpochFence
from realtime.runtime.zmq_live_bus import LiveMessage, ZmqLivePublisher, ZmqLiveSubscriber
from realtime.tests.runtime.test_live_stages import Publisher, Subscriber, fact


def control(session_id, generation, seq=1):
    return LiveMessage(topic='control.qmt.source.v1', sequence=seq,
                       payload={'schema': 'shared-source-control.v1', 'kind': 'heartbeat',
                                'session_id': session_id, 'generation': generation},
                       producer_replica_id='qmt-source-control', producer_boot_epoch='a' * 32)


def test_source_waits_for_control_before_forwarding_and_exits_on_timeout():
    source = Publisher()
    original = fact()
    QmtSourceLivePublisher(source).publish(original)
    control_sub = Subscriber([])
    now = [1]
    fence = SourceEpochFence(symbols=(original.symbol,), timeout_ns=10)
    output = Publisher()
    service = FencedBusinessSource(lane='L2', raw_subscriber=Subscriber(source.messages),
                                   control_subscriber=control_sub, publisher=output,
                                   fence=fence, clock=lambda: now[0])
    assert service.pump(max_messages=4).consumed == 0
    assert not output.messages
    control_sub.messages.append(control(original.source_session_id, original.source_generation))
    assert service.pump(max_messages=4).consumed == 1
    assert len(output.messages) == 1
    now[0] = 12
    with pytest.raises(FencedBusinessSourceError, match='control'):
        service.pump(max_messages=4)


def test_source_fails_closed_when_old_epoch_data_follows_new_control():
    source = Publisher()
    original = fact()
    QmtSourceLivePublisher(source).publish(original)
    control_sub = Subscriber([control('new-session', original.source_generation + 1)])
    fence = SourceEpochFence(symbols=(original.symbol,), timeout_ns=10)
    service = FencedBusinessSource(lane='L2', raw_subscriber=Subscriber(source.messages),
                                   control_subscriber=control_sub, publisher=Publisher(),
                                   fence=fence, clock=lambda: 1)
    with pytest.raises(FencedBusinessSourceError, match='epoch'):
        service.pump(max_messages=4)


def test_source_refuses_a_symbol_outside_the_configured_manifest():
    source = Publisher()
    original = fact()
    QmtSourceLivePublisher(source).publish(original)
    fence = SourceEpochFence(symbols=('000333.SZ',), timeout_ns=10)
    service = FencedBusinessSource(lane='L2', raw_subscriber=Subscriber(source.messages),
        control_subscriber=Subscriber([control(original.source_session_id, original.source_generation)]),
        publisher=Publisher(), fence=fence, clock=lambda: 1)
    with pytest.raises(FencedBusinessSourceError, match='symbol'):
        service.pump(max_messages=4)


def test_control_and_raw_pass_through_real_local_zmq():
    context = zmq.Context()
    suffix = uuid4().hex
    raw_endpoint, control_endpoint, out_endpoint = (f'inproc://{name}-{suffix}'
                                                     for name in ('raw', 'control', 'out'))
    original = fact()
    try:
        with ZmqLivePublisher(raw_endpoint, high_watermark=16, context=context,
                              observe_subscriptions=True) as raw_pub, \
             ZmqLivePublisher(control_endpoint, high_watermark=16, context=context,
                              producer_replica_id='qmt-source-control', observe_subscriptions=True) as control_pub, \
             ZmqLivePublisher(out_endpoint, high_watermark=16, context=context,
                              observe_subscriptions=True) as out_pub, \
             ZmqLiveSubscriber((raw_endpoint,), topics=('raw.qmt.s0.l2_quote',),
                               high_watermark=16, context=context) as raw_sub, \
             ZmqLiveSubscriber((control_endpoint,), topics=('control.qmt.source.v1',),
                               high_watermark=16, context=context) as control_sub, \
             ZmqLiveSubscriber((out_endpoint,), topics=('raw.qmt.s0.l2_quote',),
                               high_watermark=16, context=context) as out_sub:
            raw_pub.wait_for_test_subscription('raw.qmt.s0.l2_quote')
            control_pub.wait_for_test_subscription('control.qmt.source.v1')
            out_pub.wait_for_test_subscription('raw.qmt.s0.l2_quote')
            fence = SourceEpochFence(symbols=(original.symbol,), timeout_ns=10)
            service = FencedBusinessSource(lane='L2', raw_subscriber=raw_sub,
                                           control_subscriber=control_sub, publisher=out_pub,
                                           fence=fence, clock=lambda: 1)
            control_pub_wrapper = SharedSourceControlPublisher(control_pub,
                session_id=original.source_session_id, generation=original.source_generation)
            assert control_pub_wrapper.heartbeat()
            assert QmtSourceLivePublisher(raw_pub).publish(original)
            assert service.pump(max_messages=4, timeout_ms=1000).consumed == 1
            received = out_sub.poll(max_messages=1, timeout_ms=1000)
            assert len(received) == 1
            assert decode_live_fact(received[0].binary_header, received[0].binary_payload) == original
    finally:
        context.term()
