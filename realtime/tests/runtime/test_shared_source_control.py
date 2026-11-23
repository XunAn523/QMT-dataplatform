from uuid import uuid4

import pytest
import zmq

from realtime.runtime.shared_source_control import (
    SharedSourceControlConsumer, SharedSourceControlPublisher, SourceControlError,
)
from realtime.runtime.source_epoch_fence import SourceEpochFence
from realtime.runtime.zmq_live_bus import LiveMessage, ZmqLivePublisher, ZmqLiveSubscriber


def test_control_messages_cross_real_transport_and_fence_calibration():
    context = zmq.Context()
    endpoint = f'inproc://shared-source-control-{uuid4().hex}'
    try:
        with ZmqLivePublisher(endpoint, high_watermark=16, context=context,
                              producer_replica_id='qmt-source-control',
                              observe_subscriptions=True) as publisher, \
             ZmqLiveSubscriber((endpoint,), topics=('control.qmt.source.v1',),
                               high_watermark=16, context=context) as subscriber:
            publisher.wait_for_test_subscription('control.qmt.source.v1')
            producer = SharedSourceControlPublisher(publisher, session_id='s1', generation=1)
            fence = SourceEpochFence(symbols=('600900.SH',), timeout_ns=10)
            consumer = SharedSourceControlConsumer(subscriber, fence=fence,
                                                   expected_replica='qmt-source-control')
            assert producer.heartbeat() is True
            assert consumer.pump(now_ns=1, max_messages=4, timeout_ms=1000) == 1
            assert fence.transport_available(now_ns=2)
            assert not fence.calibration_valid('600900.SH', now_ns=2)
            fence.calibrated('600900.SH', session_id='s1', generation=1, now_ns=3)
            assert producer.disconnected() is True
            assert consumer.pump(now_ns=4, max_messages=4, timeout_ms=1000) == 1
            assert not fence.calibration_valid('600900.SH', now_ns=4)
    finally:
        context.term()


def test_rejected_send_terminates_producer_without_reusing_sequence():
    class Reject:
        def try_publish(self, *args, **kwargs): return False
    producer = SharedSourceControlPublisher(Reject(), session_id='s1', generation=1)
    assert producer.heartbeat() is False
    with pytest.raises(SourceControlError, match='failed'):
        producer.heartbeat()


def test_unexpected_control_producer_clears_fence_and_fails_closed():
    class Message:
        producer_replica_id = 'wrong'
        sequence = 2
        payload = {'schema': 'shared-source-control.v1', 'kind': 'heartbeat',
                   'session_id': 's1', 'generation': 1}
    class Subscriber:
        def poll(self, **kwargs): return [Message()]
    fence = SourceEpochFence(symbols=('600900.SH',), timeout_ns=10)
    fence.heartbeat(session_id='s1', generation=1, sequence=1, now_ns=1)
    fence.calibrated('600900.SH', session_id='s1', generation=1, now_ns=2)
    consumer = SharedSourceControlConsumer(Subscriber(), fence=fence, expected_replica='expected')
    with pytest.raises(SourceControlError, match='producer'):
        consumer.pump(now_ns=3, max_messages=1)
    assert not fence.calibration_valid('600900.SH', now_ns=3)
    with pytest.raises(SourceControlError, match='failed'):
        consumer.pump(now_ns=4, max_messages=1)


def test_missed_control_message_invalidates_calibration_even_after_heartbeat():
    class Subscriber:
        def poll(self, **kwargs):
            return [LiveMessage(topic='control.qmt.source.v1', sequence=3,
                    payload={'schema': 'shared-source-control.v1', 'kind': 'heartbeat',
                             'session_id': 's1', 'generation': 1},
                    gap_start=2, gap_end=2, producer_replica_id='qmt-source-control',
                    producer_boot_epoch='a' * 32)]
    fence = SourceEpochFence(symbols=('600900.SH',), timeout_ns=10)
    fence.heartbeat(session_id='s1', generation=1, sequence=1, now_ns=1)
    fence.calibrated('600900.SH', session_id='s1', generation=1, now_ns=2)
    consumer = SharedSourceControlConsumer(Subscriber(), fence=fence,
                                           expected_replica='qmt-source-control')
    assert consumer.pump(now_ns=3, max_messages=1) == 1
    assert fence.transport_available(now_ns=3)
    assert not fence.calibration_valid('600900.SH', now_ns=3)


def test_boot_identity_change_within_generation_is_rejected():
    class Subscriber:
        boot = 'a' * 32
        sequence = 1
        def poll(self, **kwargs):
            return [LiveMessage(topic='control.qmt.source.v1', sequence=self.sequence,
                    payload={'schema': 'shared-source-control.v1', 'kind': 'heartbeat',
                             'session_id': 's1', 'generation': 1},
                    producer_replica_id='qmt-source-control', producer_boot_epoch=self.boot)]
    subscriber = Subscriber()
    fence = SourceEpochFence(symbols=('600900.SH',), timeout_ns=10)
    consumer = SharedSourceControlConsumer(subscriber, fence=fence,
                                           expected_replica='qmt-source-control')
    consumer.pump(now_ns=1, max_messages=1)
    fence.calibrated('600900.SH', session_id='s1', generation=1, now_ns=2)
    subscriber.boot, subscriber.sequence = 'b' * 32, 2
    with pytest.raises(SourceControlError, match='boot epoch'):
        consumer.pump(now_ns=3, max_messages=1)
    assert not fence.calibration_valid('600900.SH', now_ns=3)


def test_v2_verifies_active_sdk_manifest_without_market_callback_and_rejects_drift():
    from types import SimpleNamespace
    class Publisher:
        payload = None
        def try_publish(self, topic, *, sequence, payload):
            self.payload = payload
            return True
    publisher = Publisher()
    producer = SharedSourceControlPublisher(publisher, session_id='s1', generation=1,
                                            subscription_manifest_sha256='a' * 64)
    assert producer.heartbeat()
    class Subscriber:
        def poll(self, **kwargs):
            return [LiveMessage(topic='control.qmt.source.v1', sequence=1, payload=publisher.payload,
                producer_replica_id='qmt-source-control', producer_boot_epoch='a' * 32)]
    fence = SourceEpochFence(symbols=('600900.SH',), timeout_ns=100)
    consumer = SharedSourceControlConsumer(Subscriber(), fence=fence, expected_replica='qmt-source-control',
                                           expected_manifest_sha256='a' * 64)
    assert consumer.pump(now_ns=1, max_messages=1) == 1
    assert consumer.manifest_verified and fence.transport_available(now_ns=2)
    wrong = SharedSourceControlConsumer(Subscriber(), fence=SourceEpochFence(symbols=('600900.SH',), timeout_ns=100),
        expected_replica='qmt-source-control', expected_manifest_sha256='b' * 64)
    with pytest.raises(SourceControlError, match='manifest'):
        wrong.pump(now_ns=1, max_messages=1)
