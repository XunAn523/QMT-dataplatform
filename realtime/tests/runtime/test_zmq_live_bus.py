from __future__ import annotations

from time import monotonic, sleep
from uuid import uuid4

import pytest
import zmq


def test_incremental_receive_does_not_decode_entire_batch_before_first_yield():
    class Socket:
        def __init__(self): self.calls = 0
        def recv_multipart(self, **kwargs):
            self.calls += 1
            return [self.calls]
    subscriber = object.__new__(ZmqLiveSubscriber)
    subscriber._socket = Socket()
    subscriber._decode = lambda frames: frames[0]
    iterator = subscriber.iter_poll(max_messages=3)
    assert next(iterator) == 1 and subscriber._socket.calls == 1
    assert list(iterator) == [2, 3]

from realtime.runtime.zmq_live_bus import (
    ZmqLiveBusError,
    ZmqLivePublisher,
    ZmqLiveSubscriber,
)


@pytest.mark.parametrize('size,copy', [(16384, True), (16385, False)])
def test_send_copy_policy_preserves_frames_and_nonblocking_flag(size, copy):
    observed=[]
    class Socket:
        def send_multipart(self, frames, **kwargs):
            observed.append((frames,kwargs))
    publisher=object.__new__(ZmqLivePublisher)
    publisher._socket=Socket();publisher._offered_total=0;publisher._would_block_total=0
    frames=(b'topic',b'header',b'x'*size)
    assert publisher._send(frames)
    assert observed==[(frames,{'flags':zmq.DONTWAIT,'copy':copy})]
    assert publisher._offered_total==1


def test_small_send_would_block_is_still_reported():
    class Socket:
        def send_multipart(self,*args,**kwargs):raise zmq.Again()
    publisher=object.__new__(ZmqLivePublisher)
    publisher._socket=Socket();publisher._offered_total=0;publisher._would_block_total=0
    assert publisher._send((b'a',b'b',b'c')) is False
    assert publisher._would_block_total==1 and publisher._offered_total==0


def test_startup_barrier_is_opt_in_and_does_not_consume_business_frames():
    context=zmq.Context()
    endpoint=f'inproc://barrier-{uuid4().hex}'
    with ZmqLivePublisher(endpoint,high_watermark=8,context=context,observe_subscriptions=True) as pub, ZmqLiveSubscriber((endpoint,),topics=('raw.',),high_watermark=8,context=context) as sub:
        pub.wait_for_test_subscription('raw.')
        assert pub.try_publish('raw.qmt',sequence=1,payload={'test':1})
        assert sub.poll(max_messages=1,timeout_ms=100)[0].payload=={'test':1}
    # libzmq asynchronously reaps closed sockets. This assertion tests the
    # opt-in flag, not whether the previous address is immediately reusable.
    with ZmqLivePublisher(f'inproc://default-{uuid4().hex}',high_watermark=8,context=context) as pub:
        with pytest.raises(ZmqLiveBusError,match='test-only'):
            pub.wait_for_test_subscription('raw.')
    context.term()


def _receive(subscriber: ZmqLiveSubscriber, count: int):
    deadline = monotonic() + 2
    received = []
    while len(received) < count and monotonic() < deadline:
        received.extend(subscriber.poll(max_messages=count - len(received)))
        if len(received) < count:
            sleep(0.005)
    return received


def test_live_transport_delivers_without_persistence_and_reports_gap() -> None:
    context = zmq.Context()
    endpoint = f"inproc://live-{uuid4().hex}"
    publisher = ZmqLivePublisher(endpoint, high_watermark=8, context=context)
    subscriber = ZmqLiveSubscriber(
        (endpoint,), topics=("raw.qmt",), high_watermark=8, context=context
    )
    try:
        sleep(0.02)
        assert publisher.try_publish("raw.qmt", sequence=1, payload={"value": 1})
        assert publisher.try_publish("raw.qmt", sequence=3, payload={"value": 3})
        received = _receive(subscriber, 2)
        assert [item.sequence for item in received] == [1, 3]
        assert received[0].gap_start is None
        assert (received[1].gap_start, received[1].gap_end) == (2, 2)
        assert subscriber.snapshot().gap_total == 1
    finally:
        subscriber.close()
        publisher.close()
        context.term()


def test_redundant_publishers_keep_independent_sequence_domains() -> None:
    context = zmq.Context()
    endpoint_a = f"inproc://live-a-{uuid4().hex}"
    endpoint_b = f"inproc://live-b-{uuid4().hex}"
    first = ZmqLivePublisher(
        endpoint_a,
        high_watermark=8,
        context=context,
        producer_replica_id="l2-r0",
        producer_boot_epoch="00000000000000000000000000000001",
    )
    second = ZmqLivePublisher(
        endpoint_b,
        high_watermark=8,
        context=context,
        producer_replica_id="l2-r1",
        producer_boot_epoch="00000000000000000000000000000002",
    )
    subscriber = ZmqLiveSubscriber(
        (endpoint_a, endpoint_b), topics=("l2.0",), high_watermark=8, context=context
    )
    try:
        sleep(0.02)
        assert first.try_publish("l2.0", sequence=7, payload={"revision": "same"})
        assert second.try_publish("l2.0", sequence=7, payload={"revision": "same"})
        received = _receive(subscriber, 2)
        assert len(received) == 2
        assert {item.sequence for item in received} == {7}
        assert {item.producer_replica_id for item in received} == {"l2-r0", "l2-r1"}
        assert subscriber.snapshot().duplicate_total == 0
        assert subscriber.snapshot().producer_state_count == 2
    finally:
        subscriber.close()
        first.close()
        second.close()
        context.term()


def test_live_subscriber_can_bind_for_many_metrics_publishers() -> None:
    context = zmq.Context()
    endpoint = f"inproc://metrics-{uuid4().hex}"
    subscriber = ZmqLiveSubscriber(
        (endpoint,),
        topics=("metrics.",),
        high_watermark=8,
        context=context,
        bind=True,
    )
    publisher = ZmqLivePublisher(
        endpoint,
        high_watermark=8,
        context=context,
        bind=False,
    )
    try:
        received = []
        deadline = monotonic() + 2
        sequence = 0
        while not received and monotonic() < deadline:
            sequence += 1
            assert publisher.try_publish(
                "metrics.raw-worker.r0", sequence=sequence, payload={"value": 1}
            )
            received = list(subscriber.poll(max_messages=1, timeout_ms=20))
            sleep(0.005)
        assert len(received) == 1
    finally:
        publisher.close()
        subscriber.close()
        context.term()


def test_duplicate_is_dropped_only_within_one_producer_boot_epoch() -> None:
    context = zmq.Context()
    endpoint = f"inproc://same-producer-{uuid4().hex}"
    publisher = ZmqLivePublisher(
        endpoint,
        high_watermark=8,
        context=context,
        producer_replica_id="l2-r0",
        producer_boot_epoch="00000000000000000000000000000001",
    )
    subscriber = ZmqLiveSubscriber(
        (endpoint,), topics=("l2.0",), high_watermark=8, context=context
    )
    try:
        sleep(0.02)
        assert publisher.try_publish("l2.0", sequence=7, payload={"revision": 1})
        assert publisher.try_publish("l2.0", sequence=7, payload={"revision": 1})
        deadline = monotonic() + 2
        received = []
        while monotonic() < deadline and subscriber.snapshot().duplicate_total == 0:
            received.extend(subscriber.poll(max_messages=8))
            sleep(0.005)
        assert len(received) == 1
        assert subscriber.snapshot().duplicate_total == 1
    finally:
        subscriber.close()
        publisher.close()
        context.term()


def test_restarted_replica_sequence_one_is_accepted_under_a_new_boot_epoch() -> None:
    context = zmq.Context()
    endpoint_a = f"inproc://boot-a-{uuid4().hex}"
    endpoint_b = f"inproc://boot-b-{uuid4().hex}"
    old = ZmqLivePublisher(
        endpoint_a,
        high_watermark=8,
        context=context,
        producer_replica_id="l2-r0",
        producer_boot_epoch="00000000000000000000000000000001",
    )
    restarted = ZmqLivePublisher(
        endpoint_b,
        high_watermark=8,
        context=context,
        producer_replica_id="l2-r0",
        producer_boot_epoch="00000000000000000000000000000002",
    )
    subscriber = ZmqLiveSubscriber(
        (endpoint_a, endpoint_b),
        topics=("l2.0",),
        high_watermark=8,
        context=context,
        producer_state_capacity=1,
    )
    try:
        sleep(0.02)
        assert old.try_publish("l2.0", sequence=100, payload={"boot": "old"})
        assert restarted.try_publish("l2.0", sequence=1, payload={"boot": "new"})
        received = _receive(subscriber, 2)
        assert {(item.sequence, item.producer_boot_epoch) for item in received} == {
            (100, "00000000000000000000000000000001"),
            (1, "00000000000000000000000000000002"),
        }
        assert subscriber.snapshot().duplicate_total == 0
        assert subscriber.snapshot().gap_total == 0
        assert subscriber.snapshot().producer_state_count == 1
    finally:
        subscriber.close()
        old.close()
        restarted.close()
        context.term()


def test_invalid_live_transport_input_fails_before_send() -> None:
    with pytest.raises(ZmqLiveBusError):
        ZmqLivePublisher("http://invalid", high_watermark=1)
    with pytest.raises(ZmqLiveBusError, match="replica id"):
        ZmqLivePublisher(
            "inproc://invalid-replica",
            high_watermark=1,
            producer_replica_id="has space",
        )
    with pytest.raises(ZmqLiveBusError, match="boot epoch"):
        ZmqLivePublisher(
            "inproc://invalid-boot",
            high_watermark=1,
            producer_boot_epoch="not-a-uuid",
        )


def test_live_subscriber_supports_bounded_event_driven_wait() -> None:
    context = zmq.Context()
    endpoint = f"inproc://bounded-wait-{uuid4().hex}"
    publisher = ZmqLivePublisher(endpoint, high_watermark=8, context=context)
    subscriber = ZmqLiveSubscriber(
        (endpoint,), topics=("raw.qmt",), high_watermark=8, context=context
    )
    try:
        sleep(0.02)
        assert publisher.try_publish("raw.qmt", sequence=1, payload={"value": 1})
        messages = subscriber.poll(max_messages=1, timeout_ms=500)
        assert len(messages) == 1
        with pytest.raises(ZmqLiveBusError, match="timeout"):
            subscriber.poll(max_messages=1, timeout_ms=-1)
    finally:
        subscriber.close()
        publisher.close()
        context.term()


def test_live_transport_delivers_binary_header_and_original_payload_frames() -> None:
    context = zmq.Context()
    endpoint = f"inproc://binary-{uuid4().hex}"
    publisher = ZmqLivePublisher(endpoint, high_watermark=8, context=context)
    subscriber = ZmqLiveSubscriber(
        (endpoint,), topics=("raw.qmt",), high_watermark=8, context=context
    )
    try:
        sleep(0.02)
        header = b"fixed-binary-header"
        payload = b"\x00\xfforiginal-payload"
        assert publisher.try_publish_binary(
            "raw.qmt", sequence=1, header=header, payload=payload
        )
        received = _receive(subscriber, 1)
        assert len(received) == 1
        assert received[0].producer_replica_id == publisher.producer_replica_id
        assert received[0].producer_boot_epoch == publisher.producer_boot_epoch
        assert received[0].payload == {}
        assert received[0].binary_header == header
        assert received[0].binary_payload == payload
    finally:
        subscriber.close()
        publisher.close()
        context.term()


def test_opt_in_compact_binary_transport_uses_one_frame_and_round_trips() -> None:
    context = zmq.Context()
    endpoint = f"inproc://compact-binary-{uuid4().hex}"
    publisher = ZmqLivePublisher(
        endpoint, high_watermark=8, context=context, compact_binary=True
    )
    subscriber = ZmqLiveSubscriber(
        (endpoint,),
        topics=("book.output",),
        high_watermark=8,
        context=context,
        compact_binary=True,
    )
    try:
        sleep(0.02)
        assert publisher.try_publish_binary(
            "book.output", sequence=1, header=b"BKO2", payload=b"publication"
        )
        received = _receive(subscriber, 1)
        assert len(received) == 1
        assert received[0].topic == "book.output"
        assert received[0].binary_header == b"BKO2"
        assert received[0].binary_payload == b"publication"
        assert received[0].sequence == 1
    finally:
        subscriber.close()
        publisher.close()
        context.term()


def test_binary_preparation_builds_wire_without_sending_or_advancing_counters() -> None:
    context = zmq.Context()
    endpoint = f"inproc://binary-prepare-{uuid4().hex}"
    publisher = ZmqLivePublisher(
        endpoint, high_watermark=8, context=context, compact_binary=True
    )
    try:
        before = publisher.snapshot()
        receipt = publisher.prepare_binary(
            "book.output", sequence=1, header=b"BKO2", payload=b"publication"
        )
        after = publisher.snapshot()
        assert receipt["prepared"] is True
        assert receipt["compact_binary"] is True
        assert receipt["frame_count"] == 1
        assert receipt["wire_bytes"] > len(b"publication")
        assert before == after
    finally:
        publisher.close()
        context.term()


@pytest.mark.parametrize("compact_binary", [False, True])
def test_subscriber_binary_preparation_does_not_accept_or_advance_event_state(
    compact_binary: bool,
) -> None:
    context = zmq.Context()
    endpoint = f"inproc://subscriber-prepare-{uuid4().hex}"
    subscriber = ZmqLiveSubscriber(
        (endpoint,),
        topics=("book.output",),
        high_watermark=8,
        context=context,
        compact_binary=compact_binary,
    )
    try:
        before = subscriber.snapshot()
        receipt = subscriber.prepare_binary(
            "book.output", sequence=1, header=b"BKO2", payload=b"publication"
        )
        assert receipt["prepared"] is True
        assert receipt["compact_binary"] is compact_binary
        assert receipt["business_state_mutated"] is False
        assert subscriber.snapshot() == before
    finally:
        subscriber.close()
        context.term()


def test_compact_binary_sender_uses_single_nonblocking_frame() -> None:
    observed = []

    class Socket:
        def send(self, frame, **kwargs):
            observed.append((frame, kwargs))

    publisher = object.__new__(ZmqLivePublisher)
    publisher._socket = Socket()
    publisher._offered_total = 0
    publisher._would_block_total = 0
    assert publisher._send_frame(b"one-frame")
    assert observed == [
        (b"one-frame", {"flags": zmq.DONTWAIT, "copy": True})
    ]
    assert publisher._offered_total == 1


def test_compact_binary_frame_is_rejected_without_subscriber_opt_in() -> None:
    subscriber = object.__new__(ZmqLiveSubscriber)
    subscriber._compact_binary = False
    with pytest.raises(ZmqLiveBusError, match="requires opt-in"):
        subscriber._decode([b"book.output\x00DPB1malformed"])


def test_live_binary_transport_enforces_header_and_payload_bounds() -> None:
    context = zmq.Context()
    endpoint = f"inproc://binary-bounds-{uuid4().hex}"
    publisher = ZmqLivePublisher(
        endpoint,
        high_watermark=8,
        context=context,
        max_json_payload_bytes=32,
        max_binary_header_bytes=4,
        max_binary_payload_bytes=4,
    )
    try:
        with pytest.raises(ZmqLiveBusError, match="header exceeds"):
            publisher.try_publish_binary(
                "raw.qmt", sequence=1, header=b"12345", payload=b""
            )
        with pytest.raises(ZmqLiveBusError, match="payload exceeds"):
            publisher.try_publish_binary(
                "raw.qmt", sequence=1, header=b"1234", payload=b"12345"
            )
        with pytest.raises(ZmqLiveBusError, match="JSON payload exceeds"):
            publisher.try_publish("public.l2", sequence=1, payload={"value": "x" * 32})
    finally:
        publisher.close()
        context.term()
