import pytest

from realtime.runtime.book_partition import RouteTable, Packet
from realtime.runtime.book_dispatcher import BookDispatcher
from realtime.tests.runtime.test_live_stages import fact
from dataclasses import replace
from realtime.streaming import FeedKind, RawGap


def routes():
    return RouteTable(1, {"600900.SH": 0, "000333.SZ": 1}, partitions=2)


def test_route_is_frozen_and_three_feeds_share_owner():
    values = {"600900.SH":0}
    table = RouteTable(1, values, partitions=1)
    values["600900.SH"] = 5
    assert table.partition("600900.SH") == 0
    with pytest.raises(AttributeError): table.version = 2
    dispatch = BookDispatcher(table, max_items=10, max_bytes=100000, max_age_ns=999999)
    for index, feed in enumerate((FeedKind.L2_QUOTE, FeedKind.L2_ORDER, FeedKind.L2_TRANSACTION), 1):
        dispatch.offer(replace(fact(), symbol="600900.SH", feed_kind=feed, source_sequence=index), now_ns=100)
    packets = [dispatch.take(0, now_ns=101) for _ in range(3)]
    assert [p.dispatch_sequence for p in packets] == [1,2,3]
    assert all(Packet.decode(p.encode()) == p for p in packets)


def test_gap_broadcast_and_partition_isolation():
    dispatch = BookDispatcher(routes(), max_items=1, max_bytes=100000, max_age_ns=100)
    dispatch.offer(replace(fact(), symbol="600900.SH"), now_ns=1)
    dispatch.offer(replace(fact(), symbol="600900.SH", source_sequence=2), now_ns=2)
    assert dispatch.queues[0].failure == "max_items"
    dispatch.offer(replace(fact(), symbol="000333.SZ", source_sequence=3), now_ns=3)
    assert dispatch.take(1, now_ns=4).partition == 1


def test_bad_routes_and_packet_corruption():
    for assignment in ({}, {"bad":0}, {"600900.SH":2}, {"600900.SH":True}):
        with pytest.raises(ValueError): RouteTable(1, assignment, partitions=2)
    with pytest.raises(ValueError): Packet.decode(b"not-a-private-frame")
    dispatch = BookDispatcher(routes(), max_items=1, max_bytes=100000, max_age_ns=100)
    assert dispatch.offer(replace(fact(), symbol="999999.SH"), now_ns=1) == ()
    assert dispatch.rejected_unknown == 1


def test_global_gap_reaches_each_partition_without_changing_identity():
    dispatch = BookDispatcher(routes(),max_items=10,max_bytes=100000,max_age_ns=100)
    gap = RawGap(source_id="qmt",source_session_id="session",source_generation=1,
                 feed_kind=FeedKind.L2_ORDER,symbol=None,source_sequence_start=1,
                 source_sequence_end=2,sequence_start=1,sequence_end=2,reason="test_gap",
                 detected_at_utc_ns=1)
    assert dispatch.offer(gap,now_ns=1) == (0,1)
    assert dispatch.take(0,now_ns=2).fact() == gap
    assert dispatch.take(1,now_ns=2).fact() == gap


def test_buffered_receive_timestamp_is_not_used_as_current_queue_clock():
    dispatch=BookDispatcher(routes(),max_items=10,max_bytes=100000,max_age_ns=100)
    dispatch.offer(replace(fact(),symbol="600900.SH"),now_ns=10,received_ns=1)
    assert dispatch.take(0,now_ns=11).e0==1
    dispatch.offer(replace(fact(),symbol="600900.SH",source_sequence=2),now_ns=12,received_ns=2)
    assert dispatch.take(0,now_ns=13).e0==2


def test_decode_does_not_reserialize_entire_packet(monkeypatch):
    packet=Packet.from_fact(fact(),route=routes().sha256,partition=0,dispatch_sequence=1,e0=1)
    wire=packet.encode()
    monkeypatch.setattr(Packet,"encode",lambda self: (_ for _ in ()).throw(AssertionError("second payload encoding")))
    assert Packet.decode(wire)==packet
