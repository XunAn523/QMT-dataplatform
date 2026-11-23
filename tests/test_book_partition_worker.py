from dataclasses import replace
import json
import struct
import pytest
from realtime.runtime.book_partition import RouteTable, Packet
from realtime.runtime.book_partition_worker import PartitionWorker, Publication
from realtime.runtime.book_ownership import OwnerLease
from realtime.tests.runtime.test_live_stages import fact
from realtime.providers.qmt import normalize_qmt_raw
from realtime.streaming.l2_fit import L2Fitter


def test_full_payload_matches_reference_and_shadow_is_not_authoritative():
    routes=RouteTable(1,{fact().symbol:0},partitions=1)
    worker=PartitionWorker(routes,partition=0,replica="r1")
    reference=L2Fitter(max_depth=10,checkpoint_writes_enabled=False)
    for sequence in range(1,5):
        raw=replace(fact(),source_sequence=sequence,feed_sequence=sequence)
        packet=Packet.from_fact(raw,route=routes.sha256,partition=0,dispatch_sequence=sequence,e0=1)
        output=worker.process(packet)
        expected=reference.apply(normalize_qmt_raw(raw)[0])
        assert output[0].envelope()["payload"] == expected
        assert output[0].authoritative is False
        assert output[0].timestamps["T5"] >= output[0].timestamps["T3"]


def test_owner_close_and_packet_gap_fail_closed(tmp_path):
    routes=RouteTable(1,{fact().symbol:0},partitions=1)
    lease=OwnerLease(tmp_path,partition=0,owner="r0",route=routes.sha256,
                     expected_previous_epoch=0,recovered_cursor=0,required_cursor=0)
    worker=PartitionWorker(routes,partition=0,replica="r0",lease=lease)
    packet=Packet.from_fact(fact(),route=routes.sha256,partition=0,dispatch_sequence=2,e0=1)
    with pytest.raises(RuntimeError,match="dispatch_gap"): worker.process(packet)
    assert worker.failure == "dispatch_gap"
    lease.close()


def test_public_sequence_is_not_renumbered_by_partition():
    routes=RouteTable(1,{fact().symbol:1},partitions=2)
    worker=PartitionWorker(routes,partition=1,replica="r0")
    output=worker.process(Packet.from_fact(fact(),route=routes.sha256,partition=1,dispatch_sequence=1,e0=1))
    assert output[0].envelope()["payload"]["source_sequence"] == fact().source_sequence


def test_each_packet_raw_fact_is_decoded_once(monkeypatch):
    routes=RouteTable(1,{fact().symbol:0},partitions=1)
    worker=PartitionWorker(routes,partition=0,replica="r0")
    calls=[]
    original=Packet.fact
    monkeypatch.setattr(Packet,"fact",lambda self:(calls.append(1),original(self))[1])
    worker.process(Packet.from_fact(fact(),route=routes.sha256,partition=0,dispatch_sequence=1,e0=1))
    assert len(calls)==1


def test_publication_decode_reuses_its_validated_envelope(monkeypatch):
    import realtime.runtime.book_partition_worker as module

    routes=RouteTable(1,{fact().symbol:0},partitions=1)
    worker=PartitionWorker(routes,partition=0,replica="r0")
    output=worker.process(Packet.from_fact(
        fact(),route=routes.sha256,partition=0,dispatch_sequence=1,e0=1,
    ))[0]
    decoded=Publication.decode(output.encode())
    expected=decoded.envelope()

    def unexpected_decode(*_args,**_kwargs):
        raise AssertionError("validated public envelope was decoded twice")

    monkeypatch.setattr(module,"decode_public_live_envelope",unexpected_decode)
    assert decoded.envelope() == expected


def test_publication_uses_compact_v2_metadata_and_reads_legacy_v1():
    routes=RouteTable(1,{fact().symbol:0},partitions=1)
    output=PartitionWorker(routes,partition=0,replica="r0").process(Packet.from_fact(
        fact(),route=routes.sha256,partition=0,dispatch_sequence=1,e0=1,
    ))[0]

    current=output.encode()
    assert current[:4] == b"BKO2"
    assert Publication.decode(current) == output

    metadata={name:getattr(output,name) for name in (
        "key","partition","replica","epoch","route","e0","authoritative","timestamps",
    )}
    encoded=json.dumps(metadata,sort_keys=True,separators=(",",":"),allow_nan=False).encode()
    legacy=struct.pack(">4sIII",b"BKO1",len(encoded),len(output.header),len(output.payload))
    decoded=Publication.decode(legacy+encoded+output.header+output.payload)
    assert decoded == output
