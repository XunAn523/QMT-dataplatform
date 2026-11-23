import multiprocessing
import os
from types import SimpleNamespace
import pytest

from realtime.runtime.hotpath_timing_ring import TimingRing
from realtime.runtime.hotpath_probe import GatewayHotpathProbe

IDENTITY=dict(boot_id="test-machine-boot",producer_replica_id="r0",producer_boot_epoch="b"*32,release="a"*40)
pytestmark=pytest.mark.skipif(os.name != "posix",reason="Linux timing side-channel locking contract")


def _read_child(path,queue):
    with TimingRing(path,identity=IDENTITY,capacity=2) as reader:
        queue.put(reader.lookup(1,"trigger"))


def test_separate_process_fixed_ring_adopted_identity(tmp_path):
    path=tmp_path/"ring"
    with TimingRing(path,identity=IDENTITY,capacity=2,writer=True) as writer:
        assert writer.record(1,12345,"trigger")
        ctx=multiprocessing.get_context("spawn")
        queue=ctx.Queue(maxsize=1)
        child=ctx.Process(target=_read_child,args=(path,queue))
        child.start()
        try:
            assert queue.get(timeout=15) == 12345
            child.join(timeout=15)
            assert child.exitcode == 0
        finally:
            if child.is_alive(): child.terminate(); child.join(timeout=5)
            queue.close(); queue.join_thread()
        assert path.stat().st_size == 4096+2*64


def test_overwrite_wrong_trigger_wrong_epoch_and_torn_slot_are_missing(tmp_path):
    path=tmp_path/"ring"
    with TimingRing(path,identity=IDENTITY,capacity=2,writer=True) as writer:
        with TimingRing(path,identity=IDENTITY,capacity=2) as reader:
            assert reader.lookup(1,"trigger") is None
            writer.record(1,100,"trigger")
            assert reader.lookup(1,"other") is None
            assert reader.lookup(1,"trigger") == 100
            writer.record(3,200,"trigger")
            assert reader.lookup(1,"trigger") is None
            assert reader.lookup(3,"trigger") == 200
            writer._map[4096+64:4096+64+8]=b"\0"*8
            assert reader.lookup(3,"trigger") is None
        with pytest.raises(ValueError,match="mismatch"):
            TimingRing(path,identity={**IDENTITY,"producer_boot_epoch":"c"*32},capacity=2)
        assert writer.record(2,100,"trigger") is False
        assert writer.write_failures == 1
    with pytest.raises(FileExistsError): TimingRing(path,identity=IDENTITY,capacity=2,writer=True)


@pytest.mark.parametrize("elapsed,violations", [(999999,0),(1000000,1),(1000001,1)])
def test_public_exact_counter_requires_actual_producer_and_trigger(tmp_path,elapsed,violations):
    path=tmp_path/"ring"
    with TimingRing(path,identity=IDENTITY,capacity=2,writer=True) as writer:
        writer.record(1,100,"trigger")
        with TimingRing(path,identity=IDENTITY,capacity=2) as reader:
            probe=GatewayHotpathProbe(timing_readers={("r0","b"*32):reader})
            msg=SimpleNamespace(producer_replica_id="r0",producer_boot_epoch="b"*32,
                                sequence=1,received_mono_ns=200)
            envelope=dict(event_id="book-event",payload=dict(trigger_event_id="trigger"))
            probe.received(envelope,msg)
            probe.before_send(dict(event_id="book-event",subscription_id="s"),100+elapsed)
            report=probe.snapshot()
            assert report["public_samples"] == 1
            assert report["public_ge_1ms"] == violations
            assert report["public_max_ns"] == elapsed
            msg.producer_boot_epoch="c"*32
            probe.received(envelope,msg)
            probe.before_send(dict(event_id="book-event"),100+elapsed)
            assert probe.snapshot()["public_missing"] == 1


def test_real_worker_to_public_book_send_association_without_wire_metadata(tmp_path):
    from dataclasses import replace
    from time import perf_counter_ns
    from fastapi.testclient import TestClient
    from realtime.runtime.hotpath_probe import WorkerHotpathProbe
    from realtime.runtime.live_stages import L2LiveWorker,GatewayLiveWorker,QmtSourceLivePublisher
    from realtime.streaming.l2_fit import L2Fitter
    from realtime.tests.runtime.test_live_stages import Publisher,Subscriber,fact
    from realtime.tests.streaming.test_ws_gateway import service
    from realtime.ws_gateway.app import create_app
    realtime=service()
    source,out=Publisher(),Publisher()
    QmtSourceLivePublisher(source).publish(fact())
    t0=perf_counter_ns()
    with TimingRing(tmp_path/"ring",identity=IDENTITY,capacity=2,writer=True) as writer:
        worker_probe=WorkerHotpathProbe(replica="r0",timing_writer=writer)
        worker=L2LiveWorker(subscriber=Subscriber([replace(source.messages[0],received_mono_ns=t0)]),
             publisher=out,fitter=L2Fitter(max_depth=10),hotpath_probe=worker_probe)
        worker.pump(max_messages=1)
        assert writer.writes == 1
        with TimingRing(tmp_path/"ring",identity=IDENTITY,capacity=2) as reader:
            probe=GatewayHotpathProbe(timing_readers={("r0","b"*32):reader})
            message=replace(out.messages[0],received_mono_ns=perf_counter_ns(),
                            producer_replica_id="r0",producer_boot_epoch="b"*32)
            with TestClient(create_app(realtime,book_send_observer=probe.before_send)).websocket_connect("/ws/l2-book") as ws:
                ws.send_json(dict(op="subscribe",source_id="qmt",stream="l2-book",symbols=[fact().symbol],depth=10))
                ws.receive_json()
                GatewayLiveWorker(subscriber=Subscriber([message]),hub=realtime.hub,book_hotpath_probe=probe).pump(max_messages=1)
                event=ws.receive_json()
                assert "T0" not in event["payload"]
            stats=probe.snapshot()
            assert stats["public_samples"] == 1 and stats["public_missing"] == 0
            assert stats["traces"][0]["T0"] == t0
            assert stats["public_max_ns"] == stats["traces"][0]["T9"]-t0
