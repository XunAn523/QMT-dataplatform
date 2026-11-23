from dataclasses import replace
import hashlib
import json
import multiprocessing as mp
import pytest

from realtime.runtime.book_partition import RouteTable, Packet
from realtime.runtime.book_partition_worker import PartitionWorker
from realtime.runtime.book_ownership import OwnerLease
from realtime.streaming.l2_checkpoint import InMemoryL2CheckpointStore
from realtime.tests.runtime.test_live_stages import fact


def test_old_checkpoint_cold_takeover_preserves_full_payload_and_sequence(tmp_path):
    routes=RouteTable(1,{fact().symbol:0},partitions=1)
    store=InMemoryL2CheckpointStore()
    root=tmp_path/"owner"
    first=OwnerLease(root,partition=0,owner="r0",route=routes.sha256,expected_previous_epoch=0,recovered_cursor=0,required_cursor=0)
    worker=PartitionWorker(routes,partition=0,replica="r0",lease=first,checkpoint_store=store)
    for n in range(1,4):
        packet=Packet.from_fact(replace(fact(),source_sequence=n,feed_sequence=n),route=routes.sha256,partition=0,dispatch_sequence=n,e0=1)
        worker.process(packet)
    worker.fitter.persist_all_checkpoints()
    digest=hashlib.sha256(json.dumps(store.load_all(),sort_keys=True).encode()).hexdigest()
    first.seal(checkpoint_cursor=3,checkpoint_sha256=digest);first.close()
    second=OwnerLease(root,partition=0,owner="r1",route=routes.sha256,expected_previous_epoch=1,recovered_cursor=3,required_cursor=3)
    restored=PartitionWorker(routes,partition=0,replica="r1",lease=second,checkpoint_store=store,recovered_cursor=3)
    packet=Packet.from_fact(replace(fact(),source_sequence=4,feed_sequence=4),route=routes.sha256,partition=0,dispatch_sequence=4,e0=1)
    # Reference continues the unchanged in-memory fitter, bypassing its fenced publishing lease.
    from realtime.providers.qmt import normalize_qmt_raw
    expected=worker.fitter.apply(normalize_qmt_raw(packet.fact())[0])
    actual=restored.process(packet)[0]
    assert actual.envelope()["payload"]==expected
    assert actual.epoch==2 and actual.authoritative
    second.close()


def _hold_owner(root,pipe):
    lease=OwnerLease(root,partition=0,owner="r0",route="a"*64,expected_previous_epoch=0,recovered_cursor=0,required_cursor=0)
    pipe.send("ready")
    pipe.recv()
    lease.close()


def test_os_releases_fencing_lock_after_only_our_child_crashes(tmp_path):
    context=mp.get_context("spawn")
    parent,child=context.Pipe()
    process=context.Process(target=_hold_owner,args=(str(tmp_path/"authority"),child))
    process.start();child.close()
    try:
        assert parent.poll(10) and parent.recv()=="ready"
        with pytest.raises((OSError,RuntimeError)):
            OwnerLease(tmp_path/"authority",partition=0,owner="r1",route="a"*64,
                       expected_previous_epoch=1,recovered_cursor=0,required_cursor=0)
        process.terminate();process.join(timeout=3)
        assert not process.is_alive()
        second=OwnerLease(tmp_path/"authority",partition=0,owner="r1",route="a"*64,
                          expected_previous_epoch=1,recovered_cursor=0,required_cursor=0)
        assert second.epoch==2
        second.close()
    finally:
        if process.is_alive(): process.terminate();process.join(timeout=3)
        parent.close()
