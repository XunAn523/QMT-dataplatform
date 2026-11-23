from dataclasses import replace
import hashlib
import pytest

from realtime.runtime.book_partition import RouteTable,Packet
from realtime.runtime.book_partition_worker import PartitionWorker
from realtime.runtime.book_ownership import OwnerLease
from realtime.runtime.book_recovery import seal_bundle,recover_worker
from realtime.tests.runtime.test_live_stages import fact


def test_sealed_bundle_ties_cursor_source_epoch_and_state_to_fenced_owner(tmp_path):
    routes=RouteTable(1,{fact().symbol:0},partitions=1)
    lease=OwnerLease(tmp_path/'owner',partition=0,owner='r0',route=routes.sha256,
        expected_previous_epoch=0,recovered_cursor=0,required_cursor=0)
    worker=PartitionWorker(routes,partition=0,replica='r0',lease=lease)
    worker.process(Packet.from_fact(fact(),route=routes.sha256,partition=0,dispatch_sequence=1,e0=1))
    path=tmp_path/'snapshot.json'
    receipt=seal_bundle(worker,path)
    assert receipt['sha256']==hashlib.sha256(path.read_bytes()).hexdigest()
    with pytest.raises(RuntimeError,match='sealed'): worker.process(None)
    lease.close()
    recovered=recover_worker(routes,path,expected_sha256=receipt['sha256'],authority_root=tmp_path/'owner',
        partition=0,replica='r1',expected_previous_epoch=1,required_cursor=1)
    try:
        assert recovered.cursor==1 and recovered.lease.epoch==2
        raw=replace(fact(),source_sequence=2,feed_sequence=2)
        actual=recovered.process(Packet.from_fact(raw,route=routes.sha256,partition=0,dispatch_sequence=2,e0=1))[0]
        from realtime.providers.qmt import normalize_qmt_raw
        assert actual.envelope()['payload']==worker.fitter.apply(normalize_qmt_raw(raw)[0])
    finally: recovered.lease.close()


def test_recovery_refuses_corrupt_bundle_before_claim_and_never_overwrites(tmp_path):
    routes=RouteTable(1,{fact().symbol:0},partitions=1)
    path=tmp_path/'bad.json';path.write_bytes(b'{}')
    with pytest.raises(ValueError):
        recover_worker(routes,path,expected_sha256='0'*64,authority_root=tmp_path/'untouched',
            partition=0,replica='r1',expected_previous_epoch=0,required_cursor=0)
    assert not (tmp_path/'untouched').exists()


def test_owner_rejects_wrong_checkpoint_hash_without_advancing_epoch(tmp_path):
    lease=OwnerLease(tmp_path,partition=0,owner='r0',route='a'*64,
        expected_previous_epoch=0,recovered_cursor=0,required_cursor=0)
    lease.seal(checkpoint_cursor=5,checkpoint_sha256='b'*64);lease.close()
    with pytest.raises(ValueError,match='checkpoint_hash'):
        OwnerLease(tmp_path,partition=0,owner='r1',route='a'*64,
            expected_previous_epoch=1,recovered_cursor=5,required_cursor=5,
            expected_checkpoint_sha256='c'*64)


def test_recovery_rejects_behind_cursor_and_epoch_changes_after_restore(tmp_path):
    routes=RouteTable(1,{fact().symbol:0},partitions=1)
    root=tmp_path/'authority'
    lease=OwnerLease(root,partition=0,owner='r0',route=routes.sha256,
        expected_previous_epoch=0,recovered_cursor=0,required_cursor=0)
    worker=PartitionWorker(routes,partition=0,replica='r0',lease=lease)
    worker.process(Packet.from_fact(fact(),route=routes.sha256,partition=0,dispatch_sequence=1,e0=1))
    path=tmp_path/'recovery.json';receipt=seal_bundle(worker,path);lease.close()
    arguments=dict(expected_sha256=receipt['sha256'],authority_root=root,partition=0,
        replica='r1',expected_previous_epoch=1)
    with pytest.raises(ValueError,match='not_caught_up'): recover_worker(routes,path,required_cursor=2,**arguments)
    recovered=recover_worker(routes,path,required_cursor=1,**arguments)
    try:
        raw=replace(fact(),source_generation=2,source_sequence=2,feed_sequence=2)
        with pytest.raises(RuntimeError,match='source_epoch_change'):
            recovered.process(Packet.from_fact(raw,route=routes.sha256,partition=0,dispatch_sequence=2,e0=1))
    finally: recovered.lease.close()
