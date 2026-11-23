from types import SimpleNamespace
import pytest
from realtime.split_runtime.l2 import L2Lane
from realtime.split_runtime.l2_preparation import prepare_lane


def test_book_generation_never_invokes_a_persistence_callback(monkeypatch):
    from realtime.tests.runtime.test_split_l2_stage_timing import run
    calls=[];original=L2Lane.__init__
    def init(self,**options):
        options['persist']=lambda *args:calls.append(args) or True
        return original(self,**options)
    monkeypatch.setattr(L2Lane,'__init__',init)
    engine=run(monkeypatch)
    assert engine.stats['fitted']==1
    assert calls==[],'Book processing invoked disk checkpoint handoff'
    assert engine.storage_mode=='MEMORY_ONLY_V1'


def test_startup_never_reads_book_snapshot_timeline_or_sequence():
    reads=[]
    engine=L2Lane(day='2026-11-23',symbols=('600900.SH',),
        admission=SimpleNamespace(accept=lambda **_:True),emit=lambda *_:True,
        persist=lambda *_:pytest.fail('checkpoint offered'),incident=lambda *_:None,publish_raw_latest=False)
    def read(key,default=None):
        reads.append(key)
        assert not key.startswith('book:'),'legacy disk Book was read'
        return default
    value=prepare_lane(engine,read,now_ns=1,incident=engine.incident)
    assert not engine.books and engine.source_clock.max_source_time_ns is None
    assert value['recovered_symbols']==0 and value['restore_enabled'] is False


def test_book_sqlite_auxiliary_kind_is_retired_before_starting_a_child(tmp_path):
    from realtime.split_runtime.auxiliary_io import AuxiliaryOperation
    from realtime.split_runtime.infra import ProcessOwner
    owner=ProcessOwner(tmp_path/'realtime-split','l2');children=[]
    try:
        with pytest.raises(ValueError,match='invalid auxiliary operation'):
            children.append(AuxiliaryOperation('book',dict(root=str(owner.root)),day='2026-11-23'))
    finally:
        for child in children:child.close()
        owner.close()
    assert not list(tmp_path.rglob('*.sqlite3'))


def test_gateway_discards_old_owner_book_and_accepts_new_low_sequence():
    from realtime.function_public_gateway import FunctionPool
    from realtime.runtime.zmq_live_bus import LiveMessage
    from realtime.tests.runtime.test_prepared_book_ipc import book
    core=FunctionPool('l2_features')
    def data(boot,epoch,sequence):
        return LiveMessage(topic='split.l2',sequence=sequence,payload=dict(kind='data',stream='l2_book',
            payload=dict(book(sequence),book_epoch=epoch)),producer_replica_id='split-l2',producer_boot_epoch=boot)
    core.deliver(data('old','host:100',100))
    assert core.pool.values
    core.deliver(LiveMessage(topic='split.l2',sequence=1,payload=dict(kind='status',ready=False,
        book_runtime_epoch='host:200'),producer_replica_id='split-l2',producer_boot_epoch='new'))
    assert not core.pool.values,'old owner Book survived volatile owner replacement'
    core.deliver(data('new','host:200',1))
    assert next(iter(core.pool.values.values()))[1]['book_sequence']==1
    core.deliver(data('old','host:100',200))
    assert next(iter(core.pool.values.values()))[1]['book_sequence']==1


def test_order_before_first_valid_quote_cannot_publish_an_empty_book():
    from realtime.tests.streaming.test_l2_book import _raw
    from realtime.streaming.contracts import FeedKind,L2BookEvent,PriceLevel
    from realtime.split_runtime.protocol import timestamp
    values=[];day='2026-11-23';moment=timestamp(day,10)
    engine=L2Lane(day=day,symbols=('600000.SH',),admission=SimpleNamespace(accept=lambda **_:True),
        emit=lambda stream,value:values.append(value) or True,incident=lambda *_:None,publish_raw_latest=False)
    engine.ingest(_raw(1,1,FeedKind.L2_ORDER,L2BookEvent(moment,'order',price=10,quantity=100,direction=1,order_id=1,order_type=1)),moment)
    assert not values and not engine.books
    engine.ingest(_raw(2,1,FeedKind.L2_QUOTE,L2BookEvent(moment+1,'quote',
        bids=(PriceLevel(10,100),),asks=(PriceLevel(11,100),))),moment+1)
    assert len(values)==1 and values[0]['book_epoch']==engine.book_epoch
    assert values[0]['bids'] and values[0]['asks']
    engine.gap(None,'TEST_GAP',moment+2)
    engine.ingest(_raw(3,2,FeedKind.L2_ORDER,L2BookEvent(moment+3,'order',price=10,quantity=100,
        direction=1,order_id=2,order_type=1)),moment+3)
    assert engine.books['600000.SH']['source_time_ns']==moment+1
    assert 'TEST_GAP' in engine.books['600000.SH']['diagnostic_reasons']


def test_owner_fence_uses_constant_state_for_long_running_replacements():
    from realtime.split_runtime.book_epoch import BookEpochFence
    fence=BookEpochFence()
    for n in range(1,2001):assert fence.observe('host:'+str(n),'producer-'+str(n))=='RESET'
    assert fence.observe('host:1','producer-1')=='REJECTED'
    assert fence.observe(None,'old-legacy-owner')=='REJECTED'
    assert fence.observe('another-host:2001','foreign')=='REJECTED'
    assert fence.observe('host:2000','wrong-producer')=='REJECTED'
    assert fence.observe('host:2000','producer-2000')=='UNCHANGED'
    assert len(fence.__dict__)==5 and not any(isinstance(v,(list,dict,set)) for v in fence.__dict__.values())


def test_status_child_rejects_hidden_book_snapshots_and_serializes_two_background_callers(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    import json,os
    from realtime.split_runtime.auxiliary_io import AuxiliaryOperation,serialized_checked,RemoteAuxiliaryError
    from realtime.split_runtime.infra import ProcessOwner,encode
    owner=ProcessOwner(tmp_path/'realtime-split','l2')
    operation=AuxiliaryOperation('status',dict(root=str(owner.root)));call=serialized_checked(operation)
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            jobs=[pool.submit(call,'status' if n%2 else '__hotpath_tail__',encode(dict(sample_index=n))) for n in range(40)]
            assert all(job.result(timeout=5)=='CONFIRMED' for job in jobs)
        assert not operation.fenced and operation.process.pid!=os.getpid()
        previous=(owner.root/'status-l2.json').read_bytes()
        with pytest.raises(RemoteAuxiliaryError):call('status',encode(dict(payload=dict(bids=[],asks=[]))))
        assert (owner.root/'status-l2.json').read_bytes()==previous
        assert json.loads(previous)['sample_index']%2==1
        assert not list(owner.root.rglob('*.sqlite3'))
    finally:operation.close();owner.close()
