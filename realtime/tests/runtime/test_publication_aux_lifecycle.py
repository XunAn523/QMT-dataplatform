import gc,json,weakref
from realtime.split_runtime.l2_output import PublicationObservations
from realtime.split_runtime.aux_snapshot import pack,render


def test_publication_records_stay_encoded_until_auxiliary_render():
    observation=PublicationObservations()
    observation.record(dict(source_sequence=64,symbol='600900.SH'),1,2,3,4,True)
    expected=observation.metrics()
    primitive=observation.metrics(encoded=True)
    assert 'records' not in primitive and 'maximum_records' not in primitive
    assert json.loads(render(pack(dict(publication_observations=primitive))))['publication_observations']==expected
    assert isinstance(observation.rows[0],bytes)


def test_twenty_virtual_day_latest_workers_drain_and_release(tmp_path):
    from scripts.verify.acceptance_resources import resident_bytes,resource_trend,gc_state,write_test_evidence
    from datetime import date,timedelta
    from realtime.split_runtime.infra import ProcessOwner,SessionState,encode
    from realtime.split_runtime.auxiliary_io import AuxiliaryOperation
    from realtime.split_runtime.owner_latest_io import OwnerLatestIO
    from realtime.split_runtime.cleanup import clean_session
    from realtime.split_runtime.protocol import timestamp
    owner=ProcessOwner(tmp_path/'realtime-split','l2');refs=[];samples=[];initial_gc=gc_state()
    assert initial_gc['enabled']
    try:
        for index in range(20):
            day=(date(2026,11,20)+timedelta(days=index)).isoformat()
            state=SessionState(owner,day)
            preopen_rss=resident_bytes()
            operation=AuxiliaryOperation('status',dict(root=str(owner.root)))
            worker=OwnerLatestIO(operation,encoded_operation=True,max_items=4,max_bytes=4096,finalizer=operation.close)
            # Preopen clears only this virtual day's dedicated state.
            assert state.get('book:600900.SH') is None
            for sequence in range(32):
                assert worker.offer_encoded('status',encode(dict(sample_index=sequence)))
            trade_rss=resident_bytes();child_rss=resident_bytes(operation.process.pid)
            worker.close()
            assert state.get('book:600900.SH') is None
            assert json.loads((owner.root/'status-l2.json').read_bytes())==dict(sample_index=31)
            assert not worker.pending and worker.bytes==0
            assert operation.process.poll()==0 and not operation.reader.is_alive()
            class Drained:
                def close(self):pass
            assert clean_session(owner=owner,state=state,now_ns=timestamp(day,15,40),
                io=Drained(),incident=lambda *_:None)
            assert state.get('book:600900.SH') is None and state.get('cleaned')
            pending_items=len(worker.pending)+len(worker.io._items)
            pending_bytes=worker.bytes+worker.io._bytes+worker.io._inflight_bytes
            child_alive=int(operation.process.poll() is None)
            state.close();refs.append(weakref.ref(operation));del operation,worker,state
            before_gc=gc_state()
            row=dict(cycle=index,day=day,rss_bytes=resident_bytes(),preopen_rss_bytes=preopen_rss,
                trade_rss_bytes=trade_rss,sampled_child_rss_bytes=child_rss,pending_items=pending_items,
                pending_bytes=pending_bytes,live_children=child_alive,
                retained_operations=sum(ref() is not None for ref in refs),gc_before_collect=before_gc,
                gc_uncollectable=sum(s['uncollectable'] for s in before_gc['generation_stats'])-
                    sum(s['uncollectable'] for s in initial_gc['generation_stats']))
            gc.collect()  # Test process only. Runtime GC remains enabled.
            assert all(ref() is None for ref in refs)
            row.update(after_collect_rss_bytes=resident_bytes(),gc_after_collect=gc_state(),
                unreclaimed_operations_after_collect=sum(ref() is not None for ref in refs))
            samples.append(row)
        report=dict(summary=resource_trend(samples),cycles=samples,initial_gc=initial_gc,
            runtime_gc_disabled=False,forced_gc='offline test only; trend uses measurements BEFORE collect')
        (tmp_path/'virtual-day-lifecycle.json').write_text(json.dumps(report,indent=2),encoding='utf8')
        write_test_evidence('virtual-day-lifecycle.json',report)
        assert report['summary']['pass'],report['summary']
    finally:owner.close()
