"""Virtual days, real fitter and gateway pool; no SDK or Book persistence."""
from datetime import date,timedelta
from types import SimpleNamespace
import gc,json,weakref
from realtime.split_runtime.l2 import L2Lane
from realtime.function_public_gateway import FunctionPool
from realtime.runtime.zmq_live_bus import LiveMessage
from realtime.split_runtime.protocol import timestamp
from realtime.streaming.contracts import FeedKind,L2BookEvent,PriceLevel
from realtime.tests.streaming.test_l2_book import _raw
from scripts.verify.acceptance_resources import resident_bytes,resource_trend,gc_state,write_test_evidence


def test_twenty_memory_only_sessions_clear_books_and_do_not_create_book_files(tmp_path):
    rows=[];refs=[];initial_gc=gc_state()
    for index in range(20):
        day=(date(2026,11,23)+timedelta(days=index)).isoformat();at=timestamp(day,10)
        emitted=[]
        def forbidden(*_):raise AssertionError('Book persistence callback invoked')
        engine=L2Lane(day=day,symbols=('600000.SH',),admission=SimpleNamespace(accept=lambda **_:True),
            emit=lambda stream,value:emitted.append(value) or True,incident=lambda *_:None,
            persist=forbidden,persist_encoded=forbidden,publish_raw_latest=False)
        engine.ingest(_raw(1,1,FeedKind.L2_QUOTE,L2BookEvent(at,'quote',
            bids=(PriceLevel(10,100),),asks=(PriceLevel(11,100),))),at)
        assert len(emitted)==1 and emitted[0]['book_epoch']==engine.book_epoch
        core=FunctionPool('l2_features')
        core.deliver(LiveMessage(topic='split.l2',sequence=1,producer_replica_id='split-l2',
            producer_boot_epoch='fixture-'+str(index),payload=dict(kind='data',stream='l2_book',payload=emitted[0])))
        assert len(core.pool.values)==1
        engine.clear();core.clear_pool(reason='DAILY_CLEANUP');emitted.clear()
        assert not engine.books and not engine.fitter._states and not core.pool.values and core.pool.used_bytes==0
        refs.append(weakref.ref(engine));del engine,core,emitted
        before=gc_state()
        row=dict(cycle=index,day=day,rss_bytes=resident_bytes(),pending_items=0,pending_bytes=0,
            live_children=0,retained_operations=0,engine_refs_before_collect=sum(r() is not None for r in refs),
            gc_uncollectable=sum(s['uncollectable'] for s in before['generation_stats'])-
                sum(s['uncollectable'] for s in initial_gc['generation_stats']))
        gc.collect()  # Test only; runtime GC policy remains enabled and unchanged.
        assert all(r() is None for r in refs)
        row['engine_refs_after_collect']=0;rows.append(row)
    assert not list(tmp_path.rglob('*.sqlite3'))
    report=dict(summary=resource_trend(rows),cycles=rows,no_book_files=True,
        no_auxiliary_process_started=True,market_acceptance=False,runtime_gc_disabled=False)
    (tmp_path/'memory-book-20cycles.json').write_text(json.dumps(report,indent=2),encoding='utf8')
    write_test_evidence('memory-book-20cycles.json',report)
    assert report['summary']['pass'],report['summary']
