from dataclasses import replace

from realtime.split_runtime.blocking_observation import ActivityRecorder,PreworkerObservations
from realtime.tests.runtime.test_private_source_timing import fact


def test_busy_interval_is_located_without_claiming_scheduler_causation():
    now=[1];cpu=[1]
    activity=ActivityRecorder(clock=lambda:now[0],cpu=lambda:cpu[0])
    token=activity.begin('status_checkpoint');now[0]=180_000_001;cpu[0]=101;activity.finish(token)
    overlap=activity.overlap(10,180_000_000)
    assert overlap['intervals'][0]['stage']=='status_checkpoint'
    assert overlap['intervals'][0]['thread_cpu_ns']==100
    assert 'UNVERIFIED' in overlap['meaning']
    class Reader:
        def read(self,raw):return dict(callback_mono_ns=1,enqueue_mono_ns=2,dequeue_mono_ns=100,
            encode_started_mono_ns=110,send_started_mono_ns=120)
        def metrics(self):return {}
    observer=PreworkerObservations(activity,Reader())
    raw=replace(fact(),metadata={'received_at_mono_ns':1})
    observer.record(raw,180_000_000,180_000_100)
    result=observer.metrics();row=result['maxima']['callback_to_worker']
    assert result['stages']['callback_to_receive']['ge_1ms']==1 and row['diagnostic_complete']
    assert row['source_stages_ns']['source_queue_wait']==98
    assert row['source_stages_ns']['source_send_start_to_local_receive']==179_999_880
    assert sum(row['source_stages_ns'].values())==180_000_099
    assert row['activity']['intervals'][0]['stage']=='status_checkpoint'


def test_activity_budget_and_publication_maxima_survive_sample_eviction():
    from realtime.split_runtime.l2_output import PublicationObservations
    observer=PublicationObservations();identity=dict(event_key='retained',source_sequence=1)
    observer.record(identity,1,2_000_001,2_000_002,2_000_003,True,cpu_edges=(1,11,12,13))
    for seq in range(1,5000):observer.record(dict(identity,event_key=str(seq),source_sequence=seq*64),1,2,3,4,True)
    result=observer.metrics()
    assert result['maximum_records']['encode']['event_key']=='retained'
    assert result['maximum_records']['encode']['thread_cpu_ns']['encode']==10
    assert result['records_evicted']>0 and len(result['records'])<=12


def test_notified_coroutine_delay_has_exact_overlapping_loop_work():
    import asyncio,time
    from realtime.function_public_gateway import FunctionPool
    from realtime.tests.runtime.test_precise_book_attribution import trace
    async def run():
        core=FunctionPool('l2_features');pool=core.pool;watch=pool.watch_book({'600900.SH'})
        _,version=pool.book_updates(watch)
        resumed=[]
        async def consumer():
            await pool.wait_book_update(watch,version);resumed.append(time.monotonic_ns())
        task=asyncio.create_task(consumer());await asyncio.sleep(0)
        row=trace();now=time.monotonic_ns()
        from realtime.split_runtime.precise_attribution import BOUNDARIES
        for n,key in enumerate(BOUNDARIES[:-2]):row[key]=now-1000+10*n
        row['gateway_boot_id']=row['boot_id'];row['gateway_pid']=1
        token=core.activity.begin('synthetic_loop_block')
        pool.publish('l2_book',dict(symbol='600900.SH',book_sequence=row['book_sequence'],source_generation=1),
            trace=row,received_mono_ns=now)
        time.sleep(.015)  # Offline fault only: prove the attribution mechanism.
        core.activity.finish(token);await task
        key=('l2_book','600900.SH','');item=pool.values[key]
        pool.observe_book_send(key,item[0],time.monotonic_ns(),publication=item,
            scheduling=dict(loop_resumed_mono_ns=resumed[0]))
        window=pool.blocking_metrics()['slow_windows']['pool_to_coroutine_resume']
        assert window['wall_ns']>=10_000_000
        assert any(r['stage']=='synthetic_loop_block' for r in window['overlap']['intervals'])
        pool.unwatch_book(watch)
    asyncio.run(run())
