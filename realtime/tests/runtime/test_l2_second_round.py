"""Second-round latency fixes preserve evidence and isolate derived work."""
import asyncio
import json
from types import SimpleNamespace

import pytest


def test_publication_edges_are_local_bounded_and_keep_send_failures():
    from realtime.split_runtime.l2_output import PublicationObservations
    evidence = PublicationObservations()
    identity = dict(event_key='same-event', source_sequence=1, symbol='600900.SH')
    evidence.record(identity, 10, 30, 40, 60, False)
    value = evidence.metrics()
    assert value['attempts'] == value['send_failed'] == 1
    assert value['stages']['encode']['total_ns'] == 20
    assert value['stages']['cache_commit']['total_ns'] == 10
    assert value['stages']['send_attempt']['total_ns'] == 20
    assert value['records'][0]['event_key'] == 'same-event'
    assert value['records'][0]['send_finished_mono_ns'] == 60
    for n in range(2, 10000):
        evidence.record(dict(identity, source_sequence=n), 10, 20, 30, 40, True)
    value = evidence.metrics()
    assert value['attempts'] == 9999
    assert len(value['records']) <= 32
    assert len(json.dumps(value).encode()) < 16384
    evidence.record(identity, 30, 20, 40, 60, True)
    assert evidence.metrics()['invalid'] == 1


def test_gateway_pump_reports_batch_readiness_without_inventing_frame_arrival():
    from realtime.split_runtime.gateway_ipc import GatewayIpcPump
    from realtime.tests.runtime.test_gateway_ipc_readiness import Subscriber
    async def run():
        subscriber = Subscriber()
        stop = asyncio.Event()
        pump = GatewayIpcPump(subscriber, lambda _: stop.set(), lambda: None)
        task = asyncio.create_task(pump.run(stop))
        await asyncio.sleep(0)
        subscriber.messages.append('one')
        subscriber.ready.set()
        await task
        metrics = pump.metrics()
        assert metrics['readiness_resumes'] == 1
        assert metrics['batch_schedule']['count'] == 1
        assert metrics['readiness_scope'] == 'batch_resume_not_per_frame_kernel_arrival'
    asyncio.run(run())


def test_worker_identity_is_materialized_only_for_samples_and_new_maxima():
    from realtime.split_runtime.hotpath import InputObservations
    observed = InputObservations(('600900.SH',))
    calls = []
    def identity():
        calls.append(1)
        return dict(symbol='600900.SH', feed_kind='l2_quote', source_sequence=1)
    for n in range(1, 70):
        observed.record(outcome='fitted', admitted=True, elapsed_ns=100, cpu_ns=50,
            identity=identity, group=('600900.SH', 'l2_quote'), sequence=n,
            stages={'fit': dict(wall_ns=80, cpu_ns=40)})
    assert len(calls) == 2  # first maximum and deterministic sequence 64
    assert observed.metrics()['admitted_histogram']['count'] == 69
    assert observed.metrics()['consistent']


def test_reused_worker_stage_slots_do_not_mutate_retained_evidence():
    from realtime.split_runtime.hotpath import InputObservations
    observed = InputObservations(('600900.SH',))
    stages = {'fit': dict(wall_ns=200, cpu_ns=180)}
    observed.record(outcome='fitted', admitted=True, elapsed_ns=300, cpu_ns=200,
        identity=dict(symbol='600900.SH', feed_kind='l2_quote', source_sequence=1), stages=stages)
    stages['fit']['wall_ns'] = 1
    assert observed.details()[0]['stages']['fit']['wall_ns'] == 200
    assert next(row for row in observed.maxima_details() if row['stage']=='fit')['wall_ns'] == 200


def test_symbol_watchers_only_wake_their_symbols_and_clean_broadcasts():
    from realtime.split_runtime.gateway import GatewayPool
    from realtime.tests.runtime.test_book_update_wakeup import book
    async def run():
        pool = GatewayPool()
        a = pool.watch_book({'600900.SH'})
        b = pool.watch_book({'600519.SH'})
        for n in range(1, 100):
            pool.publish('l2_book', book(n))
        assert pool._book_waiters[a]['event'].is_set()
        assert not pool._book_waiters[b]['event'].is_set()
        values, version = pool.book_updates(a, initial=True)
        assert values[0][1][1]['book_sequence'] == 99
        assert not pool._book_waiters[a]['dirty']
        pool.publish('l2_book', book(100))  # arrives between draining and waiting
        await pool.wait_book_update(a, version, timeout=.1)
        values, _ = pool.book_updates(a)
        assert values[0][1][1]['book_sequence'] == 100
        assert pool.book_updates(b, initial=True)[0] == []
        pool.clean()
        assert pool._book_waiters[b]['event'].is_set()
        pool.unwatch_book(a)
        pool.unwatch_book(b)
        assert pool._book_symbol_waiters == {}
    asyncio.run(run())


def test_book_wire_size_is_exact_for_unicode_without_full_frame_reencoding():
    from realtime.split_runtime.gateway import BookPublication
    from realtime.split_runtime.infra import encode
    payload = dict(symbol='600900.SH', text='盘口😀', source_generation=1)
    publication = BookPublication(1, payload, encode(payload))
    for stamp in (1, 1794816000000000000):
        assert publication.wire_size(stamp) == len(publication.wire_text(stamp).encode('utf-8'))


def test_prepared_trace_reuses_prefix_but_preserves_each_connection_timing(monkeypatch):
    from realtime.split_runtime.gateway import GatewayPool
    from realtime.tests.runtime.test_precise_book_attribution import publish
    import realtime.split_runtime.precise_attribution as module
    pool = GatewayPool()
    key, version = publish(monkeypatch, pool)
    item = pool.values[key]
    assert item.prepared_trace is not None
    pool.observe_book_send(key, version, 110, boot_id='boot', publication=item, connection_id='a')
    original = module.json.dumps
    calls = []
    monkeypatch.setattr(module.json, 'dumps', lambda *a, **k: calls.append(1) or original(*a, **k))
    pool.observe_book_send(key, version, 105, boot_id='boot', publication=item, connection_id='b')
    assert calls == []  # no new maxima: full per-client diagnostic row not allocated/encoded
    assert pool.precise_metrics()['streaming']['complete'] == 2
    assert pool.precise_metrics()['streaming']['stages']['pool_to_ws_call']['total_ns'] == 15


def test_five_minute_maxima_are_not_process_lifetime_maxima():
    from realtime.split_runtime.precise_attribution import PreciseBookAttribution
    from realtime.tests.runtime.test_precise_book_attribution import trace
    observer=PreciseBookAttribution()
    row=dict(trace(),gateway_pid=2,gateway_boot_id='boot',gateway_received_mono_ns=90,
        pool_inserted_mono_ns=100)
    observer.record(row,300_000_000_001,boot_id='boot',initial=False)
    observer.record(row,600_000_000_001,boot_id='boot',initial=False)
    observer.record(row,900_000_000_001,boot_id='boot',initial=False)
    windows=observer.metrics()['five_minute_maxima']
    assert [window['window_start_mono_ns'] for window in windows]==[600_000_000_000,900_000_000_000]
    assert windows[0]['scopes']['streaming']['hotpath']['max_ns']==599_999_999_991
    assert windows[0]['scopes']['streaming']['hotpath']['source_sequence']==1


@pytest.mark.parametrize('connections',[1,11,20])
def test_disjoint_subscription_dirty_sets_stay_bounded(connections):
    from realtime.split_runtime.gateway import GatewayPool
    from realtime.tests.runtime.test_book_update_wakeup import book
    async def run():
        pool=GatewayPool()
        symbols=[f'{600900+n:06d}.SH' for n in range(15)]
        tokens=[pool.watch_book({symbols[n%15]}) for n in range(connections)]
        for token in tokens:pool.book_updates(token,initial=True)
        for n in range(1,301):
            pool.publish('l2_book',dict(book(n),symbol=symbols[n%15]))
        assert all(len(pool._book_waiters[token]['dirty'])==1 for token in tokens)
        assert len(pool.values)==15
        for token in tokens:
            values,_=pool.book_updates(token)
            assert len(values)==1
            pool.unwatch_book(token)
    asyncio.run(run())


def test_l2_private_poller_rearms_reuses_and_survives_cancellation():
    import zmq
    from realtime.split_runtime.gateway_ipc import L2BookSubscriber
    async def run():
        context=zmq.Context()
        publisher=context.socket(zmq.PUB)
        port=publisher.bind_to_random_port('tcp://127.0.0.1')
        subscriber=L2BookSubscriber((f'tcp://127.0.0.1:{port}',),topics=('split.l2',),
            high_watermark=32,context=context)
        try:
            await asyncio.sleep(.05)
            original=subscriber._readiness_poller
            for n in range(3):
                waiter=asyncio.create_task(subscriber.wait_readable(timeout_ms=500))
                await asyncio.sleep(0)
                publisher.send_multipart([b'split.l2',str(n).encode()])
                assert await waiter
                assert subscriber._socket.recv_multipart()[1]==str(n).encode()
                assert subscriber._readiness_poller is original
            waiter=asyncio.create_task(subscriber.wait_readable(timeout_ms=1000))
            await asyncio.sleep(0)
            waiter.cancel()
            await asyncio.gather(waiter,return_exceptions=True)
            assert not await subscriber.wait_readable(timeout_ms=1)
            assert not subscriber._socket.closed
        finally:
            subscriber.close();publisher.close(0);context.term()
    asyncio.run(run())


def test_worker_gc_identity_uses_finished_boundary_not_later_formatting():
    from realtime.split_runtime.l2 import L2Lane
    from realtime.tests.runtime.test_l2_safe_lane import raw, BASE
    from realtime.streaming.contracts import L2BookEvent, PriceLevel
    lane=L2Lane(day='2026-11-06',symbols=('600900.SH',),
        admission=SimpleNamespace(accept=lambda **_:True),emit=lambda *_:True,
        persist=lambda *_:True,incident=lambda *_:None,tail_diagnostics=True)
    fact=raw(1,1,L2BookEvent(BASE,'quote',bids=(PriceLevel(10,1),),asks=(PriceLevel(11,1),)))
    lane.ingest(fact,BASE)
    lane._identity_context=fact,1,100,BASE
    lane._gc_started=(0,0)
    lane._gc_ended=(1,10)
    lane._gc_thread_ended=(1,10,0,0,1)
    lane._gc_times['started']=(0,0,0,0,0)
    lane.gc_observer=SimpleNamespace(snapshot=lambda:(9,900),thread_snapshot=lambda _:(9,900,0,0,9),thread_omitted=0)
    identity=lane._observation_identity()
    assert identity['process_gc_overlap_ns']==10
    assert identity['gc_same_thread_ns']==10
    assert identity['gc_gen2']==1


def test_window_locator_budget_reserves_room_for_all_scalar_maxima():
    from realtime.split_runtime.precise_attribution import PreciseBookAttribution
    from realtime.tests.runtime.test_precise_book_attribution import trace
    observer=PreciseBookAttribution()
    row=dict(trace(),event_key='x'*350,gateway_pid=2,gateway_boot_id='boot',
        gateway_received_mono_ns=90,pool_inserted_mono_ns=100)
    for initial in (False,True):observer.record(row,110,boot_id='boot',initial=initial)
    metrics=observer.metrics()
    assert metrics['five_minute_maxima'][0]['bytes']<=4096
    assert metrics['window_identity_omitted_total']>0
    assert len(metrics['five_minute_maxima'][0]['scopes']['initial_cache'])==11
