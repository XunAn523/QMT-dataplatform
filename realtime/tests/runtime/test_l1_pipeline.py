from threading import Event
from dataclasses import replace
from threading import Thread
import json
import time
from uuid import uuid4

from realtime.split_runtime.l1_pipeline import BoundedFIFO


def test_ordered_input_never_latest_coalesces_and_bounds_bytes_and_count():
    fifo = BoundedFIFO(max_items=2, max_bytes=10)
    assert fifo.offer(('same-symbol', 1), size=6)
    assert not fifo.offer(('same-symbol', 2), size=6)
    assert fifo.offer(('same-symbol', 2), size=4)
    assert not fifo.offer(('other', 3), size=1)
    assert fifo.take() == ('same-symbol', 1)
    assert fifo.take() == ('same-symbol', 2)
    assert fifo.take() is None
    assert fifo.metrics()['rejected_total'] == 2
    assert fifo.metrics()['peak_bytes'] == 10
    fifo.close()
    assert not fifo.offer('late', size=1)


def test_close_preserves_already_accepted_work_in_order():
    fifo = BoundedFIFO(max_items=3, max_bytes=50)
    for value in range(3): assert fifo.offer(value, size=10)
    fifo.close()
    assert [fifo.take() for _ in range(3)] == list(range(3))
    assert fifo.take() is None


def test_real_zmq_receive_and_true_heartbeats_continue_during_blocked_bar_worker(tmp_path, monkeypatch):
    from realtime.runtime.live_stages import QmtSourceLivePublisher
    from realtime.runtime.shared_source_control import SharedSourceControlPublisher
    from realtime.runtime.zmq_live_bus import ZmqLivePublisher, ZmqLiveSubscriber
    from realtime.split_runtime import service
    from realtime.split_runtime.l1 import L1Lane
    from realtime.split_runtime.protocol import timestamp
    from realtime.tests.runtime.test_l1_wal_minute_build import event
    from tests.test_l2_session_admission import calendar
    now = timestamp('2026-11-02', 9, 30, 1)
    monkeypatch.setattr(service.time, 'time_ns', lambda: now)
    class Storage:
        backend = object()
        def __init__(self, *args): pass
        def write(self, key, value): return 'CONFIRMED'
    monkeypatch.setattr(service, 'backend', lambda config: object())
    monkeypatch.setattr(service, 'RealtimeStorage', Storage)
    entered, release = Event(), Event()
    original = L1Lane.ingest
    def blocked(self, raw, now_ns, **kwargs):
        if not entered.is_set():
            entered.set()
            assert release.wait(7)
        return original(self, raw, now_ns, **kwargs)
    monkeypatch.setattr(L1Lane, 'ingest', blocked)
    token = uuid4().hex
    config = dict(root=str(tmp_path / 'realtime-split'), raw_endpoint='inproc://raw-' + token,
        control_endpoint='inproc://control-' + token, l1_output='inproc://l1-' + token,
        l1_symbols=('600000.SH',), calendar=calendar(), manifest_sha256='a' * 64,
        unit_contract='UNVERIFIED', auction_confirmed=False, baseline_zero_verified=False,
        cross_session_verified=False, source_manifest_sha256='f' * 64)
    fact = event(timestamp('2026-11-02', 9, 30), offset_ms=1000, seq=1, price=10, volume=100, amount=1000)
    fact = replace(fact, received_at_utc_ns=now, metadata={**fact.metadata, 'subscription_config_hash': 'f' * 64})
    stop, errors = Event(), []
    def run():
        try: service.run_lane(config, 'l1', stop)
        except BaseException as error: errors.append(error)
    with ZmqLivePublisher(config['raw_endpoint'], high_watermark=128, observe_subscriptions=True) as raw, \
         ZmqLivePublisher(config['control_endpoint'], high_watermark=64, observe_subscriptions=True,
                          producer_replica_id='qmt-source-control') as control, \
         ZmqLiveSubscriber((config['l1_output'],), topics=('split.l1',), high_watermark=128) as output:
        thread = Thread(target=run)
        thread.start()
        received = []
        try:
            raw.wait_for_test_subscription('raw.qmt.s0.l1_tick')
            control.wait_for_test_subscription('control.qmt.source.v1')
            publisher = QmtSourceLivePublisher(raw)
            owner = SharedSourceControlPublisher(control, session_id=fact.source_session_id,
                generation=fact.source_generation, subscription_manifest_sha256='f' * 64)
            warmup_end = time.monotonic() + 3
            available = False
            while not available:
                assert time.monotonic() < warmup_end
                owner.heartbeat()
                available = any(m.payload.get('kind') == 'status' and m.payload.get('source_available')
                    for m in output.poll(max_messages=64, timeout_ms=50))
            until, seq = time.monotonic() + 3.4, 0
            while time.monotonic() < until and not errors:
                seq += 1
                owner.heartbeat()
                publisher.publish(replace(fact, source_sequence=seq, feed_sequence=seq))
                received.extend(m for m in output.poll(max_messages=64, timeout_ms=40)
                                if m.payload.get('stream') == 'l1_tick')
            assert entered.is_set() and not release.is_set()
            assert len(received) > 20 and not errors, errors
            status = json.loads((tmp_path / 'realtime-split' / 'status-l1.json').read_text())
            assert status['stats']['source_rejected_total'] == 0
            assert status['source_control']['messages_total'] > 20
            assert status['source_control']['pump_gap_max_ns'] < 3_000_000_000
            assert status['bar_input']['items'] > 20
        finally:
            release.set()
            stop.set()
            thread.join(10)
        assert not thread.is_alive() and not errors, errors


def test_unconfirmed_bar_survives_two_minute_wal_expiry_and_legacy_retry_deadline(tmp_path):
    from realtime.split_runtime.infra import ProcessOwner, SessionState
    from realtime.split_runtime.l1 import L1Lane
    from realtime.split_runtime.protocol import timestamp
    from realtime.split_runtime.storage import pack_bar
    from realtime.tests.runtime.test_l1_minute_commit import bar
    owner = ProcessOwner(tmp_path / 'realtime-split', 'l1')
    state = SessionState(owner, '2026-10-30')
    current = bar(1, committed=False)
    class Wal:
        source_identity = ('s1', 1)
        def load_auction_checkpoint(self, symbol): return None
        def save_auction_checkpoint(self, value): pass
        def advance(self, minute): pass
    class IO:
        offered = []
        def results(self): return ()
        def offer(self, key, value):
            self.offered.append((key, value))
            return True
    io, incidents = IO(), []
    engine = L1Lane(day='2026-10-30', symbols=(current.symbol,), wal=Wal(), state=state, history=None,
        io=io, emit=lambda *args: True, incident=lambda *args: incidents.append(args),
        now_ns=timestamp('2026-10-30', 13))
    key = f'bar:{current.symbol}:{current.label_ns}'
    state.enqueue(key, dict(bar=pack_bar(current), session='s1', snapshot=None,
        written_at=current.label_ns, expires_ns=current.label_ns + 60_000_000_000))
    engine.tick(timestamp('2026-10-30', 13, 5), decide=False)
    assert io.offered and state.pending()
    assert io.offered[0][1]['expires_ns'] == timestamp('2026-10-30', 15, 40)-1
    engine.tick(timestamp('2026-10-30', 15, 0, 4), decide=False)
    assert state.pending() and engine.persistence_healthy
    engine.tick(timestamp('2026-10-30', 15, 40), decide=False)
    assert state.pending() and engine.persistence_healthy
    assert not [item for item in incidents if item[0]=='MINUTE_WRITE_WINDOW_EXPIRED']
    engine.tick(timestamp('2026-10-30', 15, 40, 1), decide=False)
    assert not [item for item in incidents if item[0]=='MINUTE_WRITE_WINDOW_EXPIRED']
    state.close()
    owner.close()


def test_current_minute_write_waits_for_all_due_socket_owner_attempts(tmp_path):
    from realtime.split_runtime.l1_service import L1BarWorker
    from realtime.split_runtime.infra import ProcessOwner
    from realtime.split_runtime.protocol import timestamp
    now = timestamp('2026-11-02', 13)
    class Storage:
        def write(self, key, value): return 'CONFIRMED'
    owner = ProcessOwner(tmp_path / 'realtime-split', 'l1')
    worker = L1BarWorker({}, owner, Storage(), lambda *args: None,
        clean_session=lambda **kwargs: False, offer_exception=lambda *args: True)
    try:
        payload = dict(symbol='600900.SH', label_ns=now, period='1m')
        assert worker._emit('bars', payload)
        assert worker._emit('bars', dict(payload, period='5m'))
        value = dict(bar=dict(symbol=payload['symbol'], label_ns=now))
        assert not worker.can_persist(value)
        first = worker.outgoing.take()
        worker.publication_attempted(first[2])
        assert not worker.can_persist(value)
        second = worker.outgoing.take()
        worker.publication_attempted(second[2])
        assert worker.can_persist(value)
    finally:
        worker.close()
        owner.close()


def test_input_overflow_fails_bar_admission_and_counts_already_accepted_abort(tmp_path, monkeypatch):
    from realtime.split_runtime.infra import ProcessOwner
    from realtime.split_runtime import l1_service
    from realtime.split_runtime.protocol import timestamp
    from realtime.tests.runtime.test_l1_wal_minute_build import event
    now = timestamp('2026-11-02', 13)
    monkeypatch.setattr(l1_service.time, 'time_ns', lambda: now)
    entered, release = Event(), Event()
    original = l1_service.SessionState
    def blocked(*args, **kwargs):
        entered.set()
        assert release.wait(2)
        return original(*args, **kwargs)
    monkeypatch.setattr(l1_service, 'SessionState', blocked)
    class Storage:
        def write(self, key, value): return 'CONFIRMED'
    owner = ProcessOwner(tmp_path / 'realtime-split', 'l1')
    incidents = []
    worker = l1_service.L1BarWorker({}, owner, Storage(), lambda *args: incidents.append(args),
        clean_session=lambda **kwargs: False, offer_exception=lambda *args: True)
    try:
        fact = event(now, offset_ms=1, seq=1, price=10, volume=1, amount=10)
        assert worker.offer(fact,now)
        assert entered.wait(1)
        worker.incoming = BoundedFIFO(max_items=2, max_bytes=100000)
        assert worker.offer(replace(fact,source_sequence=2),now)
        assert worker.offer(replace(fact,source_sequence=3),now)
        assert not worker.offer(replace(fact, source_sequence=4), now)
        assert not worker.offer(replace(fact,source_sequence=5),now)
        assert worker.view()['failed'] and worker.view()['unadmitted_total'] == 2
        release.set()
        deadline = time.monotonic() + 2
        while worker.view()['aborted_accepted_total'] < 3:
            assert time.monotonic() < deadline
            time.sleep(.005)
        assert incidents[0][0] == 'L1_INPUT_QUEUE_OVERFLOW'
        assert incidents[0][2]['first_details']['source_sequence'] == 4
    finally:
        release.set()
        worker.close()
        owner.close()
