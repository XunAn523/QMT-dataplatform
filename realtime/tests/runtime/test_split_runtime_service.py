from dataclasses import replace
from threading import Event, Thread
import time
from uuid import uuid4
import json

import pytest

from realtime.runtime.live_stages import QmtSourceLivePublisher
from realtime.runtime.shared_source_control import SharedSourceControlPublisher
from realtime.runtime.zmq_live_bus import ZmqLivePublisher, ZmqLiveSubscriber
from realtime.split_runtime import service
from realtime.split_runtime.protocol import timestamp
from realtime.streaming.contracts import FeedKind, L2BookEvent, PriceLevel
from realtime.tests.runtime.test_l1_wal_minute_build import event
from realtime.tests.streaming.test_l2_book import _raw
from tests.test_l2_session_admission import calendar


@pytest.mark.parametrize('lane,host_day', [('l1','2026-11-02'),('l2','2026-11-02'),
    ('l2','2026-11-01'),('l2','2026-11-03')])
@pytest.mark.parametrize('quantity_contract', [False, True])
def test_complete_lane_entry_over_real_zmq_with_mock_sdk_and_ch(tmp_path, monkeypatch, lane, host_day, quantity_contract):
    now = timestamp('2026-11-02', 9, 30, 1)
    wall=[timestamp(host_day,9,30,1)]
    monkeypatch.setattr(service.time, 'time_ns', lambda: wall[0])
    class Storage:
        backend = object()
        def __init__(self, *args): pass
        def write(self, key, value): return 'CONFIRMED'
    monkeypatch.setattr(service, 'backend', lambda config: object())
    monkeypatch.setattr(service, 'RealtimeStorage', Storage)
    if quantity_contract:
        from realtime.tests.runtime.test_l2_quantity_contract import document
        from realtime.split_runtime.l2_book_policy import L2BookPolicy
        contract = document(); contract['symbols'] = ['600000.SH']
        pinned = L2BookPolicy.from_document(contract, ('600000.SH',))
        monkeypatch.setattr(service, 'load_policy', lambda symbols: pinned)
    # No history is requested by the first 09:30:01 fact.
    monkeypatch.setattr(service, 'CommittedHistory', lambda *args, **kwargs: lambda **window: ())
    token = uuid4().hex
    config = dict(root=str(tmp_path / 'realtime-split'), raw_endpoint='inproc://raw-' + token,
        control_endpoint='inproc://control-' + token, l1_output='inproc://l1-' + token,
        l2_output='inproc://l2-' + token, l1_symbols=('600000.SH',), l2_symbols=('600000.SH',),
        calendar=calendar(), manifest_sha256='a' * 64, unit_contract='UNVERIFIED',
        auction_confirmed=False, baseline_zero_verified=False, cross_session_verified=False,
        l2_units_verified=False, source_manifest_sha256='f' * 64)
    if lane == 'l1':
        fact = event(timestamp('2026-11-02', 9, 30), offset_ms=1000, seq=1, price=10, volume=100, amount=1000)
    else:
        fact = _raw(1, 1, FeedKind.L2_QUOTE, L2BookEvent(event_time_ns=now, kind='quote',
            bids=(PriceLevel(10, 100),), asks=(PriceLevel(11, 100),)))
        fact = replace(fact, raw_payload=json.dumps(dict(feed_kind='l2_quote', operation='snapshot',
            event_time_ns=now, bids=[dict(price=10, quantity=100)], asks=[dict(price=11, quantity=100)],
            vendor_payload=dict(time=now // 1_000_000))).encode())
    fact = replace(fact, received_at_utc_ns=now, metadata={**fact.metadata, 'subscription_config_hash': 'f' * 64})
    stop, errors = Event(), []
    receive_boundaries=[]
    decode=service._decode_raw_live_message
    def observe_receive(message):
        receive_boundaries.append(message.received_mono_ns)
        return decode(message)
    monkeypatch.setattr(service,'_decode_raw_live_message',observe_receive)
    def run():
        try:
            service.run_lane(config, lane, stop)
        except BaseException as error:
            errors.append(error)
    with ZmqLivePublisher(config['raw_endpoint'], high_watermark=64, observe_subscriptions=True) as raw, \
         ZmqLivePublisher(config['control_endpoint'], high_watermark=64, observe_subscriptions=True,
                          producer_replica_id='qmt-source-control') as control, \
         ZmqLiveSubscriber((config[lane + '_output'],), topics=('split.' + lane,), high_watermark=64) as output:
        thread = Thread(target=run)
        thread.start()
        try:
            raw.wait_for_test_subscription('raw.qmt.s0.' + fact.feed_kind.value)
            control.wait_for_test_subscription('control.qmt.source.v1')
            publisher = QmtSourceLivePublisher(raw)
            owner = SharedSourceControlPublisher(control, session_id=fact.source_session_id,
                                                generation=fact.source_generation,
                                                subscription_manifest_sha256='f' * 64)
            waiting=[];until=time.monotonic()+3
            while time.monotonic()<until and not waiting and not errors:
                owner.heartbeat()
                waiting=[m.payload for m in output.poll(max_messages=20,timeout_ms=40)
                         if m.payload.get('kind')=='status']
            assert waiting and not errors,errors
            assert waiting[-1]['day'] is None and waiting[-1].get('source_timeline') is None
            deadline, messages = time.monotonic() + 4, []
            expected_stream = 'l1_tick' if lane == 'l1' else 'l2_book'
            while (time.monotonic() < deadline and not errors
                   and not any(message.payload.get('stream') == expected_stream for message in messages)):
                owner.heartbeat()
                publisher.publish(fact)
                messages.extend(message for message in output.poll(max_messages=10, timeout_ms=100)
                                if message.payload.get('kind') == 'data')
            assert not errors, errors
            assert messages
            assert any(message.payload['stream'] == ('l1_tick' if lane == 'l1' else 'l2_book') for message in messages)
            if lane=='l2':
                assert receive_boundaries and all(value>0 for value in receive_boundaries)
                book = next(m.payload['payload'] for m in messages if m.payload.get('stream') == 'l2_book')
                assert book['bids'][0]['quantity'] == (10000 if quantity_contract else 100)
                if quantity_contract:
                    assert book['quantity_unit'] == 'SHARE' and book['quantity_policy_sha256'] == pinned.sha256
                    assert book['quality'] == 'COMPLETE' and book['quality_scope']=='GENERATION_ONLY_V1'
                    assert 'snapshot_cut_unproven' in book['diagnostic_reasons']
                # Host day rollover during an active lane must not replace its
                # source-date owner or reset its Book sequence.
                wall[0]=timestamp('2026-11-04',9,30,1)
                next_time=now+1_000_000_000
                updated=replace(fact,source_sequence=2,feed_sequence=2,l2_book_event=None,
                    raw_payload=json.dumps(dict(feed_kind='l2_quote',operation='snapshot',
                        event_time_ns=next_time,bids=[dict(price=10.01,quantity=100)],
                        asks=[dict(price=11,quantity=100)],vendor_payload=dict(time=next_time//1_000_000))).encode())
                messages=[];deadline=time.monotonic()+3
                while time.monotonic()<deadline and not errors:
                    owner.heartbeat();publisher.publish(updated)
                    messages.extend(output.poll(max_messages=20,timeout_ms=30))
                    if any(m.payload.get('stream')=='l2_book' and m.payload['payload']['book_sequence']>book['book_sequence']
                           for m in messages):break
                assert not errors,errors
                assert any(m.payload.get('stream')=='l2_book' and m.payload['payload']['source_time_ns']==next_time
                           and m.payload['payload']['book_sequence']>book['book_sequence'] for m in messages)
                close_time=timestamp('2026-11-02',15,0,3)
                closing=replace(updated,source_sequence=3,feed_sequence=3,raw_payload=json.dumps(dict(
                    feed_kind='l2_quote',operation='snapshot',event_time_ns=close_time,
                    bids=[dict(price=10.02,quantity=100)],asks=[dict(price=11,quantity=100)],
                    vendor_payload=dict(time=close_time//1_000_000))).encode())
                messages=[];deadline=time.monotonic()+2
                while time.monotonic()<deadline and not errors:
                    owner.heartbeat();publisher.publish(closing)
                    messages.extend(output.poll(max_messages=30,timeout_ms=30))
                    if any(m.payload.get('source_timeline',{}).get('closed') for m in messages
                           if m.payload.get('source_timeline') is not None):break
                assert any(m.payload.get('source_timeline',{}).get('closed') for m in messages
                           if m.payload.get('source_timeline') is not None)
                assert not any(m.payload.get('stream')=='l2_book' and m.payload['payload'].get('source_time_ns')==close_time
                               for m in messages)
        finally:
            stop.set()
            thread.join(5)
        assert not thread.is_alive()
        assert not errors, errors


@pytest.mark.parametrize('lane', ['l1', 'l2'])
def test_daily_cleanup_does_not_depend_on_receiving_first_market_event(tmp_path, monkeypatch, lane):
    from realtime.split_runtime.infra import ProcessOwner, SessionState
    day = '2026-11-02'
    root = tmp_path / 'realtime-split'
    owner = ProcessOwner(root, lane)
    prior = SessionState(owner, day)
    prior.put('book:600000.SH', {'synthetic_previous_state': True})
    prior.close()
    owner.close()
    now = timestamp(day, 15, 40)
    monkeypatch.setattr(service.time, 'time_ns', lambda: now)
    class Storage:
        def __init__(self, *args): pass
        def write(self, key, value): return 'CONFIRMED'
        def clean_day(self, day, *, io_joined): assert io_joined
    monkeypatch.setattr(service, 'backend', lambda config: object())
    monkeypatch.setattr(service, 'RealtimeStorage', Storage)
    token = uuid4().hex
    config = dict(root=str(root), raw_endpoint='inproc://raw-' + token,
        control_endpoint='inproc://control-' + token, l1_output='inproc://l1-' + token,
        l2_output='inproc://l2-' + token, l1_symbols=('600000.SH',), l2_symbols=('600000.SH',),
        source_manifest_sha256='f' * 64, manifest_sha256='a' * 64,
        calendar=calendar(),l2_units_verified=False)
    stop, cleaned = Event(), Event()
    original = service.clean_session
    def clean(**kwargs):
        result = original(**kwargs)
        cleaned.set()
        stop.set()
        return result
    monkeypatch.setattr(service, 'clean_session', clean)
    errors = []
    def run():
        try:
            service.run_lane(config, lane, stop)
        except BaseException as error:
            errors.append(error)
    thread = Thread(target=run)
    thread.start()
    try:
        observed = cleaned.wait(1)
    finally:
        stop.set()
        thread.join(5)
    assert not thread.is_alive() and not errors, errors
    assert observed, '15:40 cleanup was skipped because no market event arrived'
    owner = ProcessOwner(root, lane)
    state = SessionState(owner, day)
    try:
        assert state.get('cleaned') is True
        assert state.get('book:600000.SH') is None
    finally:
        state.close()
        owner.close()
