from dataclasses import replace
from types import SimpleNamespace
import json
from realtime.split_runtime.l2 import L2Lane
from realtime.split_runtime.protocol import timestamp
from realtime.streaming.contracts import FeedKind,L2BookEvent,PriceLevel
from realtime.tests.streaming.test_l2_book import _raw
from realtime.tests.runtime.test_safe_l2_fitter import policy

BASE=timestamp('2026-11-06',14)
def raw(seq,feedseq,event,*,generation=1,session='session'):
    feed={'quote':FeedKind.L2_QUOTE,'order':FeedKind.L2_ORDER,'transaction':FeedKind.L2_TRANSACTION}[event.kind]
    return replace(_raw(seq,feedseq,feed,event),symbol='600900.SH',source_generation=generation,
        source_session_id=session,received_at_utc_ns=BASE+1000+seq,
        raw_payload=json.dumps(dict(vendor_payload=dict(time=event.event_time_ns,volume=100))).encode())
def lane(**kw):
    messages=[]
    value=L2Lane(day='2026-11-06',symbols=('600900.SH',),admission=SimpleNamespace(accept=lambda **_:True),
        emit=lambda stream,p:messages.append((stream,p)) or True,persist=lambda *_:True,incident=lambda *_:None,**kw)
    return value,messages

def test_unknown_contract_still_publishes_each_valid_trigger_without_guessing_quantity_or_freshness():
    value,messages=lane()
    q=L2BookEvent(BASE+1,'quote',bids=(PriceLevel(10,100),),asks=(PriceLevel(11,100),))
    order=L2BookEvent(BASE+2,'order',order_id='B',direction=1,order_type=1,price=10,quantity=10000)
    first=raw(1,1,q);second=raw(2,1,order);original=second.raw_payload
    value.ingest(first,BASE+1001);value.ingest(second,BASE+1002)
    public=[p for stream,p in messages if stream=='l2_book']
    assert len(public)==2 and public[-1]['bids'][0]['quantity']==100
    assert public[-1]['source_time_ns']==BASE+1 and public[-1]['trigger_source_time_ns']==BASE+2
    assert public[-1]['sdk_received_time_ns']==first.received_at_utc_ns
    assert public[-1]['trigger_sdk_received_time_ns']==second.received_at_utc_ns
    assert public[-1]['quality']=='COMPLETE' and value.stats['fitted']==value.stats['emitted']==2
    assert public[-1]['quality_scope']=='GENERATION_ONLY_V1'
    assert 'increment_contract_unverified' in public[-1]['diagnostic_reasons']
    assert second.raw_payload==original
    assert [p for stream,p in messages if stream=='l2_order'][0]['records'][0]['volume']==100

def test_new_epoch_cannot_inherit_old_book_source_time():
    value,_=lane()
    q=L2BookEvent(BASE+300,'quote',bids=(PriceLevel(10,100),),asks=(PriceLevel(11,100),))
    value.ingest(raw(1,1,q),BASE+1001)
    q=replace(q,event_time_ns=BASE+200)
    value.ingest(raw(1,1,q,generation=2,session='new'),BASE+1002)
    assert value.books['600900.SH']['source_time_ns']==BASE+200

def test_verified_native_policy_applies_arithmetic_but_does_not_rescale_or_clear_real_gaps():
    value,_=lane(quality_policy=policy())
    q=L2BookEvent(BASE+1,'quote',bids=(PriceLevel(10.000000000000002,100),),asks=(PriceLevel(11,100),))
    order=L2BookEvent(BASE+2,'order',order_id='B',direction=1,order_type=1,price=10,quantity=20)
    value.ingest(raw(1,1,q),BASE+1001);value.ingest(raw(2,1,order),BASE+1002)
    assert value.books['600900.SH']['bids'][0]['quantity']==120
    assert value.books['600900.SH']['quality']=='COMPLETE'
    value.gap(None,'TEST_GAP',BASE+1003)
    assert value.books['600900.SH']['quality']=='COMPLETE'
    assert 'TEST_GAP' in value.books['600900.SH']['diagnostic_reasons']

def test_clear_preserves_approved_policy_and_resource_limits():
    value,_=lane(quality_policy=policy(),max_orders=7,max_recent_events=9)
    value.clear()
    assert value.fitter.policy.sha256==policy().sha256
    assert value.fitter._max_orders==7 and value.fitter._max_recent_events==9

def test_quality_recovery_is_recorded_without_deleting_the_original_issue():
    incidents=[];messages=[]
    value=L2Lane(day='2026-11-06',symbols=('600900.SH',),admission=SimpleNamespace(accept=lambda **_:True),
        emit=lambda stream,p:messages.append((stream,p)) or True,persist=lambda *_:True,
        incident=lambda *args:incidents.append(args),quality_policy=policy(),quality_diagnostics=True)
    q=L2BookEvent(BASE+1,'quote',bids=(PriceLevel(10,100),),asks=(PriceLevel(11,100),))
    cancel=L2BookEvent(BASE+2,'order',order_id='missing',direction=3,order_type=1,price=10,quantity=10)
    value.ingest(raw(1,1,q),BASE+1001);value.ingest(raw(2,1,cancel),BASE+1002)
    value.ingest(raw(3,2,replace(q,event_time_ns=BASE+3)),BASE+1003)
    assert value.books['600900.SH']['quality']=='COMPLETE'
    assert any(code=='BOOK_QUALITY_TRANSITION' and 'unmatched_cancel_reference' in details['reasons_added'] for code,symbol,details in incidents)
    assert any(code=='BOOK_QUALITY_RECOVERY' and 'unmatched_cancel_reference' in details['reasons_removed'] for code,symbol,details in incidents)


def test_legacy_public_recovery_never_claims_old_trigger_time_is_current_book_time():
    from realtime.split_runtime.l2 import prepare_recovered_book
    stored=dict(symbol='600900.SH',quality='COMPLETE',quality_reasons=[],source_time_ns=BASE+99,
        sdk_received_time_ns=BASE+100,trigger_source_time_ns=BASE+99,trigger_sdk_received_time_ns=BASE+100,
        bids=[dict(level=1,price=10,quantity=100)],asks=[dict(level=1,price=11,quantity=100)])
    before=json.dumps(stored,sort_keys=True)
    value=prepare_recovered_book(stored)
    assert value is None  # Every legacy snapshot is retired, including its old trigger clocks.
    assert json.dumps(stored,sort_keys=True)==before
