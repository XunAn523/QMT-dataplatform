from dataclasses import replace
import copy
import pytest
from realtime.streaming.contracts import FeedKind,L2BookEvent,PriceLevel
from realtime.streaming.l2_checkpoint import InMemoryL2CheckpointStore,L2CheckpointError
from realtime.tests.streaming.test_l2_book import _raw
from realtime.tests.runtime.test_l2_book_policy import verified_document

def policy(verified=True):
    from realtime.split_runtime.l2_book_policy import L2BookPolicy
    if not verified:return L2BookPolicy.unverified(('600900.SH',))
    return L2BookPolicy.from_document(verified_document(),('600900.SH',),allow_synthetic=True)

def fitter(verified=True,**kw):
    from realtime.split_runtime.safe_l2_fitter import SafeL2Fitter
    return SafeL2Fitter(policy=policy(verified),max_depth=10,**kw)

def apply(f,seq,fs,event):
    feed={'quote':FeedKind.L2_QUOTE,'order':FeedKind.L2_ORDER,'transaction':FeedKind.L2_TRANSACTION}[event.kind]
    return f.apply(replace(_raw(seq,fs,feed,event),symbol='600900.SH',received_at_utc_ns=1000+seq))
def quote(t,qty=100,price=10):return L2BookEvent(t,'quote',bids=(PriceLevel(price,qty),),asks=(PriceLevel(11,100),))
def order(t,key='B',qty=20,side=1,price=10):return L2BookEvent(t,'order',order_id=key,direction=side,order_type=1,price=price,quantity=qty)

def test_unknown_contract_keeps_native_quote_and_does_not_mix_increment_units():
    f=fitter(False);before=apply(f,1,1,quote(100));after=apply(f,2,1,order(200,qty=10000))
    assert after['bids']==before['bids'] and after['bids'][0]['quantity']==100
    assert after['book_source_time_ns']==100 and after['event_time_ns']==200
    assert 'NATIVE_UNITS_UNVERIFIED' in after['quality_reasons'] and after['quality']=='PARTIAL'
    newer=apply(f,3,2,quote(150,80))
    assert newer['bids'][0]['quantity']==80 and newer['book_source_time_ns']==150

def test_verified_price_grid_normalizes_all_paths_and_keeps_raw_immutable():
    f=fitter();raw=replace(_raw(1,1,FeedKind.L2_QUOTE,quote(100,price=10.000000000000002)),symbol='600900.SH')
    original=raw.raw_payload;f.apply(raw)
    p=apply(f,2,1,order(200))
    assert p['bids'][0]['price']==10 and p['bids'][0]['quantity']==120
    assert raw.raw_payload==original

@pytest.mark.parametrize('event,reason',[
    (order(200,key='missing',qty=10,side=3),'unmatched_cancel_reference'),
    (L2BookEvent(200,'transaction',price=10,quantity=10,buy_order_id='missing',trade_flag=2,trade_type=0),'unmatched_trade_reference'),
    (L2BookEvent(200,'transaction',price=0,quantity=10,buy_order_id='missing',trade_flag=3,trade_type=0),'unmatched_szse_cancel_reference')])
def test_unknown_reference_never_guesses_a_level_to_debit(event,reason):
    f=fitter();before=apply(f,1,1,quote(100));p=apply(f,2,1,event)
    assert p['bids']==before['bids'] and p['asks']==before['asks']
    assert reason in p['quality_reasons'] and p['quality']=='PARTIAL'
    assert p['book_source_time_ns']==100 and p['event_time_ns']==200

def test_side_mismatch_and_excess_quantity_preserve_known_book_atomically():
    f=fitter();apply(f,1,1,quote(100));before=apply(f,2,1,order(200))
    wrong=apply(f,3,2,order(300,side=4))
    assert wrong['bids']==before['bids'] and 'order_reference_side_mismatch' in wrong['quality_reasons']
    excess=apply(f,4,3,order(400,side=3,qty=21))
    assert excess['bids']==before['bids'] and 'order_remaining_underflow' in excess['quality_reasons']

def test_duplicate_order_id_does_not_replace_a_live_order_or_add_twice():
    f=fitter();apply(f,1,1,quote(100));before=apply(f,2,1,order(200))
    p=apply(f,3,2,order(300,qty=30))
    assert p['bids']==before['bids'] and 'order_identity_reused' in p['quality_reasons']

def test_trade_consumes_known_bid_and_ask_once_and_validates_both_before_mutation():
    f=fitter();apply(f,1,1,quote(100));apply(f,2,1,order(200))
    before=apply(f,3,2,order(250,key='S',qty=10,side=2,price=11))
    bad=L2BookEvent(300,'transaction',price=11,quantity=11,buy_order_id='B',sell_order_id='S',trade_flag=1,trade_type=0)
    p=apply(f,4,1,bad);assert (p['bids'],p['asks'])==(before['bids'],before['asks'])
    good=replace(bad,event_time_ns=400,quantity=5)
    p=apply(f,5,2,good);assert p['bids'][0]['quantity']==115 and p['asks'][0]['quantity']==105

def test_quote_retains_only_proven_covered_references_without_double_add():
    f=fitter();apply(f,1,1,quote(100));apply(f,2,1,order(200))
    p=apply(f,3,2,quote(300,110));assert p['bids'][0]['quantity']==110
    p=apply(f,4,2,order(400,qty=5,side=3))
    assert p['bids'][0]['quantity']==105 and 'unmatched_cancel_reference' not in p['quality_reasons']

def test_late_proven_quote_rewinds_and_replays_delta_once():
    f=fitter();apply(f,1,1,quote(100));apply(f,2,1,order(300))
    p=apply(f,3,2,quote(200,80))
    assert p['bids'][0]['quantity']==100 and p['book_source_time_ns']==300
    assert p['book_sdk_received_time_ns']==1002 and p['received_at_utc_ns']==1003
    p=apply(f,4,2,order(400,qty=5,side=3));assert p['bids'][0]['quantity']==95

def test_journal_eviction_and_same_timestamp_never_guess_replay_order():
    f=fitter(max_recent_events=1);apply(f,1,1,quote(100));apply(f,2,1,order(300))
    apply(f,3,2,order(400,key='C'));p=apply(f,4,2,quote(200,80))
    assert 'snapshot_history_unavailable' in p['quality_reasons']
    assert p['bids'][0]['quantity']==140
    f=fitter();apply(f,1,1,quote(100));p=apply(f,2,1,order(100))
    assert p['bids'][0]['quantity']==100 and 'snapshot_boundary_ambiguous' in p['quality_reasons']

def test_invalid_grid_or_duplicate_normalized_quote_never_corrupts_existing_book():
    f=fitter();before=apply(f,1,1,quote(100));p=apply(f,2,1,order(200,price=10.005))
    assert p['bids']==before['bids'] and 'price_grid_invalid' in p['quality_reasons']
    q=L2BookEvent(300,'quote',bids=(PriceLevel(10,100),PriceLevel(10.000000000000002,20)))
    p=apply(f,3,2,q);assert p['bids']==before['bids'] and p['quality']=='PARTIAL'

def test_same_feed_time_regression_does_not_mutate_the_book():
    f=fitter();apply(f,1,1,quote(300));p=apply(f,2,2,quote(200,1))
    assert p['bids'][0]['quantity']==100 and p['book_source_time_ns']==300
    assert 'event_time_regression' in p['quality_reasons']

def test_checkpoint_policy_is_bound_and_old_state_requires_fresh_calibration():
    store=InMemoryL2CheckpointStore();f=fitter(checkpoint_store=store)
    apply(f,1,1,quote(100));apply(f,2,1,order(200))
    restored=fitter(checkpoint_store=store);p=apply(restored,3,2,quote(150,80))
    assert 'snapshot_history_unavailable' in p['quality_reasons']
    p=apply(restored,4,3,quote(300,120));assert p['bids'][0]['quantity']==120
    with pytest.raises(L2CheckpointError,match='policy'):fitter(False,checkpoint_store=store)

def test_legacy_checkpoint_migration_retains_levels_but_not_unproved_orders_or_time():
    from realtime.streaming.l2_fit import L2Fitter
    store=InMemoryL2CheckpointStore();old=L2Fitter(max_depth=10,checkpoint_store=store)
    apply(old,1,1,quote(100));apply(old,2,1,order(200))
    before=copy.deepcopy(store.load_all());new=fitter(checkpoint_store=store)
    p=new.current_events(source_id='qmt',symbols=('600900.SH',))[0][1]
    assert p['bids'][0]['quantity']==120 and p['book_source_time_ns'] is None
    assert p['quality']=='PARTIAL' and 'checkpoint_policy_changed' in p['quality_reasons']
    assert not next(iter(new._states.values())).orders and store.load_all()==before


def test_same_time_cross_feed_replay_remains_ambiguous_and_keeps_current_state():
    f=fitter();apply(f,1,1,quote(100));apply(f,2,1,order(300))
    before=apply(f,3,2,order(300,key='C'))
    p=apply(f,4,2,quote(200,80))
    assert p['bids']==before['bids'] and 'snapshot_increment_order_ambiguous' in p['quality_reasons']


def test_order_and_journal_budgets_fail_conservatively_without_process_error():
    f=fitter(max_orders=1,max_recent_bytes=1);apply(f,1,1,quote(100))
    before=apply(f,2,1,order(200));p=apply(f,3,2,order(300,key='C'))
    assert p['bids']==before['bids'] and 'order_reference_capacity' in p['quality_reasons']
    sizes=f.state_sizes(replace(_raw(3,2,FeedKind.L2_ORDER,order(300,key='C')),symbol='600900.SH'))
    assert sizes['orders']==1 and sizes['recent_bytes']<=1


def test_ambiguous_cancel_and_wrong_trade_side_are_not_guessed():
    f=fitter();apply(f,1,1,quote(100));before=apply(f,2,1,order(200))
    ambiguous=L2BookEvent(300,'transaction',price=0,quantity=5,buy_order_id='B',sell_order_id='B',trade_flag=3,trade_type=0)
    p=apply(f,3,1,ambiguous);assert p['bids']==before['bids'] and 'ambiguous_cancel_reference' in p['quality_reasons']
    wrong=replace(ambiguous,event_time_ns=400,price=10,buy_order_id=None,trade_flag=1)
    p=apply(f,4,2,wrong);assert p['bids']==before['bids'] and 'trade_reference_side_mismatch' in p['quality_reasons']


def test_gap_keeps_known_levels_and_fresh_quote_is_required_before_new_arithmetic():
    f=fitter();apply(f,1,1,quote(100));before=apply(f,2,1,order(200))
    f.invalidate(symbols=('600900.SH',),reason='TEST_GAP')
    p=apply(f,3,2,order(300,key='C'));assert p['bids']==before['bids'] and p['quality']=='PARTIAL'
    p=apply(f,4,2,quote(400,90));assert p['bids'][0]['quantity']==90 and p['quality']=='COMPLETE'


def test_checkpoint_integer_keys_restore_without_rescaling_quantity_or_price():
    store=InMemoryL2CheckpointStore();f=fitter(checkpoint_store=store)
    apply(f,1,1,quote(100,price=10.000000000000002));apply(f,2,1,order(200))
    new=fitter(checkpoint_store=store);p=new.current_events(source_id='qmt',symbols=('600900.SH',))[0][1]
    assert p['bids'][0]['price']==10 and p['bids'][0]['quantity']==120
    assert p['book_source_time_ns']==200 and p['book_sdk_received_time_ns']==1002
