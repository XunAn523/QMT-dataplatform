"""Approved working arithmetic executes without fabricated supplier proofs."""
from copy import deepcopy
from dataclasses import replace
import hashlib,json

import pytest

from realtime.split_runtime.l2_book_policy import load_policy, L2BookPolicy
from realtime.tests.runtime.test_l2_quantity_contract import document
from realtime.split_runtime.safe_l2_fitter import SafeL2Fitter
from realtime.tests.runtime.test_safe_l2_fitter import apply,quote,order
from realtime.streaming.contracts import L2BookEvent
from realtime.streaming.l2_checkpoint import InMemoryL2CheckpointStore,L2CheckpointError


def setup(tmp_path,change=None):
    d=document();policy=L2BookPolicy.from_document(d,('600900.SH',))
    execution=dict(schema='l2-increment-execution.v1',mode='USER_APPROVED_WORKING_V1',
        symbols=['600900.SH'],quantity_policy_sha256=policy.sha256,
        price_key='FINITE_NATIVE_VALUE_EXACT_V1',snapshot_rule='SOURCE_TIME_QUOTE_PRIORITY_V1',
        reference_handling='KNOWN_ORDER_ONLY_V1',approval_ref='2026-11-19 user authorized arithmetic and deployment',
        approval_sha256='a'*64)
    if change:execution.update(change)
    env={}
    for prefix,name,value in [('DATA_PLATFORM_L2_BOOK_POLICY','quantity.json',d),
                              ('DATA_PLATFORM_L2_INCREMENT_CONTRACT','execution.json',execution)]:
        path=tmp_path/name;body=json.dumps(value).encode();path.write_bytes(body);path.chmod(0o600)
        env[prefix]=str(path);env[prefix+'_SHA256']=hashlib.sha256(body).hexdigest()
    return env,policy,execution


def working(tmp_path,**kwargs):
    env,_,_=setup(tmp_path)
    p=load_policy(('600900.SH',),env=env,allowed_root=tmp_path)
    return p,SafeL2Fitter(policy=p,max_depth=10,**kwargs)


def test_working_contract_enables_only_approved_scope_and_keeps_proof_flags_false(tmp_path):
    p,_=working(tmp_path)
    assert p.can_increment('600900.SH') and not p.can_increment('000333.SZ')
    assert not p.semantics_verified and not p.snapshot_verified and p.tick('600900.SH') is None
    assert p.quantity_compatible and p.quantity_scale_for('l2_quote')==100
    assert 'increment_contract_unverified' not in p.reasons('600900.SH')


def test_add_trade_and_cancel_really_change_share_quantities(tmp_path):
    _,f=working(tmp_path)
    q=apply(f,1,1,quote(100,954));assert q['bids'][0]['quantity']==95400
    added=apply(f,2,1,order(200,qty=700));assert added['bids'][0]['quantity']==96100
    traded=apply(f,3,1,L2BookEvent(300,'transaction',price=10,quantity=200,
        buy_order_id='B',trade_flag=2,trade_type=0))
    assert traded['bids'][0]['quantity']==95900
    cancelled=apply(f,4,2,order(400,qty=500,side=3))
    assert cancelled['bids'][0]['quantity']==95400


def test_same_time_post_quote_events_replay_once_in_original_source_order(tmp_path):
    _,f=working(tmp_path)
    apply(f,1,1,quote(100,954));apply(f,2,1,order(200,qty=700))
    apply(f,3,1,L2BookEvent(200,'transaction',price=10,quantity=200,
        buy_order_id='B',trade_flag=2,trade_type=0))
    recalibrated=apply(f,4,2,quote(150,954))
    assert recalibrated['bids'][0]['quantity']==95900
    assert recalibrated['book_source_time_ns']==200
    assert 'snapshot_increment_order_ambiguous' not in recalibrated['quality_reasons']
    equal=apply(f,5,3,quote(200,959))
    assert equal['bids'][0]['quantity']==95900


def test_unknown_cancel_and_excess_trade_preserve_known_quantity(tmp_path):
    _,f=working(tmp_path);apply(f,1,1,quote(100,954));before=apply(f,2,1,order(200,qty=700))
    unknown=apply(f,3,2,order(300,key='UNKNOWN',qty=100,side=3))
    assert unknown['bids']==before['bids'] and 'unmatched_cancel_reference' in unknown['quality_reasons']
    excess=apply(f,4,1,L2BookEvent(400,'transaction',price=10,quantity=701,
        buy_order_id='B',trade_flag=2,trade_type=0))
    assert excess['bids']==before['bids'] and 'order_remaining_underflow' in excess['quality_reasons']


@pytest.mark.parametrize('change',[
    dict(symbols=['000333.SZ']),dict(quantity_policy_sha256='0'*64),dict(mode='ENABLE_EVERYTHING'),
    dict(price_key='GUESS_TICK'),dict(snapshot_rule='SERVER_CLOCK'),
    dict(reference_handling='GUESS_MISSING_ORDER'),dict(approval_ref=''),dict(approval_sha256='bad')])
def test_execution_contract_rejects_unapproved_scope_or_weakened_math(tmp_path,change):
    env,_,_=setup(tmp_path,change)
    with pytest.raises(ValueError):load_policy(('600900.SH',),env=env,allowed_root=tmp_path)


def test_unbound_or_tampered_execution_document_is_rejected(tmp_path):
    env,_,_=setup(tmp_path)
    path=tmp_path/'execution.json';path.write_bytes(path.read_bytes()+b' ')
    with pytest.raises(ValueError):load_policy(('600900.SH',),env=env,allowed_root=tmp_path)


def test_same_unit_contract_does_not_restore_an_old_execution_checkpoint(tmp_path):
    store=InMemoryL2CheckpointStore();env,old_policy,_=setup(tmp_path)
    old=SafeL2Fitter(policy=old_policy,max_depth=10,checkpoint_store=store)
    apply(old,1,1,quote(100,954));old_document=deepcopy(store.load_all())
    policy=load_policy(('600900.SH',),env=env,allowed_root=tmp_path)
    assert policy.sha256==old_policy.sha256
    with pytest.raises(L2CheckpointError):
        SafeL2Fitter(policy=policy,max_depth=10,checkpoint_store=store)
    assert store.load_all()==old_document


def test_working_checkpoint_keeps_share_scale_and_binds_execution_hash(tmp_path):
    store=InMemoryL2CheckpointStore();p,f=working(tmp_path,checkpoint_store=store)
    apply(f,1,1,quote(100,954));apply(f,2,1,order(200,qty=700))
    saved=deepcopy(store.load_all())
    restored=SafeL2Fitter(policy=p,max_depth=10,checkpoint_store=store)
    value=apply(restored,3,1,L2BookEvent(300,'transaction',price=10,quantity=200,
        buy_order_id='B',trade_flag=2,trade_type=0))
    assert value['bids'][0]['quantity']==95900
    with pytest.raises(L2CheckpointError):
        SafeL2Fitter(policy=replace(p,execution_contract_sha256='0'*64),max_depth=10,
            checkpoint_store=checkpoint_store_from(saved))


def checkpoint_store_from(rows):
    store=InMemoryL2CheckpointStore()
    for key,value in rows:store.save(key,value)
    return store


def test_real_lane_publishes_changed_full_book_under_working_contract(tmp_path):
    from types import SimpleNamespace
    from realtime.split_runtime.l2 import L2Lane
    from realtime.tests.runtime.test_l2_safe_lane import raw,BASE
    p,_=working(tmp_path);messages=[]
    lane=L2Lane(day='2026-11-06',symbols=('600900.SH',),quality_policy=p,
        admission=SimpleNamespace(accept=lambda **_:True),emit=lambda s,v:messages.append((s,v)) or True,
        persist=lambda *_:True,incident=lambda *_:None)
    lane.ingest(raw(1,1,quote(BASE+1,954)),BASE+1001)
    lane.ingest(raw(2,1,order(BASE+2,qty=700)),BASE+1002)
    lane.ingest(raw(3,1,L2BookEvent(BASE+3,'transaction',price=10,quantity=200,
        buy_order_id='B',trade_flag=2,trade_type=0)),BASE+1003)
    books=[v for s,v in messages if s=='l2_book']
    assert [v['bids'][0]['quantity'] for v in books]==[95400,96100,95900]
    assert all(v['quality']=='COMPLETE' and v['quality_scope']=='GENERATION_ONLY_V1' for v in books)
    assert lane.policy_summary()['increment_symbols']==1
    assert lane.policy_summary()['increment_execution_mode']=='USER_APPROVED_WORKING_V1'
