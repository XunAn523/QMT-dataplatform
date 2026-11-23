import copy,json
from hashlib import sha256
import pytest

SYMBOLS=('600900.SH',)
def document():
    return dict(schema='l2-book-policy.v1',symbols=list(SYMBOLS),quantity_scale=1,
        quantity_units=dict(l2_quote=None,l2_order=None,l2_transaction=None),units_verified=False,
        semantics_verified=False,snapshot_profile=None,price_ticks={},approval_ref='',
        evidence_origin='UNVERIFIED',evidence_sha256={})

def verified_document():
    d=document();d.update(quantity_units=dict.fromkeys(d['quantity_units'],'VENDOR_NATIVE'),units_verified=True,
        semantics_verified=True,snapshot_profile='event-time-inclusive/same-quantity-unit-v1',
        price_ticks={'600900.SH':'0.01'},approval_ref='synthetic test only',evidence_origin='SYNTHETIC_GOLDEN',
        evidence_sha256=dict.fromkeys(('units','semantics','snapshot','prices'),'a'*64))
    return d

def test_default_never_claims_unknown_units_or_tick_or_cut_are_verified():
    from realtime.split_runtime.l2_book_policy import L2BookPolicy
    p=L2BookPolicy.unverified(SYMBOLS)
    assert not p.can_increment('600900.SH')
    assert set(p.reasons('600900.SH'))=={'NATIVE_UNITS_UNVERIFIED','PRICE_GRID_UNVERIFIED','increment_contract_unverified'}

@pytest.mark.parametrize('key,value',[('quantity_scale',100),('quantity_scale',True),('units_verified',1),('snapshot_profile','guessed-cut')])
def test_no_quantity_conversion_or_implicit_proof_switch(key,value):
    from realtime.split_runtime.l2_book_policy import L2BookPolicy
    d=document();d[key]=value
    with pytest.raises(ValueError):L2BookPolicy.from_document(d,SYMBOLS)

def test_synthetic_proof_is_only_accepted_with_explicit_test_option():
    from realtime.split_runtime.l2_book_policy import L2BookPolicy
    with pytest.raises(ValueError,match='synthetic'):L2BookPolicy.from_document(verified_document(),SYMBOLS)
    p=L2BookPolicy.from_document(verified_document(),SYMBOLS,allow_synthetic=True)
    assert p.can_increment('600900.SH') and p.native_compatible
    assert p.reasons('600900.SH')==()

def test_missing_proof_and_mismatched_units_never_enable_mixed_arithmetic():
    from realtime.split_runtime.l2_book_policy import L2BookPolicy
    d=verified_document();del d['evidence_sha256']['snapshot']
    with pytest.raises(ValueError,match='proof'):L2BookPolicy.from_document(d,SYMBOLS,allow_synthetic=True)
    d=verified_document();d['quantity_units']['l2_order']='DIFFERENT_UNIT'
    p=L2BookPolicy.from_document(d,SYMBOLS,allow_synthetic=True)
    assert not p.can_increment('600900.SH') and 'NATIVE_UNITS_MISMATCH' in p.reasons('600900.SH')

def test_policy_is_exact_symbol_scope_and_copied_from_input():
    from realtime.split_runtime.l2_book_policy import L2BookPolicy
    d=document()
    with pytest.raises(ValueError,match='symbols'):L2BookPolicy.from_document(d,('600941.SH',))
    p=L2BookPolicy.from_document(d,SYMBOLS);old=p.sha256
    d['quantity_scale']=100
    assert p.sha256==old and not p.native_compatible

def test_loader_binds_exact_file_hash_and_rejects_synthetic_even_if_pinned(tmp_path):
    from realtime.split_runtime.l2_book_policy import load_policy
    path=tmp_path/'l2-book-policy.json';body=json.dumps(document()).encode();path.write_bytes(body)
    env=dict(DATA_PLATFORM_L2_BOOK_POLICY=str(path),DATA_PLATFORM_L2_BOOK_POLICY_SHA256=sha256(body).hexdigest())
    assert not load_policy(SYMBOLS,env=env,allowed_root=tmp_path).native_compatible
    path.write_bytes(json.dumps(verified_document()).encode())
    with pytest.raises(ValueError,match='hash'):load_policy(SYMBOLS,env=env,allowed_root=tmp_path)
    env['DATA_PLATFORM_L2_BOOK_POLICY_SHA256']=sha256(path.read_bytes()).hexdigest()
    with pytest.raises(ValueError,match='synthetic'):load_policy(SYMBOLS,env=env,allowed_root=tmp_path)
