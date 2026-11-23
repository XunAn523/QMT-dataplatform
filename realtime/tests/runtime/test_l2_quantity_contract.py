"""User-approved units are a working contract, not supplier cut evidence."""
from copy import deepcopy
from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path

import pytest

from realtime.split_runtime.l2_book_policy import L2BookPolicy, load_policy

SYMBOLS = ('600900.SH',)


def document():
    return dict(schema='l2-book-policy.v2', symbols=list(SYMBOLS),
        quantity_units=dict(l2_quote='LOT_100_SHARES', l2_order='SHARE', l2_transaction='SHARE'),
        quantity_scales=dict(l2_quote=100, l2_order=1, l2_transaction=1),
        book_quantity_unit='SHARE', units_approved=True, semantics_verified=False,
        snapshot_profile='event-time-quote-priority/v1', snapshot_verified=False,
        price_ticks={}, approval_ref='2026-11-07 user accepted units and equal-time quote priority',
        evidence_origin='USER_APPROVED_INFERENCE',
        evidence_sha256=dict(units='a' * 64, snapshot='b' * 64))


def policy():
    return L2BookPolicy.from_document(document(), SYMBOLS)


def synthetic_policy():
    d = document()
    d.update(evidence_origin='SYNTHETIC_GOLDEN', semantics_verified=True, snapshot_verified=True,
             price_ticks={'600900.SH': '0.01'})
    d['evidence_sha256'].update(semantics='c' * 64, prices='d' * 64)
    return L2BookPolicy.from_document(d, SYMBOLS, allow_synthetic=True)


def test_user_approved_units_enable_only_normalization_and_keep_unproved_cut_partial():
    p = policy()
    assert not p.native_compatible and p.quantity_compatible
    assert p.quantity_scale_for('l2_quote') == 100
    assert p.quantity_scale_for('l2_order') == p.quantity_scale_for('l2_transaction') == 1
    assert p.book_quantity_unit == 'SHARE' and not p.can_increment('600900.SH')
    assert p.snapshot_profile == 'event-time-quote-priority/v1' and not p.snapshot_verified
    assert set(p.reasons('600900.SH')) == {'UNIT_INFERENCE_NOT_INDEPENDENTLY_VERIFIED',
        'snapshot_cut_unproven', 'PRICE_GRID_UNVERIFIED', 'increment_contract_unverified'}
    assert p.evidence_origin == 'USER_APPROVED_INFERENCE'


@pytest.mark.parametrize('change', [
    {'quantity_scales': dict(l2_quote=1, l2_order=1, l2_transaction=1)},
    {'quantity_scales': dict(l2_quote=100, l2_order=100, l2_transaction=1)},
    {'quantity_scales': dict(l2_quote=True, l2_order=1, l2_transaction=1)},
    {'quantity_units': dict(l2_quote='UNKNOWN', l2_order='SHARE', l2_transaction='SHARE')},
    {'book_quantity_unit': 'LOT_100_SHARES'}, {'units_approved': 1},
    {'units_approved': False}, {'snapshot_verified': True}, {'semantics_verified': True},
    {'snapshot_verified': 0}, {'snapshot_profile': 'receipt-order-cut'},
])
def test_working_contract_rejects_wrong_scale_unknown_units_or_fabricated_proof(change):
    d = document(); d.update(change)
    with pytest.raises(ValueError):
        L2BookPolicy.from_document(d, SYMBOLS)


def test_pinned_loader_accepts_user_contract_and_keeps_original_document_immutable(tmp_path):
    d = document(); original = deepcopy(d)
    path = tmp_path / 'l2-book-policy.json'
    body = json.dumps(d).encode(); path.write_bytes(body)
    p = load_policy(SYMBOLS, env=dict(DATA_PLATFORM_L2_BOOK_POLICY=str(path),
        DATA_PLATFORM_L2_BOOK_POLICY_SHA256=sha256(body).hexdigest()), allowed_root=tmp_path)
    assert p.quantity_compatible and not p.can_increment('600900.SH')
    d['quantity_scales']['l2_quote'] = 1
    assert p.quantity_scale_for('l2_quote') == 100 and json.loads(body) == original


def test_conversion_goldens_do_not_authorize_production_synthetic_proof():
    assert synthetic_policy().can_increment('600900.SH')
    d = document(); d['evidence_origin'] = 'SYNTHETIC_GOLDEN'
    with pytest.raises(ValueError, match='synthetic'):
        L2BookPolicy.from_document(d, SYMBOLS)


def test_checked_in_working_contract_matches_user_decisions_and_current_fifteen_symbols():
    root = Path(__file__).resolve().parents[3]
    d = json.loads((root / 'deploy/realtime/linux/l2-book-policy.user-approved-20261107.example.json').read_bytes())
    decision = json.loads((root / 'docs/realtime/acceptance/20261107_l2_unit_decisions.json').read_bytes())
    p = L2BookPolicy.from_document(d, decision['scope'])
    assert len(p.symbols) == 15 and not any(p.can_increment(s) for s in p.symbols)
    assert d['quantity_units'] == decision['quantity_units']
    assert d['quantity_scales'] == decision['quantity_scales_to_share']
    assert d['snapshot_profile'] == decision['snapshot_profile']
    assert not decision['supplier_confirmed'] and not p.snapshot_verified


def fitter(p=None, **kw):
    from realtime.split_runtime.safe_l2_fitter import SafeL2Fitter
    return SafeL2Fitter(policy=p or policy(), max_depth=10, **kw)


def test_native_quote_is_scaled_once_without_altering_raw_and_unproved_deltas_remain_partial():
    from realtime.tests.runtime.test_safe_l2_fitter import apply, quote, order
    f = fitter()
    p = apply(f, 1, 1, quote(100, 954))
    assert p['bids'][0]['quantity'] == 95400 and p['asks'][0]['quantity'] == 10000
    p = apply(f, 2, 1, order(200, qty=700))
    assert p['bids'][0]['quantity'] == 95400
    assert p['book_source_time_ns'] == 100 and p['event_time_ns'] == 200
    assert p['quality'] == 'PARTIAL' and 'snapshot_cut_unproven' in p['quality_reasons']


def test_share_arithmetic_and_replay_use_already_scaled_delta_exactly_once():
    from realtime.tests.runtime.test_safe_l2_fitter import apply, quote, order
    f = fitter(synthetic_policy())
    apply(f, 1, 1, quote(100, 954))
    p = apply(f, 2, 1, order(300, qty=700))
    assert p['bids'][0]['quantity'] == 96100
    p = apply(f, 3, 2, quote(200, 900))
    assert p['bids'][0]['quantity'] == 90700 and p['book_source_time_ns'] == 300
    p = apply(f, 4, 2, order(400, qty=300, side=3))
    assert p['bids'][0]['quantity'] == 90400


def test_transaction_and_cancel_remain_shares_after_quote_normalization():
    from realtime.streaming.contracts import L2BookEvent
    from realtime.tests.runtime.test_safe_l2_fitter import apply, quote, order
    f = fitter(synthetic_policy()); apply(f, 1, 1, quote(100, 954))
    apply(f, 2, 1, order(200, qty=700))
    trade = L2BookEvent(300, 'transaction', price=10, quantity=200,
                       buy_order_id='B', trade_flag=2, trade_type=1)
    p = apply(f, 3, 1, trade)
    assert p['bids'][0]['quantity'] == 95900
    p = apply(f, 4, 2, order(400, qty=500, side=3))
    assert p['bids'][0]['quantity'] == 95400


def test_nonintegral_share_order_is_rejected_without_rounding_or_damaging_baseline():
    from realtime.tests.runtime.test_safe_l2_fitter import apply, quote, order
    f = fitter(synthetic_policy()); before = apply(f, 1, 1, quote(100, 954))
    p = apply(f, 2, 1, order(200, qty=0.5))
    assert p['bids'] == before['bids'] and 'quantity_contract_invalid' in p['quality_reasons']


def test_quote_priority_at_equal_absolute_time_in_both_arrival_orders():
    from realtime.tests.runtime.test_safe_l2_fitter import apply, quote, order
    f = fitter(synthetic_policy())
    apply(f, 1, 1, quote(100, 954))
    p = apply(f, 2, 1, order(100, qty=700))
    assert p['bids'][0]['quantity'] == 95400 and 'snapshot_boundary_ambiguous' in p['quality_reasons']
    f = fitter(synthetic_policy())
    apply(f, 1, 1, quote(100, 954)); apply(f, 2, 1, order(200, qty=700))
    p = apply(f, 3, 2, quote(200, 960))
    assert p['bids'][0]['quantity'] == 96000 and 'snapshot_boundary_ambiguous' in p['quality_reasons']
    assert p['quality'] == 'PARTIAL'


def test_covered_older_delta_does_not_add_or_use_sdk_arrival_order_as_cut():
    from realtime.tests.runtime.test_safe_l2_fitter import apply, quote, order
    f = fitter(synthetic_policy())
    apply(f, 1, 1, quote(300, 954))
    p = apply(f, 2, 1, order(200, qty=700))
    assert p['bids'][0]['quantity'] == 95400 and p['book_source_time_ns'] == 300
    assert 'snapshot_boundary_ambiguous' not in p['quality_reasons']


@pytest.mark.parametrize('qty', [0.001, True, float('inf'), float('nan'), 2**53])
def test_invalid_share_normalization_never_changes_known_book(qty):
    from realtime.tests.runtime.test_safe_l2_fitter import apply, quote
    f = fitter(); before = apply(f, 1, 1, quote(100, 954))
    p = apply(f, 2, 2, quote(200, qty))
    assert p['bids'] == before['bids'] and 'quantity_contract_invalid' in p['quality_reasons']


def test_fractional_lots_are_not_rounded_when_the_exact_result_is_whole_shares():
    from realtime.tests.runtime.test_safe_l2_fitter import apply, quote
    p = apply(fitter(), 1, 1, quote(100, 0.29))
    assert p['bids'][0]['quantity'] == 29


def test_share_checkpoint_restart_never_multiplies_again_and_legacy_units_are_discarded():
    from realtime.streaming.l2_checkpoint import InMemoryL2CheckpointStore
    from realtime.streaming.l2_fit import L2Fitter
    from realtime.tests.runtime.test_safe_l2_fitter import apply, quote
    store = InMemoryL2CheckpointStore(); f = fitter(checkpoint_store=store)
    apply(f, 1, 1, quote(100, 954))
    restored = fitter(checkpoint_store=store)
    p = restored.current_events(source_id='qmt', symbols=SYMBOLS)[0][1]
    assert p['bids'][0]['quantity'] == 95400
    old_store = InMemoryL2CheckpointStore(); old = L2Fitter(max_depth=10, checkpoint_store=old_store)
    apply(old, 1, 1, quote(100, 954)); original = deepcopy(old_store.load_all())
    new = fitter(checkpoint_store=old_store)
    p = new.current_events(source_id='qmt', symbols=SYMBOLS)[0][1]
    assert all(row['quantity'] == 0 for row in p['bids']) and p['book_source_time_ns'] is None
    assert 'quantity_contract_changed' in p['quality_reasons'] and old_store.load_all() == original


def test_public_recovery_requires_the_same_quantity_contract():
    from realtime.split_runtime.l2 import prepare_recovered_book
    stored = dict(quality='COMPLETE', quality_reasons=[], bids=[dict(level=1, price=10, quantity=954)])
    assert prepare_recovered_book(stored, quality_policy=policy()) is None
    correct = dict(stored, quantity_unit='SHARE', quantity_policy_sha256=policy().sha256,
                   bids=[dict(level=1, price=10, quantity=95400)])
    recovered = prepare_recovered_book(correct, quality_policy=policy())
    assert recovered is None and correct['bids'][0]['quantity']==95400
    changed = dict(correct, quantity_policy_sha256='0' * 64)
    assert prepare_recovered_book(changed, quality_policy=policy()) is None
    assert prepare_recovered_book(correct, quality_policy=L2BookPolicy.unverified(SYMBOLS)) is None


def test_lane_tags_canonical_book_but_preserves_original_raw_numbers():
    from realtime.tests.runtime.test_l2_safe_lane import BASE, lane, raw
    from realtime.tests.runtime.test_safe_l2_fitter import quote, order
    value, messages = lane(quality_policy=policy())
    first = raw(1, 1, quote(BASE+1, 954))
    first = replace(first, raw_payload=json.dumps(dict(vendor_payload=dict(time=BASE//1000000,
        bidVol=[954], askVol=[100]))).encode())
    original = first.raw_payload
    second = raw(2, 1, order(BASE+2, qty=700))
    second = replace(second, raw_payload=json.dumps(dict(vendor_payload=dict(time=BASE//1000000,volume=700))).encode())
    value.ingest(first, BASE+1001); value.ingest(second, BASE+1002)
    public = [p for stream, p in messages if stream == 'l2_book']
    assert len(public) == 2 and all(p['quantity_unit'] == 'SHARE' for p in public)
    assert public[-1]['quantity_policy_sha256'] == policy().sha256
    assert public[-1]['bids'][0]['quantity'] == 95400
    assert [p for stream, p in messages if stream == 'l2_quote'][0]['records'][0]['bidVol'] == [954]
    assert [p for stream, p in messages if stream == 'l2_order'][0]['records'][0]['volume'] == 700
    assert first.raw_payload == original
    summary = value.policy_summary()
    assert summary['schema'] == 'l2-book-policy.v2' and summary['quantity_scales']['l2_quote'] == 100
    assert summary['book_quantity_unit'] == 'SHARE' and summary['increment_symbols'] == 0


def test_unit_cutover_keeps_public_sequence_continuous_without_reusing_old_quantities():
    from realtime.split_runtime.gateway import GatewayPool
    from realtime.tests.runtime.test_safe_l2_fitter import apply, quote
    f = fitter()
    stored = dict(symbol='600900.SH', source_session_id='session', source_generation=1,
        book_sequence=90000, bids=[dict(level=1, price=10, quantity=954)])
    # _raw's source session is test-defined; bind exactly to its actual epoch.
    from realtime.tests.streaming.test_l2_book import _raw
    from realtime.streaming.contracts import FeedKind
    stored['source_session_id'] = _raw(1, 1, FeedKind.L2_QUOTE, quote(100)).source_session_id
    assert f.seed_public_sequence(stored)
    p = apply(f, 1, 1, quote(100, 954))
    assert p['book_sequence'] == 90001 and p['bids'][0]['quantity'] == 95400
    pool = GatewayPool(); assert pool.publish('l2_book', stored)
    assert pool.publish('l2_book', p)
    assert not f.seed_public_sequence(dict(stored, book_sequence=True))
    assert len(f._publication_sequence_floors) == 1
    other = dict(stored, source_generation=2, book_sequence=999999)
    newer = fitter(); assert newer.seed_public_sequence(other)
    assert apply(newer, 1, 1, quote(100, 954))['book_sequence'] == 1
