"""User contract: generated full snapshots and latency, no reference proof gate."""
from copy import deepcopy
from types import SimpleNamespace

import pytest

from realtime.streaming import public_book_projection as projection
from realtime.split_runtime.l2 import L2Lane, prepare_recovered_book
from realtime.split_runtime.gateway import GatewayPool
from realtime.tests.runtime.test_l2_safe_lane import BASE, raw
from realtime.tests.runtime.test_safe_l2_fitter import quote, order


SCOPE = 'GENERATION_ONLY_V1'


def source_event():
    return dict(symbol='600900.SH', source_session_id='session', source_generation=1,
        book_sequence=1, event_time_ns=BASE+1, received_at_utc_ns=BASE+1001,
        quality='PARTIAL', quality_reasons=['PRICE_GRID_UNVERIFIED','snapshot_cut_unproven'],
        bids=[dict(level=1,price=10,quantity=100)], asks=[dict(level=1,price=11,quantity=100)])


def generated():
    return projection.project_book(source_event(), units_verified=False,
        book_source_time_ns=None, book_sdk_received_time_ns=None, quality_scope=SCOPE)


def test_proof_limits_are_diagnostics_and_do_not_fail_successful_generation():
    event=source_event();original=deepcopy(event)
    value=projection.project_book(event, units_verified=False,
        book_source_time_ns=None, book_sdk_received_time_ns=None, quality_scope=SCOPE)
    assert value['quality']=='COMPLETE' and value['quality_scope']==SCOPE
    assert value['quality_reasons']==[]
    assert set(value['diagnostic_reasons'])=={'PRICE_GRID_UNVERIFIED','snapshot_cut_unproven',
        'UNIT_UNVERIFIED','BOOK_SOURCE_TIME_UNVERIFIED','BOOK_RECEIPT_TIME_UNVERIFIED'}
    assert value['source_time_ns'] is None and value['sdk_received_time_ns'] is None
    assert value['trigger_source_time_ns']==BASE+1
    assert event==original


@pytest.mark.parametrize('change', [
    dict(bids=[dict(level=1,price=float('nan'),quantity=10)]),
    dict(asks=[dict(level=1,price=10,quantity=-1)]),
    dict(book_sequence=0), dict(source_generation=0),
    dict(bids=[dict(level=1,price=10,quantity=10),dict(level=2,price=11,quantity=10)]),
])
def test_generation_contract_still_rejects_unserializable_or_malformed_snapshots(change):
    event=source_event();event.update(change)
    with pytest.raises(projection.BookProjectionError):
        projection.project_book(event,units_verified=False,book_source_time_ns=None,
            book_sdk_received_time_ns=None,quality_scope=SCOPE)


def test_default_lane_generates_complete_snapshots_without_enabling_unproved_arithmetic():
    messages=[]
    lane=L2Lane(day='2026-11-06',symbols=('600900.SH',),
        admission=SimpleNamespace(accept=lambda **_:True),emit=lambda s,p:messages.append((s,p)) or True,
        persist=lambda *_:True,incident=lambda *_:None)
    lane.ingest(raw(1,1,quote(BASE+1)),BASE+1001)
    lane.ingest(raw(2,1,order(BASE+2,qty=700)),BASE+1002)
    books=[p for s,p in messages if s=='l2_book']
    assert len(books)==2 and all(p['quality']=='COMPLETE' for p in books)
    assert books[0]['bids']==books[1]['bids']
    assert not lane.policy.can_increment('600900.SH')
    assert books[-1]['book_sequence']>books[0]['book_sequence']
    assert books[-1]['source_time_ns']==BASE+1
    assert books[-1]['trigger_source_time_ns']==BASE+2
    assert 'increment_contract_unverified' in books[-1]['diagnostic_reasons']
    assert lane.quality_reason_totals['increment_contract_unverified']==2
    lane.gap('600900.SH','L2_FEED_SEQUENCE_GAP',BASE+2000)
    assert lane.books['600900.SH']['quality']=='COMPLETE'
    assert 'L2_FEED_SEQUENCE_GAP' in lane.books['600900.SH']['diagnostic_reasons']


def test_memory_only_book_rejects_all_previous_generation_snapshots():
    value=prepare_recovered_book(generated(),quality_scope=SCOPE)
    assert value is None


def test_gateway_source_warning_preserves_generation_scope_and_diagnostic_visibility():
    pool=GatewayPool();pool.publish('l2_book',generated());pool.status('l2',True)
    pool.status('l2',False)
    value=pool.values[('l2_book','600900.SH','')][1]
    assert value['quality']=='COMPLETE' and value['quality_reasons']==[]
    assert 'SOURCE_CONTROL_UNAVAILABLE' in value['diagnostic_reasons']


def test_unknown_quality_scope_cannot_silently_select_a_different_contract():
    with pytest.raises(projection.BookProjectionError):
        projection.project_book(source_event(),units_verified=False,
            book_source_time_ns=None,book_sdk_received_time_ns=None,quality_scope='TYPO')
