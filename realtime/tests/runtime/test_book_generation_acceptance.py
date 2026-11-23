"""Generation acceptance is independent of legacy PARTIAL/proof diagnostics."""
from copy import deepcopy

import pytest

from realtime.split_runtime.book_reference import assess_book_quality
from realtime.streaming.public_book_projection import GENERATION_ONLY, project_book
from realtime.tests.runtime.test_book_generation_quality import source_event


def generated():
    return project_book(source_event(), units_verified=False, book_source_time_ns=None,
        book_sdk_received_time_ns=None, quality_scope=GENERATION_ONLY)


def test_new_complete_book_with_proof_diagnostics_passes_generation_only():
    value=generated();before=deepcopy(value)
    result=assess_book_quality(value)
    assert result['generation_status']=='PASS'
    assert result['market_verification_required'] is False
    assert result['classification']=='MIXED_LIMITATIONS'
    assert result['wire_quality']=='COMPLETE'
    assert result['g00_unlocked'] is False
    assert value==before


def test_valid_legacy_partial_also_passes_new_generation_acceptance_without_rewriting_evidence():
    value=generated();value.pop('quality_scope')
    value['quality']='PARTIAL';value['quality_reasons']=value.pop('diagnostic_reasons')
    before=deepcopy(value);result=assess_book_quality(value)
    assert result['generation_status']=='PASS'
    assert result['wire_quality']=='PARTIAL'
    assert result['market_verification_required'] is False
    assert value==before


@pytest.mark.parametrize('change', [
    dict(bids=None),dict(book_sequence=0),dict(source_session_id=''),
    dict(asks=[dict(level=1,price=11,quantity=-1)]),
    dict(bids=[dict(level=2,price=10,quantity=100)]),
    dict(bids=[dict(level=1,price=10,quantity=100),dict(level=2,price=11,quantity=100)]),
])
def test_generated_message_must_still_be_a_well_formed_full_snapshot(change):
    value=generated();value.update(change)
    assert assess_book_quality(value)['generation_status']=='FAIL'


def test_generation_partial_and_unknown_scope_are_not_declared_successful():
    value=generated();value.update(quality='PARTIAL',quality_reasons=['SNAPSHOT_GENERATION_INCOMPLETE'])
    assert assess_book_quality(value)['generation_status']=='FAIL'
    value=generated();value['quality_scope']='UNRECOGNIZED'
    assert assess_book_quality(value)['generation_status']=='FAIL'
