"""Quality reporting separates proof limits from observed state conditions."""
from copy import deepcopy

import pytest

from realtime.split_runtime import book_reference


LIMITS = ['PRICE_GRID_UNVERIFIED', 'UNIT_INFERENCE_NOT_INDEPENDENTLY_VERIFIED',
          'increment_contract_unverified', 'snapshot_cut_unproven']


def assess(quality='PARTIAL', reasons=None):
    return book_reference.assess_book_quality(dict(
        quality=quality, quality_reasons=LIMITS if reasons is None else reasons))


def test_observed_production_contract_limits_do_not_imply_a_broken_book_algorithm():
    payload = dict(quality='PARTIAL', quality_reasons=list(LIMITS))
    original = deepcopy(payload)
    result = book_reference.assess_book_quality(payload)
    assert result['classification'] == 'CONTRACT_LIMITED'
    assert result['contract_limitations'] == sorted(LIMITS)
    assert result['observed_limitations'] == result['unclassified_reasons'] == []
    assert result['wire_quality'] == 'PARTIAL'
    assert result['market_correctness'] == 'UNVERIFIED' and result['g00_unlocked'] is False
    assert payload == original


@pytest.mark.parametrize('reason,expected_class', [
    ('unpriced_market_order', 'PRICE_SEMANTICS_UNVERIFIED'),
    ('snapshot_boundary_ambiguous', 'SNAPSHOT_ALIGNMENT_UNVERIFIED'),
    ('input_sequence_gap', 'COVERAGE_OR_SOURCE_LIFECYCLE'),
    ('BOOK_SOURCE_TIME_UNVERIFIED', 'STATE_TIME_UNVERIFIED'),
])
def test_observed_conditions_cannot_be_hidden_by_always_present_contract_limits(reason, expected_class):
    result = assess(reasons=LIMITS + [reason])
    assert result['classification'] == 'MIXED_LIMITATIONS'
    assert result['observed_limitations'] == [reason]
    assert result['reason_classes'][reason] == expected_class


def test_numerical_symptom_is_reported_without_claiming_the_supplier_or_code_is_the_cause():
    result = assess(reasons=['book_level_underflow'])
    assert result['classification'] == 'OBSERVED_LIMITATIONS'
    assert result['reason_classes']['book_level_underflow'] == 'NUMERICAL_SYMPTOM_UNATTRIBUTED'
    assert result['root_cause'] == 'UNVERIFIED'


def test_unknown_reason_remains_visible_and_never_becomes_contract_only():
    result = assess(reasons=LIMITS + ['new_vendor_condition'])
    assert result['classification'] == 'UNCLASSIFIED_LIMITATIONS'
    assert result['unclassified_reasons'] == ['new_vendor_condition']


def test_complete_is_a_wire_declaration_not_an_independent_market_acceptance_pass():
    result = assess('COMPLETE', [])
    assert result['classification'] == 'DECLARED_COMPLETE'
    assert result['market_correctness'] == 'UNVERIFIED'
    assert result['g00_unlocked'] is False


@pytest.mark.parametrize('payload', [
    {}, None, dict(quality='PARTIAL', quality_reasons=[]),
    dict(quality='COMPLETE', quality_reasons=LIMITS),
    dict(quality='COMPLETE'), dict(quality='OTHER', quality_reasons=[]),
    dict(quality='PARTIAL', quality_reasons='input_sequence_gap'),
    dict(quality='PARTIAL', quality_reasons=[None]),
    dict(quality='PARTIAL', quality_reasons=['x' * 129]),
    dict(quality='PARTIAL', quality_reasons=['x'] * 65),
])
def test_inconsistent_or_unbounded_quality_contract_is_not_accepted(payload):
    result = book_reference.assess_book_quality(payload)
    assert result['classification'] == 'INVALID_QUALITY_CONTRACT'
    assert result['market_correctness'] == 'UNVERIFIED'


def test_duplicate_reasons_are_counted_once_per_payload():
    assert assess(reasons=LIMITS + LIMITS)['contract_limitations'] == sorted(LIMITS)
