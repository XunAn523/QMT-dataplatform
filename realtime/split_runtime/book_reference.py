"""Bounded offline reference comparison; symptoms never imply a proved cause."""
import re
from realtime.streaming.public_book_projection import (
    GENERATION_ONLY, EVIDENCE_QUALITY, validate_generated_book, BookProjectionError)


_CLASSES={
    'NATIVE_UNITS_UNVERIFIED':'CONTRACT_UNVERIFIED',
    'NATIVE_UNITS_MISMATCH':'CONTRACT_MISMATCH',
    'UNIT_INFERENCE_NOT_INDEPENDENTLY_VERIFIED':'CONTRACT_UNVERIFIED',
    'quantity_contract_invalid':'INPUT_QUANTITY_INVALID',
    'quantity_contract_changed':'RECOVERY_UNVERIFIED',
    'PRICE_GRID_UNVERIFIED':'CONTRACT_UNVERIFIED',
    'price_grid_invalid':'INPUT_PRICE_INVALID',
    'increment_contract_unverified':'CONTRACT_UNVERIFIED',
    'trade_reference_side_mismatch':'REFERENCE_UNVERIFIED',
    'order_reference_side_mismatch':'REFERENCE_UNVERIFIED',
    'ambiguous_cancel_reference':'REFERENCE_UNVERIFIED',
    'order_identity_reused':'REFERENCE_UNVERIFIED',
    'book_state_time_unverified':'STATE_TIME_UNVERIFIED',
    'checkpoint_policy_changed':'RECOVERY_UNVERIFIED',
    'order_reference_capacity':'STATE_CAPACITY_EXCEEDED',
    'BOOK_SOURCE_TIME_UNVERIFIED':'STATE_TIME_UNVERIFIED',
    'BOOK_RECEIPT_TIME_UNVERIFIED':'STATE_TIME_UNVERIFIED',
    'UNIT_UNVERIFIED':'CONTRACT_UNVERIFIED',
    'baseline_quote_required':'INITIAL_STATE_UNVERIFIED',
    'snapshot_cut_unproven':'SNAPSHOT_ALIGNMENT_UNVERIFIED',
    'snapshot_boundary_ambiguous':'SNAPSHOT_ALIGNMENT_UNVERIFIED',
    'snapshot_history_unavailable':'SNAPSHOT_ALIGNMENT_UNVERIFIED',
    'snapshot_increment_order_ambiguous':'SNAPSHOT_ALIGNMENT_UNVERIFIED',
    'snapshot_order_reference_unproven':'SNAPSHOT_ALIGNMENT_UNVERIFIED',
    'order_reference_reconciliation_unverified':'SNAPSHOT_ALIGNMENT_UNVERIFIED',
    'unmatched_cancel_reference':'REFERENCE_UNVERIFIED',
    'unmatched_szse_cancel_reference':'REFERENCE_UNVERIFIED',
    'unmatched_trade_reference':'REFERENCE_UNVERIFIED',
    'order_remaining_underflow':'NUMERICAL_SYMPTOM_UNATTRIBUTED',
    'book_level_underflow':'NUMERICAL_SYMPTOM_UNATTRIBUTED',
    'unpriced_market_order':'PRICE_SEMANTICS_UNVERIFIED',
    'SNAPSHOT_GENERATION_INCOMPLETE':'GENERATION_INCOMPLETE',
}


def reason_class(reason):
    if reason in _CLASSES:return _CLASSES[reason]
    if reason.startswith(('fitted_crossed_','fitted_locked_','vendor_crossed_','vendor_locked_')):
        return 'OBSERVED_BOOK_RELATION'
    if reason.startswith(('SOURCE_','L2_FEED_','input_sequence_gap')):
        return 'COVERAGE_OR_SOURCE_LIFECYCLE'
    return 'UNCLASSIFIED'


# These reasons describe declared proof limits, rather than an observed gap,
# malformed input or numerical symptom. Snapshot-boundary observations remain
# separate even though they share a class with the unproved contract cut.
_CONTRACT_LIMITATIONS = frozenset({
    'NATIVE_UNITS_UNVERIFIED', 'UNIT_UNVERIFIED',
    'UNIT_INFERENCE_NOT_INDEPENDENTLY_VERIFIED', 'PRICE_GRID_UNVERIFIED',
    'increment_contract_unverified', 'snapshot_cut_unproven',
})


def assess_book_quality(payload):
    """Generation acceptance plus diagnostics; no independent reference gate.

    This also evaluates legacy PARTIAL payloads without rewriting their wire
    evidence. Latency is a separate requirement and is not signed off here.
    """
    result = dict(schema='l2-book-quality-assessment.v2', scope='generation_and_diagnostics',
        classification='INVALID_QUALITY_CONTRACT', wire_quality=None,
        generation_status='FAIL', generation_errors=['quality_contract_invalid'],
        generation_contract=GENERATION_ONLY, market_verification_required=False,
        contract_limitations=[], observed_limitations=[], unclassified_reasons=[],
        reason_classes={}, market_correctness='UNVERIFIED', root_cause='UNVERIFIED',
        g00_unlocked=False)
    if not isinstance(payload, dict):
        return result
    quality, reasons = payload.get('quality'), payload.get('quality_reasons')
    scope = payload.get('quality_scope', EVIDENCE_QUALITY)
    result['wire_quality'] = quality if quality in ('COMPLETE', 'PARTIAL') else None
    if (scope not in (EVIDENCE_QUALITY, GENERATION_ONLY)
            or quality not in ('COMPLETE', 'PARTIAL') or not isinstance(reasons, list)
            or len(reasons) > 64
            or any(not isinstance(reason, str) or not 1 <= len(reason) <= 128 for reason in reasons)
            or (quality == 'COMPLETE') != (not reasons)):
        return result
    if scope == GENERATION_ONLY:
        diagnostics=payload.get('diagnostic_reasons')
        if (not isinstance(diagnostics,list) or len(diagnostics)>64
                or any(not isinstance(reason,str) or not 1<=len(reason)<=128 for reason in diagnostics)):
            return result
        reasons=reasons+diagnostics
    try:
        validate_generated_book(payload)
        result.update(generation_status='PASS',generation_errors=[])
    except BookProjectionError as error:
        result['generation_errors']=[str(error)]
    if scope == GENERATION_ONLY and quality != 'COMPLETE':
        result.update(generation_status='FAIL',generation_errors=['declared_generation_incomplete'])
    unique = sorted(set(reasons))
    classes = {reason: reason_class(reason) for reason in unique}
    limits = [reason for reason in unique if reason in _CONTRACT_LIMITATIONS]
    unknown = [reason for reason in unique if classes[reason] == 'UNCLASSIFIED']
    observed = [reason for reason in unique if reason not in _CONTRACT_LIMITATIONS and reason not in unknown]
    classification = ('DECLARED_COMPLETE' if not unique else
        'UNCLASSIFIED_LIMITATIONS' if unknown else
        'MIXED_LIMITATIONS' if limits and observed else
        'CONTRACT_LIMITED' if limits else 'OBSERVED_LIMITATIONS')
    return dict(result, classification=classification, contract_limitations=limits,
        observed_limitations=observed, unclassified_reasons=unknown, reason_classes=classes)


def assess_reference_window(actual,expected,proof):
    """Compare numerical payloads only after declared input prerequisites.

    Proof authenticity and market sign-off remain an operator obligation. A
    synthetic PASS can never turn production unit/cut flags on or unlock G00.
    """
    result=dict(status='UNVERIFIED',market_correctness='UNVERIFIED',g00_unlocked=False,
                scope='bounded_reference_comparison_only',mismatches=[])
    if (not isinstance(actual,(list,tuple)) or not isinstance(expected,(list,tuple))
            or not 0<len(actual)<=10000 or len(actual)!=len(expected)
            or not isinstance(proof,dict)):
        return dict(result,reason='bounded_complete_reference_required')
    required=('complete_input_sequence','initial_quote_verified','cut_verified','native_units_verified')
    if (any(proof.get(key) is not True for key in required)
            or not re.fullmatch('[0-9a-f]{64}',str(proof.get('input_manifest_sha256','')))
            or proof.get('reference_origin') not in ('SYNTHETIC_GOLDEN','MARKET_REFERENCE')):
        return dict(result,reason='missing_initial_cut_unit_or_contiguous_input_proof')
    fields=('symbol','source_session_id','source_generation','book_sequence')
    seen=set()
    for index,(a,b) in enumerate(zip(actual,expected)):
        if not isinstance(a,dict) or not isinstance(b,dict):return dict(result,reason='invalid_reference_row')
        identity=tuple(b.get(key) for key in fields)
        if (not all(isinstance(value,str) and value for value in identity[:2])
                or any(type(value) is not int or value<=0 for value in identity[2:]) or identity in seen
                or any(a.get(key)!=b.get(key) for key in fields)):
            return dict(result,reason='reference_identity_mismatch_or_duplicate')
        seen.add(identity)
        if a.get('bids')!=b.get('bids') or a.get('asks')!=b.get('asks'):
            if len(result['mismatches'])<64:result['mismatches'].append(index)
    return dict(result,status='FAIL' if result['mismatches'] else 'PASS',
                reason='numerical_mismatch' if result['mismatches'] else 'declared_reference_equal',
                compared=len(actual),reference_origin=proof['reference_origin'])
