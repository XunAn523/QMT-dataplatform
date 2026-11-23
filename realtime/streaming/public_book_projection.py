"""Public Book DTO with explicit generation-only or legacy evidence quality.

Generation success does not assert market truth. State time and diagnostics
remain real; the trigger event's time is never substituted for unknown time.
"""
from math import isfinite
from numbers import Real
from collections.abc import Mapping


class BookProjectionError(ValueError):
    pass


GENERATION_ONLY = 'GENERATION_ONLY_V1'
EVIDENCE_QUALITY = 'EVIDENCE_V1'


def book_diagnostics(value):
    return value.get('diagnostic_reasons', ()) if value.get('quality_scope') == GENERATION_ONLY else value.get('quality_reasons', ())


def mark_book_diagnostic(value, reason):
    result = dict(value)
    if value.get('quality_scope') == GENERATION_ONLY:
        result['diagnostic_reasons'] = sorted(set(book_diagnostics(value)) | {reason})
    else:
        result['quality'] = 'PARTIAL'
        result['quality_reasons'] = sorted(set(book_diagnostics(value)) | {reason})
    return result


def _positive_int(value):
    return type(value) is int and value > 0


def _levels(value, *, side=None):
    if not isinstance(value, (tuple, list)) or len(value) > 10:
        raise BookProjectionError('invalid depth')
    result = []
    padding = False
    previous_price = None
    for index, row in enumerate(value, 1):
        if (type(row) is not dict and not isinstance(row, Mapping)) or row.get('level') != index:
            raise BookProjectionError('invalid level identity')
        price, quantity = row.get('price'), row.get('quantity')
        if (isinstance(price, bool) or isinstance(quantity, bool)
                or (type(price) not in (int,float) and not isinstance(price, Real))
                or (type(quantity) not in (int,float) and not isinstance(quantity, Real))
                or not isfinite(price) or not isfinite(quantity) or price < 0 or quantity < 0):
            raise BookProjectionError('invalid level value')
        if price == 0 and quantity == 0:
            padding = True
            continue
        if padding or price <= 0 or quantity <= 0:
            raise BookProjectionError('inconsistent or noncontiguous levels')
        if previous_price is not None and (side == 'bids' and previous_price <= price
                                           or side == 'asks' and previous_price >= price):
            raise BookProjectionError('Book level order required')
        previous_price = price
        result.append({'level': index, 'price': price, 'quantity': quantity})
    return result


def project_book(event, *, units_verified: bool, book_source_time_ns: int | None,
                 book_sdk_received_time_ns: int | None, quality_scope=EVIDENCE_QUALITY):
    if quality_scope not in (EVIDENCE_QUALITY, GENERATION_ONLY):
        raise BookProjectionError('unknown public Book quality contract')
    if (type(event) is not dict and not isinstance(event, Mapping)) or not isinstance(units_verified, bool):
        raise BookProjectionError('invalid source event or unit evidence')
    if book_source_time_ns is not None and not _positive_int(book_source_time_ns):
        raise BookProjectionError('invalid retained Book source time')
    if book_sdk_received_time_ns is not None and not _positive_int(book_sdk_received_time_ns):
        raise BookProjectionError('invalid retained Book receipt time')
    if any(not _positive_int(event.get(key)) for key in
           ('source_generation', 'book_sequence', 'event_time_ns', 'received_at_utc_ns')):
        raise BookProjectionError('missing source identity or actual trigger time')
    if not all(isinstance(event.get(key), str) and event[key] for key in ('symbol', 'source_session_id')):
        raise BookProjectionError('missing symbol or source epoch')
    if event.get('quality') not in {'COMPLETE', 'PARTIAL'}:
        raise BookProjectionError('invalid upstream quality')
    reasons = event.get('quality_reasons')
    if not isinstance(reasons, (tuple, list)) or any(not isinstance(item, str) for item in reasons):
        raise BookProjectionError('invalid quality reasons')
    reasons = set(reasons)
    if not units_verified:
        reasons.add('UNIT_UNVERIFIED')
    if book_source_time_ns is None:
        reasons.add('BOOK_SOURCE_TIME_UNVERIFIED')
    if book_sdk_received_time_ns is None:
        reasons.add('BOOK_RECEIPT_TIME_UNVERIFIED')
    result = {
        'symbol': event['symbol'], 'source_session_id': event['source_session_id'],
        'source_generation': event['source_generation'], 'book_sequence': event['book_sequence'],
        'source_time_ns': book_source_time_ns,
        'trigger_source_time_ns': event['event_time_ns'],
        'sdk_received_time_ns': book_sdk_received_time_ns,
        'trigger_sdk_received_time_ns': event['received_at_utc_ns'],
        'quality': 'COMPLETE' if event['quality'] == 'COMPLETE' and not reasons else 'PARTIAL',
        'quality_reasons': sorted(reasons),
        'bids': _levels(event.get('bids'), side='bids' if quality_scope == GENERATION_ONLY else None),
        'asks': _levels(event.get('asks'), side='asks' if quality_scope == GENERATION_ONLY else None),
    }
    if quality_scope == GENERATION_ONLY:
        result['diagnostic_reasons'] = result['quality_reasons']
        result.update(quality='COMPLETE', quality_reasons=[], quality_scope=GENERATION_ONLY)
    return result


def validate_generated_book(value):
    """Cold/offline structural check, not an independent numerical reference."""
    if not isinstance(value, Mapping):
        raise BookProjectionError('Book object required')
    if any(not _positive_int(value.get(key)) for key in (
            'source_generation', 'book_sequence', 'trigger_source_time_ns', 'trigger_sdk_received_time_ns')):
        raise BookProjectionError('Book identity and actual trigger times required')
    if not all(isinstance(value.get(key), str) and value[key] for key in ('symbol', 'source_session_id')):
        raise BookProjectionError('Book symbol and session required')
    for key in ('source_time_ns', 'sdk_received_time_ns'):
        if key not in value or value[key] is not None and not _positive_int(value[key]):
            raise BookProjectionError('actual state times or explicit null required')
    for side in ('bids', 'asks'):
        levels = _levels(value.get(side), side=side)
        if len(levels) != len(value[side]):
            raise BookProjectionError('public Book must omit padding')
