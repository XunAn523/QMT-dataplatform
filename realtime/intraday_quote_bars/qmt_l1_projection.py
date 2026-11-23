"""Project recorded QMT L1 snapshot fields into a candidate minute input.

Observed field names are documented in the 2026-10-30 L1 plan. A field's
presence does not establish its unit, cumulative semantics or market coverage.
This adapter does not write data or alter the original raw frame.
"""
from dataclasses import dataclass
from decimal import Decimal,localcontext
import json
from hashlib import sha256

from realtime.intraday_quote_bars.snapshot_minute import MinuteError, MinuteFact, _validate_fact
from realtime.streaming.contracts import FeedKind, RawInput
from realtime.streaming.raw_journal import raw_fact_event_id
from realtime.intraday_quote_bars.qmt_l1_units import QMT_L1_PRECISE_UNITS,validate_l1_unit_contract


class L1ProjectionError(ValueError):
    """An L1 fact cannot be safely mapped into a minute input."""


@dataclass(frozen=True, slots=True)
class ProjectedL1:
    fact: MinuteFact
    received_at_utc_ns: int | None
    unit_contract: str = 'UNVERIFIED'


def _no_duplicate_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise L1ProjectionError('duplicate JSON key')
        result[key] = value
    return result


def _decimal(value):
    if type(value) is int:
        return Decimal(value)
    if isinstance(value, Decimal):
        return value
    raise L1ProjectionError('source numeric field missing or invalid')


def _reject_constant(_value):
    raise L1ProjectionError('non-finite JSON')


def project_l1_snapshot(raw: RawInput, *, unit_contract='UNVERIFIED') -> ProjectedL1:
    return _project_l1(raw, zero_counters=False,unit_contract=unit_contract)


def project_l1_auction_zero(raw: RawInput, *, unit_contract='UNVERIFIED'):
    """A zero-price callback can prove zero counters, never a Bar price."""
    return _project_l1(raw, zero_counters=True,unit_contract=unit_contract)


def _project_l1(raw: RawInput, *, zero_counters,unit_contract):
    validate_l1_unit_contract(unit_contract)
    if (not isinstance(raw, RawInput) or raw.source_id != 'qmt'
            or raw.feed_kind is not FeedKind.L1_TICK or raw.payload_encoding != 'qmt-json-lossless'):
        raise L1ProjectionError('not a supported QMT L1 fact')
    if not raw.raw_payload or len(raw.raw_payload) > 1_048_576:
        raise L1ProjectionError('source payload exceeds its bound')
    try:
        document = json.loads(raw.raw_payload, parse_float=Decimal,
                              parse_constant=_reject_constant,
                              object_pairs_hook=_no_duplicate_keys)
        if not isinstance(document, dict) or document.get('feed_kind') != 'l1_tick':
            raise L1ProjectionError('source feed envelope mismatch')
        vendor = document.get('vendor_payload')
        event_time = document.get('event_time_ns')
        if not isinstance(vendor, dict) or type(event_time) is not int or event_time <= 0:
            raise L1ProjectionError('missing or invalid source time or payload')
        vendor_time = vendor.get('time')
        if type(vendor_time) is not int or vendor_time < 0:
            raise L1ProjectionError('missing vendor time')
        # Preserve the exact time convention used by the existing QMT binding.
        expected_time = vendor_time if vendor_time >= 10**17 else vendor_time * 1_000_000
        if event_time != expected_time:
            raise L1ProjectionError('source and vendor time disagree')
        volume=_decimal(vendor.get('volume')) if unit_contract!=QMT_L1_PRECISE_UNITS else _decimal(vendor.get('pvolume'))
        if unit_contract==QMT_L1_PRECISE_UNITS:
            if not volume.is_finite() or volume<0 or volume!=volume.to_integral_value():
                raise L1ProjectionError('pvolume must be a nonnegative integer share counter')
            with localcontext() as context:
                context.prec=128
                volume=volume.scaleb(-2)
        if zero_counters:
            if volume!=0 or any(_decimal(vendor.get(name)) != 0 for name in ('lastPrice','amount')):
                raise L1ProjectionError('not a zero-price zero-counter snapshot')
            return dict(symbol=raw.symbol,generation=raw.source_generation,sequence=raw.feed_sequence,
                source_session_id=raw.source_session_id,event_time_ns=event_time,
                received_at_utc_ns=raw.received_at_utc_ns,event_id=raw_fact_event_id(raw),
                raw_sha256=sha256(raw.raw_payload).hexdigest(),cumulative_volume='0',cumulative_amount='0')
        item = MinuteFact(symbol=raw.symbol, event_id=raw_fact_event_id(raw),
                          event_time_ns=event_time, sequence=raw.feed_sequence,
                          generation=raw.source_generation, price=_decimal(vendor.get('lastPrice')),
                          cumulative_volume=volume,
                          cumulative_amount=_decimal(vendor.get('amount')))
        _validate_fact(item, raw.symbol)
    except (UnicodeDecodeError, json.JSONDecodeError, MinuteError, ArithmeticError) as exc:
        raise L1ProjectionError('invalid QMT L1 snapshot') from exc
    return ProjectedL1(item, raw.received_at_utc_ns or None,unit_contract=unit_contract)
