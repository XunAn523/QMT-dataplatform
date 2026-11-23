from dataclasses import replace
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path

import pytest

from realtime.intraday_quote_bars.qmt_l1_projection import L1ProjectionError, project_l1_snapshot
from realtime.streaming.contracts import FeedKind
from realtime.tests.runtime.test_live_stages import fact


def source_fact(vendor=None, **changes):
    document = {'feed_kind': 'l1_tick', 'event_time_ns': 1793168393551000000,
                'derived_policy': 'raw_only',
                'vendor_payload': vendor if vendor is not None else
                {'time': 1793168393551, 'lastPrice': 29.37,
                 'volume': 1161375, 'pvolume': 116137453, 'amount': 3410962900.0}}
    return replace(fact(), feed_kind=FeedKind.L1_TICK,
                   raw_payload=json.dumps(document).encode(), **changes)


def test_projects_documented_l1_fields_without_inventing_units():
    raw = source_fact(received_at_utc_ns=1793168393551986000)
    result = project_l1_snapshot(raw)
    assert result.fact.symbol == raw.symbol
    assert result.fact.event_time_ns == 1793168393551000000
    assert result.received_at_utc_ns == raw.received_at_utc_ns
    assert result.fact.price == Decimal('29.37')
    assert result.fact.cumulative_volume == Decimal('1161375')
    assert result.fact.cumulative_amount == Decimal('3410962900.0')
    assert result.unit_contract == 'UNVERIFIED'


@pytest.mark.parametrize('vendor', [
    {'time': 1793168393551, 'lastPrice': True, 'volume': 10, 'amount': 100},
    {'time': 1793168393551, 'lastPrice': 10, 'volume': -1, 'amount': 100},
    {'time': 1793168393551, 'lastPrice': 10, 'amount': 100},
    {'time': 1793168393551, 'lastPrice': 0, 'volume': 10, 'amount': 100},
])
def test_invalid_or_missing_values_are_not_coerced(vendor):
    with pytest.raises(L1ProjectionError):
        project_l1_snapshot(source_fact(vendor))


def test_not_l1_or_unknown_source_time_is_rejected():
    with pytest.raises(L1ProjectionError):
        project_l1_snapshot(fact())
    raw = source_fact()
    document = json.loads(raw.raw_payload)
    document['event_time_ns'] = None
    with pytest.raises(L1ProjectionError):
        project_l1_snapshot(replace(raw, raw_payload=json.dumps(document).encode()))


def test_zero_sdk_receive_time_remains_unknown():
    result = project_l1_snapshot(source_fact(received_at_utc_ns=0))
    assert result.received_at_utc_ns is None


def test_source_time_mismatch_does_not_get_coerced():
    raw = source_fact()
    document = json.loads(raw.raw_payload)
    document['vendor_payload']['time'] += 1
    with pytest.raises(L1ProjectionError, match='time'):
        project_l1_snapshot(replace(raw, raw_payload=json.dumps(document).encode()))


def test_duplicate_vendor_field_is_rejected():
    raw = source_fact()
    payload = raw.raw_payload.replace(b'"lastPrice": 29.37', b'"lastPrice": 29.37, "lastPrice": 99')
    assert payload != raw.raw_payload
    with pytest.raises(L1ProjectionError, match='duplicate'):
        project_l1_snapshot(replace(raw, raw_payload=payload))


def test_recorded_l1_payload_can_be_projected_without_unit_claims():
    # Extracted losslessly from the documented 2026-10-28 raw capture frame;
    # header/session here are synthetic, so this does not reproduce the run.
    path = Path(__file__).parents[1] / 'fixtures' / 'qmt_l1_20261028_600900_snapshot.json'
    payload = path.read_bytes()
    assert sha256(payload).hexdigest() == '06ed3d8b356a73acaa6e5cd1632c46f7996fbbc26194be31f042feea49e8af53'
    raw = replace(fact(), feed_kind=FeedKind.L1_TICK, symbol='600900.SH',
                  feed_sequence=29695, raw_payload=payload)
    projected = project_l1_snapshot(raw)
    assert projected.fact.cumulative_volume == Decimal('1161375')
    assert projected.fact.cumulative_amount == Decimal('3410962900.0')
    assert projected.unit_contract == 'UNVERIFIED'
