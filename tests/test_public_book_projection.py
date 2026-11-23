from copy import deepcopy

import pytest

from realtime.streaming.public_book_projection import BookProjectionError, project_book


def raw():
    return {'source_id': 'qmt', 'source_session_id': 'epoch', 'source_generation': 1,
            'symbol': '600900.SH', 'exchange': 'SH', 'book_sequence': 3,
            'event_time_ns': 1793238000000000000, 'received_at_utc_ns': 1793238000000000999,
            'quality': 'COMPLETE', 'quality_reasons': [], 'calibrated_by_quote': True,
            'bids': [{'level': 1, 'price': 10.0, 'quantity': 123},
                     {'level': 2, 'price': 0.0, 'quantity': 0.0}],
            'asks': [{'level': 1, 'price': 10.1, 'quantity': 456},
                     {'level': 2, 'price': 0.0, 'quantity': 0.0}]}


def test_padded_levels_are_removed_without_quantity_conversion():
    event = raw(); before = deepcopy(event)
    result = project_book(event, units_verified=True, book_source_time_ns=event['event_time_ns'], book_sdk_received_time_ns=event['received_at_utc_ns'])
    assert result['quality'] == 'COMPLETE'
    assert result['bids'] == [{'level': 1, 'price': 10.0, 'quantity': 123}]
    assert result['asks'] == [{'level': 1, 'price': 10.1, 'quantity': 456}]
    assert result['source_time_ns'] == 1793238000000000000
    assert result['sdk_received_time_ns'] == 1793238000000000999
    assert event == before


def test_units_or_upstream_gaps_never_become_complete():
    event = raw()
    result = project_book(event, units_verified=False, book_source_time_ns=event['event_time_ns'], book_sdk_received_time_ns=event['received_at_utc_ns'])
    assert result['quality'] == 'PARTIAL' and 'UNIT_UNVERIFIED' in result['quality_reasons']
    event.update(quality='PARTIAL', quality_reasons=['input_sequence_gap'])
    assert project_book(event, units_verified=True, book_source_time_ns=event['event_time_ns'], book_sdk_received_time_ns=event['received_at_utc_ns'])['quality'] == 'PARTIAL'


def test_trigger_time_is_not_guessed_to_be_retained_book_time():
    result = project_book(raw(), units_verified=True, book_source_time_ns=None, book_sdk_received_time_ns=None)
    assert result['source_time_ns'] is None and result['quality'] == 'PARTIAL'
    assert 'BOOK_SOURCE_TIME_UNVERIFIED' in result['quality_reasons']


def test_book_receipt_time_is_not_confused_with_trigger_receipt_time():
    event = raw()
    retained_receipt = event['received_at_utc_ns'] - 1_000_000
    result = project_book(event, units_verified=True, book_source_time_ns=event['event_time_ns'],
                          book_sdk_received_time_ns=retained_receipt)
    assert result['sdk_received_time_ns'] == retained_receipt
    assert result['trigger_sdk_received_time_ns'] == event['received_at_utc_ns']


@pytest.mark.parametrize('change', [
    {'bids': [{'level': 1, 'price': 0, 'quantity': 4}]},
    {'asks': [{'level': 1, 'price': float('nan'), 'quantity': 1}]},
    {'received_at_utc_ns': 0}, {'event_time_ns': 0}, {'book_sequence': 0},
])
def test_malformed_book_is_not_silently_relabelled_as_valid(change):
    event = raw(); event.update(change)
    with pytest.raises(BookProjectionError):
        project_book(event, units_verified=True, book_source_time_ns=1793238000000000000, book_sdk_received_time_ns=1793238000000000999)
