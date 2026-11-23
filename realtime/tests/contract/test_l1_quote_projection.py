"""Offline contract checks for the future L1-only original quote gateway."""
from copy import deepcopy

import pytest

from realtime.legacy_compat.l1_quote_projection import project_l1_quote


def project(record, **changes):
    arguments = dict(symbol="600900.SH", record=record, producer_epoch="source-42",
                     event_seq=11, sdk_callback_received_ns=1793168393551986000)
    arguments.update(changes)
    return project_l1_quote(**arguments)


def test_realistic_l1_values_source_and_sdk_times_are_kept_separate():
    record = {"time": 1793168390000, "lastPrice": 29.400000000000002,
              "volume": 1161375, "pvolume": 116137453, "amount": 3410962900.0,
              "bidPrice": [29.4, 29.39], "bidVol": [100, 0],
              "askPrice": [29.41], "askVol": [200]}
    before = deepcopy(record)
    result = project(record)
    assert result["selected_source"] == "L1" and result["last_price"] == record["lastPrice"]
    assert result["source_ts_ms"] == 1793168390000
    assert result["sdk_callback_received_ts_ns"] == "1793168393551986000"
    assert result["receipt_ts_ms"] == 1793168393551
    assert result["bids"] == [{"price": 29.4, "volume": 100}, {"price": 29.39, "volume": 0}]
    assert result["asks"] == [{"price": 29.41, "volume": 200}]
    assert all(result[key] is None for key in ("stale", "selected_source_fresh", "price_fresh", "book_fresh", "freshness_ttl_ms"))
    assert record == before


def test_missing_source_and_sdk_timestamps_remain_unknown():
    result = project({"lastPrice": 1}, sdk_callback_received_ns=None)
    assert result["source_ts_ms"] is None and result["receipt_ts_ms"] is None
    assert result["sdk_callback_received_ts_ns"] is None
    assert result["bids"] == result["asks"] == []


def test_levels_are_bounded_independent_copies_without_unit_conversion():
    record = {"bidPrice": [[1]] * 11, "bidVol": [10] * 11, "askPrice": [2], "askVol": []}
    result = project(record)
    assert len(result["bids"]) == 10 and result["asks"] == []
    result["bids"][0]["price"].append(3)
    assert record["bidPrice"][0] == [1]


@pytest.mark.parametrize("changes", [
    {"symbol": ""}, {"record": None}, {"producer_epoch": ""}, {"event_seq": -1},
    {"event_seq": True}, {"sdk_callback_received_ns": 0},
    {"sdk_callback_received_ns": True}, {"sdk_callback_received_ns": "12"},
])
def test_invalid_identity_or_unproven_receive_time_is_rejected(changes):
    arguments = dict(symbol="600900.SH", record={}, producer_epoch="source-42",
                     event_seq=11, sdk_callback_received_ns=1793168393551986000)
    arguments.update(changes)
    with pytest.raises(ValueError):
        project_l1_quote(**arguments)
