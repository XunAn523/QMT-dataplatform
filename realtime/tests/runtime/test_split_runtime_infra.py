from datetime import datetime
from threading import Event
import time
from zoneinfo import ZoneInfo

import pytest

from realtime.split_runtime.infra import AsyncLatestIO, ProcessOwner, SessionState
from realtime.split_runtime.protocol import RawLatest, labels, timestamp
from realtime.tests.runtime.test_l1_snapshot_projection import source_fact


def test_owner_excludes_second_process_and_state_survives_restart(tmp_path):
    root = tmp_path / 'realtime-split'
    owner = ProcessOwner(root, 'l1')
    with pytest.raises(OSError):
        ProcessOwner(root, 'l1')
    state = SessionState(owner, '2026-11-02')
    assert state.reserve(symbol='600900.SH', label=1)
    state.enqueue('minute', {'revision': 1})
    state.close()
    owner.close()
    owner = ProcessOwner(root, 'l1')
    state = SessionState(owner, '2026-11-02')
    assert not state.reserve(symbol='600900.SH', label=1)
    token = state.pending()[0][2]
    state.enqueue('minute', {'revision': 2})
    state.acknowledge('minute', token)
    assert state.pending()[0][1]['revision'] == 2
    state.close()
    owner.close()


def test_async_latest_io_does_not_erase_newer_inflight_value():
    entered, release = Event(), Event()
    seen = []
    def operation(key, value):
        if not seen:
            entered.set()
            assert release.wait(2)
        seen.append(value)
        return 'CONFIRMED'
    io = AsyncLatestIO(operation, max_items=2, max_bytes=1000)
    assert io.offer('book', {'v': 1})
    assert entered.wait(2)
    assert io.offer('book', {'v': 2})
    release.set()
    deadline = time.monotonic() + 2
    while len(seen) < 2 and time.monotonic() < deadline:
        time.sleep(.001)
    io.close()
    assert seen == [{'v': 1}, {'v': 2}]


def test_raw_latest_l1_null_freshness_and_source_time_selection():
    raw = source_fact(received_at_utc_ns=1793168393551986000)
    pool = RawLatest((raw.symbol,))
    value = pool.accept(raw)
    assert value['stale'] is None and value['price_fresh'] is None
    assert value['sdk_received_time_ns'] == raw.received_at_utc_ns
    assert pool.accept(raw) is None


def test_minute_labels_have_auction_and_inclusive_close():
    day = '2026-11-02'
    values = labels(day)
    assert len(values) == 241
    assert values[0] == timestamp(day, 9, 30)
    assert values[120] == timestamp(day, 11, 30)
    assert values[121] == timestamp(day, 13, 1)
    assert values[-1] == timestamp(day, 15)
