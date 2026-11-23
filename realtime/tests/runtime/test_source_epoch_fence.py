import pytest

from realtime.runtime.source_epoch_fence import SourceEpochFence, SourceFenceError


def test_source_timeout_or_disconnect_invalidates_all_calibrations():
    fence = SourceEpochFence(symbols=('600900.SH', '000333.SZ'), timeout_ns=10)
    assert fence.calibration_valid('600900.SH', now_ns=0) is False
    fence.heartbeat(session_id='one', generation=1, sequence=1, now_ns=1)
    fence.calibrated('600900.SH', session_id='one', generation=1, now_ns=2)
    assert fence.calibration_valid('600900.SH', now_ns=3) is True
    assert fence.calibration_valid('000333.SZ', now_ns=3) is False
    assert fence.calibration_valid('600900.SH', now_ns=12) is False
    fence.heartbeat(session_id='one', generation=1, sequence=2, now_ns=13)
    assert fence.calibration_valid('600900.SH', now_ns=13) is False
    fence.calibrated('600900.SH', session_id='one', generation=1, now_ns=14)
    fence.disconnected(now_ns=15)
    assert fence.calibration_valid('600900.SH', now_ns=15) is False


def test_restart_fences_old_epoch_and_requires_new_calibration():
    fence = SourceEpochFence(symbols=('600900.SH',), timeout_ns=10)
    fence.heartbeat(session_id='one', generation=1, sequence=1, now_ns=1)
    fence.calibrated('600900.SH', session_id='one', generation=1, now_ns=2)
    fence.heartbeat(session_id='two', generation=2, sequence=1, now_ns=3)
    assert fence.calibration_valid('600900.SH', now_ns=3) is False
    with pytest.raises(SourceFenceError, match='epoch'):
        fence.calibrated('600900.SH', session_id='one', generation=1, now_ns=4)
    with pytest.raises(SourceFenceError, match='epoch'):
        fence.heartbeat(session_id='one', generation=1, sequence=2, now_ns=4)


def test_duplicate_heartbeats_do_not_extend_liveness():
    fence = SourceEpochFence(symbols=('600900.SH',), timeout_ns=10)
    fence.heartbeat(session_id='one', generation=1, sequence=1, now_ns=1)
    with pytest.raises(SourceFenceError, match='sequence'):
        fence.heartbeat(session_id='one', generation=1, sequence=1, now_ns=10)
    assert fence.transport_available(now_ns=12) is False


def test_monotonic_clock_and_bounded_symbol_list_are_enforced():
    with pytest.raises(SourceFenceError, match='symbols'):
        SourceEpochFence(symbols=('600900.SH', '600900.SH'), timeout_ns=10)
    fence = SourceEpochFence(symbols=('600900.SH',), timeout_ns=10)
    fence.heartbeat(session_id='one', generation=1, sequence=1, now_ns=10)
    with pytest.raises(SourceFenceError, match='clock'):
        fence.transport_available(now_ns=9)
    with pytest.raises(SourceFenceError, match='symbol'):
        fence.calibration_valid('000333.SZ', now_ns=11)


def test_same_generation_cannot_change_session_identity():
    fence = SourceEpochFence(symbols=('600900.SH',), timeout_ns=10)
    fence.heartbeat(session_id='one', generation=1, sequence=1, now_ns=1)
    with pytest.raises(SourceFenceError, match='epoch'):
        fence.heartbeat(session_id='other', generation=1, sequence=2, now_ns=2)


def test_only_current_live_epoch_can_forward_facts():
    fence = SourceEpochFence(symbols=('600900.SH',), timeout_ns=10)
    assert not fence.allows_epoch(session_id='one', generation=1, now_ns=0)
    fence.heartbeat(session_id='one', generation=1, sequence=1, now_ns=1)
    assert fence.allows_epoch(session_id='one', generation=1, now_ns=2)
    assert not fence.allows_epoch(session_id='other', generation=1, now_ns=2)
    assert not fence.allows_epoch(session_id='one', generation=2, now_ns=2)
    assert not fence.allows_epoch(session_id='one', generation=1, now_ns=12)
