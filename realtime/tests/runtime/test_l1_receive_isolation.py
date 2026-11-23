"""Offline regressions for L1 receive/control starvation; no SDK or network."""
from dataclasses import replace

from realtime.intraday_quote_bars.emit_coordinator import emit_minute
from realtime.runtime.source_epoch_fence import SourceEpochFence
from realtime.tests.runtime.test_l1_minute_commit import bar


def test_serial_slow_history_can_expire_a_live_source_fence_without_epoch_change():
    # A deterministic reproduction of the old serial receive/Bar topology.
    # This demonstrates a possible mechanism, not a unique production cause.
    clock = [1_000_000_000]
    fence = SourceEpochFence(symbols=('600900.SH',), timeout_ns=3_000_000_000)
    fence.heartbeat(session_id='same-source', generation=1, sequence=7, now_ns=clock[0])
    def slow_history(**window):
        clock[0] += 4_000_000_000
        raise TimeoutError('offline slow history')
    class Gate:
        def reserve(self, **key): return True
    result = emit_minute(current=replace(bar(5, committed=False), symbol='600900.SH'),
        periods=(5,), gate=Gate(), history=slow_history, send=lambda *args: True,
        persist=lambda value: True)
    assert result.sent == ('1m',)
    assert not fence.allows_epoch(session_id='same-source', generation=1, now_ns=clock[0])
    evidence = fence.diagnostics(now_ns=clock[0], session_id='same-source', generation=1)
    assert evidence['reason'] == 'HEARTBEAT_TIMEOUT'
    assert evidence['heartbeat_age_ns'] == 4_000_000_000
    assert evidence['timeout_ns'] == 3_000_000_000
    assert evidence['source_session_id'] == 'same-source'
    # Reading evidence must not refresh a heartbeat or lift the fence.
    assert not fence.transport_available(now_ns=clock[0])


def test_fence_evidence_distinguishes_disconnect_identity_and_no_heartbeat():
    fence = SourceEpochFence(symbols=('600900.SH',), timeout_ns=3_000_000_000)
    assert fence.diagnostics(now_ns=0)['reason'] == 'NO_HEARTBEAT'
    fence.heartbeat(session_id='one', generation=1, sequence=1, now_ns=1)
    assert fence.diagnostics(now_ns=2, session_id='old', generation=1)['reason'] == 'EPOCH_MISMATCH'
    fence.disconnected(now_ns=3)
    assert fence.diagnostics(now_ns=4)['reason'] == 'DISCONNECTED'
