from __future__ import annotations

from realtime.benchmarks import run_live_ws_capacity_fault_acceptance


def test_live_zmq_ws_capacity_and_fault_smoke() -> None:
    result = run_live_ws_capacity_fault_acceptance(
        pairs=16, symbols=8, persistence_delay_seconds=0.002
    )
    assert result["pass"], result
    assert result["integrity"]["worker_errors"] == []
    assert result["integrity"]["accepted"] == 64
    assert result["symbols"] == 8
    assert result["source_ws_network_included_in_gate"] is False
    assert result["integrity"]["feeds_covered"] == [
        "l1_tick",
        "l2_quote",
        "l2_order",
        "l2_transaction",
    ]
    assert result["integrity"]["snapshot_and_delta_covered"]
    assert result["faults"]["one_l2_replica_stopped"]
    assert result["faults"]["slow_consumer_isolated"]
