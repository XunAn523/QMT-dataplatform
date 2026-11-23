from __future__ import annotations

from realtime.benchmarks.fault_injection import run_fault_injection_acceptance
from realtime.benchmarks.long_run_acceptance import run_long_run_acceptance


def test_fault_matrix_executes_every_injection_without_placeholders() -> None:
    report = run_fault_injection_acceptance(
        {
            "faults": {
                "slow_consumer_isolated": True,
                "slow_persistence_delay_seconds": 0.002,
                "one_l2_replica_stopped": True,
            }
        }
    )
    assert all(item["passed"] for item in report.values())
    assert all(isinstance(item, dict) for item in report.values())
    assert report["transport_gap_resync"]["quality_state"] == "GAP"
    assert report["owner_lease_loss"]["publication_permitted"] is False


def test_accelerated_long_run_records_time_series_but_not_wall_clock_pass() -> None:
    report = run_long_run_acceptance(
        planned_peak_pairs=16,
        capacity_multiplier=2,
        latency_samples=16,
    )
    assert report["code_acceptance_passed"] is True
    assert report["step8_eligible"] is False
    assert len(report["resources"]["time_series"]) >= 2
    assert report["resources"]["plateau"]["passed"] is False
    assert all(item["passed"] for item in report["fault_matrix"].values())
    compatibility = report["retained_realtime_compatibility"]
    assert compatibility["passed"] is True
    assert compatibility["sdk_invoked"] is False
    assert compatibility["public_ws_paths"] == ["/ws/raw", "/ws/l2-book", "/ws/bars"]
    assert compatibility["feeds"] == [
        "l1_tick",
        "l2_quote",
        "l2_order",
        "l2_transaction",
    ]
    assert compatibility["bar_periods"] == ["1m", "5m", "15m", "30m", "60m"]
    assert compatibility["l2_reconnect_is_live_only"] is True
    assert compatibility["bar_reconnect_snapshot_restored"] is True
