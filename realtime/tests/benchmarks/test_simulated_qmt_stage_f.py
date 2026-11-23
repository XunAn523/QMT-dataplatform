from __future__ import annotations

from realtime.tests.qmt_simulator.acceptance import run_simulated_qmt_ingress_capacity


def test_simulated_sdk_capacity_preserves_every_sequence_without_overflow() -> None:
    report = run_simulated_qmt_ingress_capacity(records=10_000, batch_size=25)
    assert report["passed"], report
    assert report["published"] == 10_000
    assert report["sequence_errors"] == 0
    assert report["callback_overflow_total"] == 0
    assert report["active_subscription_count"] == 4
