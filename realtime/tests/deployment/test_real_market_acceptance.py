from __future__ import annotations

import pytest

from scripts.verify.accept_realtime_market_session import (
    parse_metrics,
    validate_gateway_releases,
    validate_window,
)


L2 = 'role="l2-worker",replica="s0-r0"'
SOURCE = 'role="qmt-source",replica="r0"'


def snapshot(
    *, samples: int, over_500us: int = 0, over_1ms: int = 0,
    over_2ms: int = 0, missing: int = 0, gaps: int = 0,
) -> dict[str, dict[str, float]]:
    return {
        "data_platform_realtime_role_up": {L2: 1.0, SOURCE: 1.0},
        "data_platform_realtime_input_gap_total": {L2: float(gaps)},
        "data_platform_realtime_output_would_block_total": {L2: 0.0},
        "data_platform_realtime_callback_overflow_total": {SOURCE: 0.0},
        "data_platform_realtime_callback_fit_e2e_samples_total": {L2: float(samples)},
        "data_platform_realtime_callback_fit_e2e_over_500us_total": {L2: float(over_500us)},
        "data_platform_realtime_callback_fit_e2e_over_1ms_total": {L2: float(over_1ms)},
        "data_platform_realtime_callback_fit_e2e_over_2ms_total": {L2: float(over_2ms)},
        "data_platform_realtime_callback_fit_e2e_timestamp_missing_total": {L2: float(missing)},
        "data_platform_realtime_active_subscription_count": {SOURCE: 46.0},
        # An earlier lifetime outlier must not contaminate this window's maximum.
        "data_platform_realtime_internal_fit_total_latency_max_ns": {L2: 50_000_000.0},
    }


def test_real_market_window_proves_thresholds_from_counter_deltas() -> None:
    before = snapshot(samples=10, over_500us=5, over_1ms=2)
    after = snapshot(samples=20_010, over_500us=205, over_1ms=22)
    result = validate_window(before, [after], minimum_fit_samples=20_000)
    assert result["fit_samples_delta"] == 20_000
    assert result["callback_to_fit_per_replica"][L2] == {
        "samples": 20_000,
        "over_500us": 200,
        "over_1ms": 20,
        "over_2ms": 0,
        "timestamp_missing": 0,
    }


@pytest.mark.parametrize(
    ("field", "value", "message"),
    (
        ("data_platform_realtime_input_gap_total", {L2: 1.0}, "gap"),
        ("data_platform_realtime_callback_fit_e2e_over_1ms_total", {L2: 201.0}, "P99"),
        ("data_platform_realtime_callback_fit_e2e_over_1ms_total", {L2: 21.0}, "P999"),
        ("data_platform_realtime_callback_fit_e2e_over_2ms_total", {L2: 1.0}, "maximum"),
        ("data_platform_realtime_callback_fit_e2e_timestamp_missing_total", {L2: 1.0}, "timestamp"),
    ),
)
def test_real_market_window_rejects_integrity_or_latency_regression(
    field: str, value: dict[str, float], message: str
) -> None:
    after = snapshot(samples=20_010)
    after[field] = value
    with pytest.raises(RuntimeError, match=message):
        validate_window(snapshot(samples=10), [after], minimum_fit_samples=20_000)


def test_real_market_window_rejects_counter_reset_between_polls() -> None:
    before = snapshot(samples=10)
    first = snapshot(samples=10_010, over_500us=5)
    after = snapshot(samples=20_010, over_500us=3)
    with pytest.raises(RuntimeError, match="missing or reset"):
        validate_window(before, [first, after], minimum_fit_samples=10_000)


def test_stale_previous_color_does_not_count_as_active_fit_replica() -> None:
    stale = 'role="l2-worker",replica="old-color-s0-r0"'
    before = snapshot(samples=10)
    after = snapshot(samples=20_010)
    for metrics in (before, after):
        metrics["data_platform_realtime_role_up"][stale] = 0.0
        metrics["data_platform_realtime_callback_fit_e2e_samples_total"][stale] = 100.0
    result = validate_window(before, [after], minimum_fit_samples=20_000)
    assert set(result["callback_to_fit_per_replica"]) == {L2}


def test_real_market_metric_parser_keeps_replica_identity() -> None:
    parsed = parse_metrics(
        'data_platform_realtime_callback_fit_e2e_samples_total{role="l2-worker",replica="s0-r0"} 123\n'
    )
    assert parsed["data_platform_realtime_callback_fit_e2e_samples_total"] == {L2: 123.0}


def test_formal_report_rejects_gateway_commit_mismatch() -> None:
    expected = "a" * 40
    document = {
        "status": "ready", "release_commit": expected,
        "replica": "r0", "deployment_color": "blue",
    }
    assert validate_gateway_releases({"http://127.0.0.1/healthz": document}, expected_commit=expected)
    with pytest.raises(RuntimeError, match="differs"):
        validate_gateway_releases(
            {"http://127.0.0.1/healthz": {**document, "release_commit": "b" * 40}},
            expected_commit=expected,
        )
