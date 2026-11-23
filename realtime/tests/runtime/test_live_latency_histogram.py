from __future__ import annotations

import pytest

from realtime.runtime.live_stages import _LatencyHistogram


def test_latency_histogram_reports_refined_fixed_percentiles() -> None:
    histogram = _LatencyHistogram()
    for value in range(1_000, 1_001_000, 1_000):
        histogram.observe(value)

    assert histogram.summary() == {
        "p50_ns": 500_000,
        "p95_ns": 1_000_000,
        "p99_ns": 1_000_000,
        "p999_ns": 1_000_000,
        "max_ns": 1_000_000,
        "samples_total": 1_000,
        "histogram_version": 2,
    }


def test_latency_histogram_is_empty_without_inventing_samples() -> None:
    assert _LatencyHistogram().summary() == {
        "p50_ns": 0,
        "p95_ns": 0,
        "p99_ns": 0,
        "p999_ns": 0,
        "max_ns": 0,
        "samples_total": 0,
        "histogram_version": 2,
    }


def test_latency_histogram_rejects_invalid_values_and_percentiles() -> None:
    histogram = _LatencyHistogram()
    with pytest.raises(ValueError, match="non-negative"):
        histogram.observe(-1)
    with pytest.raises(ValueError, match="percentile"):
        histogram.percentile_upper_bound(0)
    with pytest.raises(ValueError, match="percentile"):
        histogram.percentile_upper_bound(101)
