"""Contract tests for bounded, source-local ingress latency counters."""

import pytest

from realtime.providers.qmt import real_binding


def _new_counters():
    counters_type = getattr(real_binding, "_SourceStageLatencyCounters", None)
    assert counters_type is not None, "source-stage counters are not implemented"
    return counters_type()


@pytest.mark.parametrize(
    ("duration_ns", "over_1ms"),
    ((999_999, 0), (1_000_000, 0), (1_000_001, 1)),
)
def test_source_stage_latency_uses_exact_one_millisecond_boundary(
    duration_ns: int,
    over_1ms: int,
) -> None:
    counters = _new_counters()

    counters.observe("callback_enqueue", duration_ns)

    snapshot = counters.snapshot()
    assert snapshot["callback_enqueue_latency_samples_total"] == 1
    assert snapshot["callback_enqueue_latency_over_500us_total"] == 1
    assert snapshot["callback_enqueue_latency_over_1ms_total"] == over_1ms
    assert snapshot["callback_enqueue_latency_over_2ms_total"] == 0
    assert snapshot["callback_enqueue_latency_max_ns"] == duration_ns


def test_source_stage_latency_has_only_fixed_bounded_stage_names() -> None:
    counters = _new_counters()
    expected_stages = ("callback_enqueue", "queue_wait", "source_prepare")

    for stage in expected_stages:
        counters.observe(stage, 250_000)

    snapshot = counters.snapshot()
    assert len(snapshot) == len(expected_stages) * 5
    assert set(snapshot) == {
        f"{stage}_latency_{suffix}"
        for stage in expected_stages
        for suffix in (
            "samples_total",
            "over_500us_total",
            "over_1ms_total",
            "over_2ms_total",
            "max_ns",
        )
    }
    with pytest.raises(ValueError, match="unsupported source latency stage"):
        counters.observe("symbol=unbounded", 1)


def test_source_stage_latency_rejects_negative_duration() -> None:
    counters = _new_counters()

    with pytest.raises(ValueError, match="duration_ns must be non-negative"):
        counters.observe("queue_wait", -1)
