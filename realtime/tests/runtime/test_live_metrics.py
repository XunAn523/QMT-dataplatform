from __future__ import annotations

from types import SimpleNamespace

import pytest

from realtime.runtime.live_metrics import (
    LiveMetricsError,
    LiveMetricsRegistry,
    LiveMetricsReporter,
    _read_external_metrics,
)
from realtime.runtime.hot_path_gc import HotPathGcGuard
from realtime.runtime.live_stages import L2LiveWorker
from realtime.runtime.role_service import _process_metrics
from realtime.runtime.zmq_live_bus import LiveMessage


class Publisher:
    def __init__(self) -> None:
        self.messages: list[LiveMessage] = []

    def try_publish(self, topic, *, sequence, payload):
        self.messages.append(LiveMessage(topic, sequence, payload))
        return True


def test_lazy_snapshot_only_runs_when_telemetry_is_due(monkeypatch):
    import realtime.runtime.live_metrics as metrics
    now = [10.0]
    monkeypatch.setattr(metrics, "monotonic", lambda: now[0])
    calls = []
    def snapshot():
        calls.append(now[0])
        return {"consumed_total": len(calls)}
    publisher = Publisher()
    reporter = LiveMetricsReporter(publisher=publisher, role="l2-worker", replica="r0")
    assert reporter.maybe_publish(snapshot)
    for value in (10.2, 10.4, 10.6, 10.8):
        now[0] = value
        assert not reporter.maybe_publish(snapshot)
    assert len(calls) == 1
    now[0] = 11.0
    assert reporter.maybe_publish(snapshot)
    assert calls == [10.0, 11.0]


def test_reporter_is_rate_limited_and_registry_renders_low_cardinality() -> None:
    publisher = Publisher()
    reporter = LiveMetricsReporter(
        publisher=publisher,
        role="l2-worker",
        replica="s0-r0",
        interval_seconds=60,
    )
    assert reporter.maybe_publish(
        {"consumed_total": 3, "input_gap_total": 0}
    )
    assert not reporter.maybe_publish({"consumed_total": 4})
    registry = LiveMetricsRegistry()
    registry.observe(publisher.messages[0])

    rendered = registry.render_prometheus()

    assert 'data_platform_realtime_role_up{role="l2-worker",replica="s0-r0"} 1' in rendered
    assert 'data_platform_realtime_consumed_total{role="l2-worker",replica="s0-r0"} 3' in rendered


def test_registry_marks_stale_telemetry_down() -> None:
    publisher = Publisher()
    reporter = LiveMetricsReporter(
        publisher=publisher,
        role="raw-worker",
        replica="r0",
    )
    reporter.maybe_publish({"persisted_total": 1})
    now = [10.0]
    registry = LiveMetricsRegistry(
        stale_after_seconds=1.0, clock=lambda: now[0]
    )
    registry.observe(publisher.messages[0])
    now[0] = 12.0
    assert 'data_platform_realtime_role_up{role="raw-worker",replica="r0"} 0' in registry.render_prometheus()


def test_registry_rejects_unbounded_or_invalid_series() -> None:
    registry = LiveMetricsRegistry(max_series=1)
    publisher = Publisher()
    LiveMetricsReporter(
        publisher=publisher, role="raw-worker", replica="r0"
    ).maybe_publish({"persisted_total": 1})
    LiveMetricsReporter(
        publisher=publisher, role="l2-worker", replica="r0"
    ).maybe_publish({"consumed_total": 1})
    registry.observe(publisher.messages[0])
    with pytest.raises(LiveMetricsError, match="series bound"):
        registry.observe(publisher.messages[1])
    with pytest.raises(LiveMetricsError, match="counter name"):
        LiveMetricsReporter(
            publisher=publisher, role="raw-worker", replica="r0"
        ).maybe_publish({"bad-label": 1})
    with pytest.raises(LiveMetricsError, match="counter bound"):
        LiveMetricsReporter(
            publisher=publisher, role="l2-worker", replica="s0-r0"
        ).maybe_publish({f"counter_{index}": 0 for index in range(97)})


def test_full_l2_snapshot_stays_within_bounded_telemetry_envelope() -> None:
    worker = L2LiveWorker(
        subscriber=SimpleNamespace(snapshot=lambda: SimpleNamespace(gap_total=0, duplicate_total=0)),
        publisher=SimpleNamespace(snapshot=lambda: SimpleNamespace(would_block_total=0)),
        fitter=object(),
    )
    with HotPathGcGuard() as guard:
        counters = {**worker.snapshot(), **guard.snapshot(), **_process_metrics()}
    assert 64 < len(counters) <= 96
    publisher = Publisher()
    assert LiveMetricsReporter(
        publisher=publisher, role="l2-worker", replica="blue-s0-r0"
    ).maybe_publish(counters)
    registry = LiveMetricsRegistry()
    registry.observe(publisher.messages[0])
    assert 'data_platform_realtime_role_up{role="l2-worker",replica="blue-s0-r0"} 1' in registry.render_prometheus()


def test_external_monitor_metrics_are_bounded_and_prefix_restricted(tmp_path) -> None:
    path = tmp_path / "current.prom"
    path.write_text(
        "data_platform_realtime_monitor_acceptance_ready 1\n"
        'data_platform_realtime_monitor_check{check="release_uniform"} 1\n',
        encoding="ascii",
    )
    assert _read_external_metrics(path) == path.read_text(encoding="ascii")
    path.write_text("untrusted_metric 1\n", encoding="ascii")
    assert _read_external_metrics(path) == ""
    path.write_bytes(b"x" * 65_537)
    assert _read_external_metrics(path) == ""
