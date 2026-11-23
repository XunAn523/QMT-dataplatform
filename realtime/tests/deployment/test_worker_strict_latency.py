import pytest
from scripts.verify.monitor_realtime_production import worker_processing_strict_window


def metrics(samples=100, violations=0):
    return "\n".join(
        f'data_platform_realtime_worker_processing_{name}{{role="l2-worker",replica="r{r}"}} {value}'
        for r in range(2) for name, value in
        (("samples_total", samples), ("ge_1ms_total", violations)))


def test_strict_window_fails_even_one_violation_not_hidden_by_p99():
    before = worker_processing_strict_window(metrics(100), None, identity={"pid": 1})
    after = worker_processing_strict_window(metrics(101, 1), before, identity={"pid": 1})
    assert after["status"] == "FAIL"
    assert after["reason"] == "message_at_or_above_1ms"
    assert all(x["ge_1ms"] == 1 for x in after["per_replica"].values())


@pytest.mark.parametrize("payload,identity,reason", [
    (metrics(100), {"pid": 1}, "no_new_samples"),
    (metrics(199), {"pid": 1}, "insufficient_samples"),
    (metrics(200), {"pid": 2}, "process_or_replica_changed"),
    (metrics(50), {"pid": 1}, "counter_reset_or_invalid"),
    ("", {"pid": 1}, "missing_metrics"),
])
def test_no_false_pass(payload, identity, reason):
    before = worker_processing_strict_window(metrics(100), None, identity={"pid": 1})
    after = worker_processing_strict_window(payload, before, identity=identity)
    assert after["status"] == "UNVERIFIED"
    assert after["reason"] == reason


def test_only_fresh_complete_two_replica_window_passes():
    before = worker_processing_strict_window(metrics(100, 2), None, identity={"pid": 1})
    after = worker_processing_strict_window(metrics(200, 2), before, identity={"pid": 1})
    assert after["status"] == "PASS"  # historical failures retained, not counted as new
    assert after["comparison"] == "elapsed_ns < 1000000"
    assert worker_processing_strict_window(metrics().splitlines()[0], None, identity={"pid": 1})["status"] == "UNVERIFIED"
