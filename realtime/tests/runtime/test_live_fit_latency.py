from __future__ import annotations

from realtime.benchmarks import run_live_fit_latency
from realtime.benchmarks.live_fit_latency import INTERNAL_FIT_P99_LIMIT_NS, WORKER_STAGE_MAX_LIMIT_NS
import pytest


def test_internal_live_fit_latency_excludes_public_websocket() -> None:
    result = run_live_fit_latency(samples=100, warmup=10, symbols=25)
    _assert_live_fit_result(result)


def _assert_live_fit_result(result) -> None:
    assert result["pass"], result
    assert not result["sdk_invoked"]
    assert not result["public_websocket_included"]
    assert result["symbols"] == 25
    assert result["strict_worker_processing"]["samples"] == 100
    assert result["strict_worker_processing"]["ge_1ms"] == 0
    assert result["strict_worker_processing"]["pass"]
    assert result["measured_callbacks_per_second"] > 0
    assert result["callback_to_raw_enqueued"]["samples"] == 100
    assert result["gc_policy"] == {
        "automatic_cyclic_gc_disabled": True,
        "generation_0_collections_during_measurement": 0,
        "generation_1_collections_during_measurement": 0,
        "generation_2_collections_during_measurement": 0,
        "uncollectable_during_measurement": 0,
    }
    assert result["callback_to_raw_enqueued"]["max_ns"] <= 2_000_000
    assert result["callback_raw_zmq_normalize_fit_l2_zmq"]["p99_ns"] <= INTERNAL_FIT_P99_LIMIT_NS
    assert result["callback_raw_zmq_normalize_fit_l2_zmq"]["p999_ns"] <= 1_000_000
    assert result["callback_raw_zmq_normalize_fit_l2_zmq"]["max_ns"] <= 2_000_000
    assert result["worker_stage_latency"]["total_ns"]["max_ns"] < WORKER_STAGE_MAX_LIMIT_NS
    for summary in (
        result["callback_to_raw_enqueued"],
        result["callback_raw_zmq_normalize_fit_l2_zmq"],
        *result["worker_stage_latency"].values(),
    ):
        assert (
            summary["p50_ns"]
            <= summary["p95_ns"]
            <= summary["p99_ns"]
            <= summary["p999_ns"]
            <= summary["max_ns"]
        )
    assert list(result["internal_timeline"]) == [
        "callback_received",
        "raw_enqueued",
        "raw_worker_visible",
        "fit_completed",
        "fit_send_enqueued",
        "consumer_observed",
    ]
    assert result["integrity"] == {
        "outputs": 100,
        "sequence_errors": 0,
        "worker_errors": [],
    }
    assert set(result["worker_stage_latency"]) == {
        "raw_queue_wait_ns",
        "raw_decode_ns",
        "normalize_ns",
        "fit_ns",
        "output_publish_ns",
        "total_ns",
    }


def _contract_fixture():
    # Synthetic assertion fixture only, never timing/acceptance evidence.
    summary = dict(samples=100, p50_ns=1, p95_ns=2, p99_ns=3, p999_ns=4, max_ns=5)
    stages = {name: dict(summary) for name in
              ('raw_queue_wait_ns', 'raw_decode_ns', 'normalize_ns', 'fit_ns', 'output_publish_ns', 'total_ns')}
    return {
        'pass': True, 'sdk_invoked': False, 'public_websocket_included': False, 'symbols': 25,
        'strict_worker_processing': {'samples': 100, 'ge_1ms': 0, 'pass': True},
        'measured_callbacks_per_second': 1,
        'callback_to_raw_enqueued': dict(summary),
        'callback_raw_zmq_normalize_fit_l2_zmq': dict(summary, p99_ns=600_000, p999_ns=800_000, max_ns=800_000),
        'worker_stage_latency': stages,
        'gc_policy': dict(automatic_cyclic_gc_disabled=True, generation_0_collections_during_measurement=0,
                          generation_1_collections_during_measurement=0, generation_2_collections_during_measurement=0,
                          uncollectable_during_measurement=0),
        'internal_timeline': dict.fromkeys(('callback_received', 'raw_enqueued', 'raw_worker_visible',
                                          'fit_completed', 'fit_send_enqueued', 'consumer_observed')),
        'integrity': dict(outputs=100, sequence_errors=0, worker_errors=[]),
    }


def test_live_fit_assertion_accepts_existing_one_ms_p99_contract_not_stale_half_ms():
    _assert_live_fit_result(_contract_fixture())


def test_live_fit_assertion_rejects_equal_one_ms_worker_even_with_zero_violation_claim():
    result = _contract_fixture()
    result['callback_raw_zmq_normalize_fit_l2_zmq'].update(p99_ns=3, p999_ns=4, max_ns=5)
    result['worker_stage_latency']['total_ns'].update(p999_ns=1_000_000, max_ns=1_000_000)
    with pytest.raises(AssertionError):
        _assert_live_fit_result(result)


def test_live_fit_assertion_rejects_p99_above_existing_one_ms_contract():
    result = _contract_fixture()
    result['callback_raw_zmq_normalize_fit_l2_zmq'].update(
        p99_ns=1_000_001, p999_ns=1_000_001, max_ns=1_000_001)
    with pytest.raises(AssertionError):
        _assert_live_fit_result(result)
