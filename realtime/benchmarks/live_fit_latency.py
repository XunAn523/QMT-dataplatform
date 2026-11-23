"""Measure QMT internal fitting latency without any public WebSocket work."""

from __future__ import annotations

import json
from array import array
from math import ceil
from threading import Event, Thread
from time import perf_counter, perf_counter_ns, sleep
from typing import Mapping, Sequence
from uuid import uuid4

import zmq

from realtime.providers import ProviderCallback, QmtCallbackAdapter
from realtime.runtime.live_stages import (
    L2LiveWorker,
    QmtSourceLivePublisher,
    _decode_public_live_message,
)
from realtime.runtime.hot_path_gc import HotPathGcGuard
from realtime.runtime.zmq_live_bus import ZmqLivePublisher, ZmqLiveSubscriber
from realtime.streaming import FeedKind, L2Update, PriceLevel, RawInput
from realtime.streaming.l2_fit import L2Fitter


INTERNAL_FIT_P99_LIMIT_NS = 1_000_000
INTERNAL_FIT_P999_LIMIT_NS = 1_000_000
INTERNAL_FIT_MAX_LIMIT_NS = 2_000_000
CALLBACK_TO_RAW_MAX_LIMIT_NS = 2_000_000
WORKER_STAGE_MAX_LIMIT_NS = 1_000_000


def _summary(samples: Sequence[int]) -> dict[str, int]:
    ordered = sorted(samples)

    def percentile(value: float) -> int:
        return ordered[max(0, ceil(len(ordered) * value) - 1)]

    return {
        "samples": len(ordered),
        "p50_ns": percentile(0.50),
        "p95_ns": percentile(0.95),
        "p99_ns": percentile(0.99),
        "p999_ns": percentile(0.999),
        "max_ns": ordered[-1],
    }


def _symbol(index: int) -> str:
    return f"{index + 1:06d}.SH"


def _raw(sequence: int, *, symbol: str, feed_sequence: int) -> RawInput:
    return RawInput(
        source_id="qmt",
        source_session_id="internal-fit-session",
        source_generation=1,
        source_sequence=sequence,
        feed_sequence=feed_sequence,
        feed_kind=FeedKind.L2_QUOTE,
        symbol=symbol,
        exchange="SH",
        received_at_utc_ns=sequence,
        payload_encoding="qmt-json-lossless",
        raw_payload=b"fixture",
        source_sdk_release="ws-source-replacement",
        source_field_schema_revision="qmt-callback-envelope-v1",
        l2_update=L2Update(
            operation="snapshot",
            event_time_ns=sequence,
            bids=(PriceLevel(10.0, 100.0), PriceLevel(9.99, 80.0)),
            asks=(PriceLevel(10.01, 120.0), PriceLevel(10.02, 90.0)),
        ),
    )


def _callback(
    session_id: str, sequence: int, *, symbol: str, feed_sequence: int
) -> ProviderCallback:
    payload = json.dumps(
        {
            "feed_kind": "l2_quote",
            "operation": "snapshot",
            "event_time_ns": sequence,
            "bids": [
                {"price": 10.0, "quantity": 100.0},
                {"price": 9.99, "quantity": 80.0},
            ],
            "asks": [
                {"price": 10.01, "quantity": 120.0},
                {"price": 10.02, "quantity": 90.0},
            ],
        },
        separators=(",", ":"),
    ).encode()
    return ProviderCallback(
        source_session_id=session_id,
        source_sequence=sequence,
        feed_sequence=feed_sequence,
        feed_kind=FeedKind.L2_QUOTE,
        symbol=symbol,
        exchange="SH",
        received_at_utc_ns=sequence,
        payload_encoding="qmt-json-lossless",
        raw_payload=payload,
        source_callback_type="internal_fit_latency",
        metadata={"received_at_mono_ns": perf_counter_ns()},
    )


def _measure_pure_fitter(*, samples: int, warmup: int, symbols: int) -> dict[str, int]:
    # Match the production hot worker: durable checkpoints are written by the
    # independent cold checkpoint role, never by the fitting thread.
    fitter = L2Fitter(max_depth=10, checkpoint_writes_enabled=False)
    measured: list[int] = []
    for sequence in range(1, warmup + samples + 1):
        symbol_index = (sequence - 1) % symbols
        feed_sequence = (sequence - 1) // symbols + 1
        raw = _raw(
            sequence,
            symbol=_symbol(symbol_index),
            feed_sequence=feed_sequence,
        )
        started = perf_counter_ns()
        fitted = fitter.apply(raw)
        elapsed = perf_counter_ns() - started
        if fitted is None or fitted["input_sequence"] != sequence:
            raise AssertionError("pure fitter lost input sequence")
        if sequence > warmup:
            measured.append(elapsed)
    return _summary(measured)


def run_live_fit_latency(
    *, samples: int = 2_000, warmup: int = 100, symbols: int = 1
) -> dict[str, object]:
    """Measure pure fit and callback-to-derived-live-output, excluding public WS."""
    if samples <= 0 or samples > 100_000:
        raise ValueError("samples must be within 1..100000")
    if warmup < 0 or warmup > 10_000:
        raise ValueError("warmup must be within 0..10000")
    if symbols <= 0 or symbols > 10_000 or symbols > samples:
        raise ValueError("symbols must be within 1..10000 and not exceed samples")

    pure = _measure_pure_fitter(samples=samples, warmup=warmup, symbols=symbols)

    context = zmq.Context()
    identity = uuid4().hex
    raw_endpoint = f"inproc://internal-fit-raw-{identity}"
    l2_endpoint = f"inproc://internal-fit-output-{identity}"
    high_watermark = max(4_096, samples + warmup + 32)
    raw_publisher = ZmqLivePublisher(
        raw_endpoint, high_watermark=high_watermark, context=context
    )
    raw_subscriber = ZmqLiveSubscriber(
        (raw_endpoint,),
        topics=("raw.qmt.",),
        high_watermark=high_watermark,
        context=context,
    )
    l2_publisher = ZmqLivePublisher(
        l2_endpoint, high_watermark=high_watermark, context=context
    )
    l2_subscriber = ZmqLiveSubscriber(
        (l2_endpoint,),
        topics=("public.l2",),
        high_watermark=high_watermark,
        context=context,
    )
    stage_names = (
        "raw_queue_wait_ns",
        "raw_decode_ns",
        "normalize_ns",
        "fit_ns",
        "output_publish_ns",
        "total_ns",
    )
    stage_samples = {name: array("Q") for name in stage_names}
    fit_send_completed = array("Q")

    def observe_stage(sample: Mapping[str, int]) -> None:
        for name, values in stage_samples.items():
            values.append(sample[name])
        fit_send_completed.append(sample["fit_send_completed_mono_ns"])

    worker = L2LiveWorker(
        subscriber=raw_subscriber,
        publisher=l2_publisher,
        fitter=L2Fitter(max_depth=10, checkpoint_writes_enabled=False),
        latency_observer=observe_stage,
    )
    stop = Event()
    errors: list[str] = []

    def work() -> None:
        try:
            while not stop.is_set():
                worker.pump(max_messages=256, timeout_ms=100)
        except Exception as error:
            errors.append(type(error).__name__)
            stop.set()

    thread = Thread(target=work, name="internal-fit-benchmark", daemon=True)
    source = QmtSourceLivePublisher(raw_publisher)
    adapter = QmtCallbackAdapter(bridge=source)
    session = adapter.activate_session(
        source_session_id="internal-fit-session",
        source_generation=1,
        source_sdk_release="ws-source-replacement",
        source_field_schema_revision="qmt-callback-envelope-v1",
        activation_reason="sdk_connect",
    )
    live_samples: list[int] = []
    callback_to_ingress_samples: list[int] = []
    measured_started = 0.0
    measured_finished = 0.0
    gc_policy: dict[str, int | bool] = {}
    worker_baseline: dict[str, int] = {}
    with HotPathGcGuard() as gc_guard:
        gc_before = gc_guard.snapshot()
        thread.start()
        try:
            sleep(0.02)
            for sequence in range(1, warmup + samples + 1):
                symbol_index = (sequence - 1) % symbols
                feed_sequence = (sequence - 1) // symbols + 1
                callback = _callback(
                    session.source_session_id,
                    sequence,
                    symbol=_symbol(symbol_index),
                    feed_sequence=feed_sequence,
                )
                if sequence == warmup + 1:
                    worker_baseline = worker.latency_probe.snapshot()
                    measured_started = perf_counter()
                started = perf_counter_ns()
                adapter.emit_source_callback(callback)
                ingress_visible = perf_counter_ns()
                messages = l2_subscriber.poll(max_messages=1, timeout_ms=1_000)
                if len(messages) != 1:
                    raise AssertionError(
                        "internal fit output timed out at "
                        f"sequence {sequence}; errors={errors}"
                    )
                fact = _decode_public_live_message(messages[0])
                payload = fact.get("payload")
                if (
                    not isinstance(payload, dict)
                    or payload.get("input_sequence") != sequence
                ):
                    raise AssertionError("internal live fit lost input sequence")
                timestamp_deadline = perf_counter() + 0.1
                while (
                    len(fit_send_completed) < sequence
                    and perf_counter() < timestamp_deadline
                ):
                    sleep(0)
                if len(fit_send_completed) != sequence:
                    raise AssertionError("internal fit completion timestamp is missing")
                elapsed = fit_send_completed[-1] - started
                if sequence > warmup:
                    callback_to_ingress_samples.append(ingress_visible - started)
                    live_samples.append(elapsed)
            measured_finished = perf_counter()
        finally:
            stop.set()
            thread.join(2.0)
            l2_subscriber.close()
            l2_publisher.close()
            raw_subscriber.close()
            raw_publisher.close()
            context.term()
        gc_after = gc_guard.snapshot()
        gc_policy = {
            "automatic_cyclic_gc_disabled": (
                gc_before["gc_automatic_enabled"] == 0
                and gc_after["gc_automatic_enabled"] == 0
            ),
            "generation_0_collections_during_measurement": (
                gc_after["gc_generation_0_collections_total"]
                - gc_before["gc_generation_0_collections_total"]
            ),
            "generation_1_collections_during_measurement": (
                gc_after["gc_generation_1_collections_total"]
                - gc_before["gc_generation_1_collections_total"]
            ),
            "generation_2_collections_during_measurement": (
                gc_after["gc_generation_2_collections_total"]
                - gc_before["gc_generation_2_collections_total"]
            ),
            "uncollectable_during_measurement": (
                gc_after["gc_uncollectable_total"]
                - gc_before["gc_uncollectable_total"]
            ),
        }

    live = _summary(live_samples)
    callback_to_ingress = _summary(callback_to_ingress_samples)
    stages = {
        stage: _summary(values[warmup:]) for stage, values in stage_samples.items()
    }
    worker_final = worker.latency_probe.snapshot()
    strict_worker = {
        "contract": "worker-every-message-lt-1ms-v1",
        "measurement": "raw_decode_to_derived_publish_not_callback_or_public_ws",
        "samples": worker_final["worker_processing_samples_total"]
                   - worker_baseline["worker_processing_samples_total"],
        "ge_1ms": worker_final["worker_processing_ge_1ms_total"]
                   - worker_baseline["worker_processing_ge_1ms_total"],
        "slow_events_evicted_total": worker_final["worker_slow_evicted_total"],
        "slow_events": [event for event in worker.latency_probe.evidence()["events"]
                        if event["ordinal"] > warmup],
    }
    strict_worker["pass"] = strict_worker["samples"] == samples and strict_worker["ge_1ms"] == 0
    return {
        "benchmark": "qmt-internal-live-fit-latency",
        "sdk_invoked": False,
        "public_websocket_included": False,
        "samples": samples,
        "warmup": warmup,
        "symbols": symbols,
        "measured_callbacks_per_second": int(
            samples / max(0.000_001, measured_finished - measured_started)
        ),
        "pure_l2_fitter_apply": pure,
        "internal_timeline": {
            "callback_received": "t0: immediately before callback adapter entry",
            "raw_enqueued": "t1: source raw ZMQ publication returned",
            "raw_worker_visible": "t2: L2 worker decoded the immutable raw frame",
            "fit_completed": "t3: L2 fitter returned",
            "fit_send_enqueued": "t4: fitted ZMQ publication returned",
            "consumer_observed": "t5: benchmark subscriber received output; excluded from the fit gate",
        },
        "callback_to_raw_enqueued": callback_to_ingress,
        "callback_raw_zmq_normalize_fit_l2_zmq": live,
        "worker_stage_latency": stages,
        "strict_worker_processing": strict_worker,
        "gc_policy": gc_policy,
        "latency_limits_ns": {
            "callback_to_raw_max": CALLBACK_TO_RAW_MAX_LIMIT_NS,
            "internal_fit_p99": INTERNAL_FIT_P99_LIMIT_NS,
            "internal_fit_p999": INTERNAL_FIT_P999_LIMIT_NS,
            "internal_fit_max": INTERNAL_FIT_MAX_LIMIT_NS,
            "worker_stage_max": WORKER_STAGE_MAX_LIMIT_NS,
        },
        "integrity": {
            "outputs": len(live_samples),
            "sequence_errors": 0,
            "worker_errors": errors,
        },
        "pass": (
            len(live_samples) == samples
            and not errors
            and callback_to_ingress["max_ns"] <= CALLBACK_TO_RAW_MAX_LIMIT_NS
            and live["p99_ns"] <= INTERNAL_FIT_P99_LIMIT_NS
            and live["p999_ns"] <= INTERNAL_FIT_P999_LIMIT_NS
            and live["max_ns"] <= INTERNAL_FIT_MAX_LIMIT_NS
            and stages["total_ns"]["max_ns"] < WORKER_STAGE_MAX_LIMIT_NS
            and strict_worker["pass"]
            and gc_policy["automatic_cyclic_gc_disabled"] is True
            and all(
                gc_policy[f"generation_{generation}_collections_during_measurement"]
                == 0
                for generation in range(3)
            )
        ),
        "scope": (
            "QmtCallbackAdapter raw publication, raw binary live encoding/ZMQ, L2 worker "
            "queue wait/decode/normalization/apply and derived envelope serialization/ZMQ publish; excludes "
            "consumer receive scheduling, "
            "public WebSocket, source-WS transport, consumer, disk persistence, vendor SDK and production network; "
            "symbol cardinality is generated deterministically; automatic cyclic GC is disabled "
            "for the measured hot interval after one pre-measurement collection"
        ),
    }


__all__ = [
    "CALLBACK_TO_RAW_MAX_LIMIT_NS",
    "INTERNAL_FIT_MAX_LIMIT_NS",
    "INTERNAL_FIT_P99_LIMIT_NS",
    "INTERNAL_FIT_P999_LIMIT_NS",
    "WORKER_STAGE_MAX_LIMIT_NS",
    "run_live_fit_latency",
]
