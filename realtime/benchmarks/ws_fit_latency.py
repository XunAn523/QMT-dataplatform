"""In-process WebSocket source replacement benchmark for the L2 fitting path."""

from __future__ import annotations

import base64
import json
from math import ceil
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from fastapi.testclient import TestClient

from realtime.runtime import QmtRuntimePaths, build_qmt_replay_runtime
from realtime.streaming import FeedKind, SourceCapability, SourceCatalog


def _summary(samples: list[int]) -> dict[str, int]:
    if not samples:
        raise ValueError("latency summary requires at least one sample")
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


def run_ws_fit_latency(*, source_id: str = "qmt", samples: int = 200) -> dict[str, object]:
    """Measure test-source WS -> raw/fitter -> public L2 WS without any SDK call."""
    if samples <= 0:
        raise ValueError("samples must be positive")
    if source_id != "qmt":
        raise ValueError("only qmt is in the current realtime implementation scope")
    end_to_end_ns: list[int] = []
    source_accept_ns: list[int] = []
    session_id = f"{source_id}-ws-latency-session"
    with TemporaryDirectory(prefix="qmt-ws-fit-latency-") as temporary:
        root = Path(temporary)
        runtime = build_qmt_replay_runtime(
            catalog=SourceCatalog(
                (
                    SourceCapability(
                        source_id=source_id,
                        enabled=True,
                        feeds=frozenset({FeedKind.L2_QUOTE}),
                        max_depth=10,
                    ),
                )
            ),
            paths=QmtRuntimePaths(
                raw_wal=root / "raw-wal",
                l2_checkpoints=root / "l2-checkpoints",
                bar_checkpoints=root / "bar-checkpoints",
                derived_offset=root / "derived-offset",
            ),
            source_session_id=session_id,
            source_generation=1,
            source_sdk_release="ws-test-source",
            source_field_schema_revision="qmt-callback-envelope-v1",
            test_source_token="ws-fit-latency-test-token",
            routing_metadata={
                "trade_date": "2026-09-11",
                "market_key": "SH",
                "subscription_id": "ws-fit-latency",
                "subscription_config_hash": "a" * 64,
                "received_at_mono_ns": 1,
            },
            worker_mode="background",
            lane_capacity=max(1_024, samples + 1),
        )
        client = TestClient(runtime.app)
        runtime.runner.start()
        try:
            with (
                client.websocket_connect("/ws/l2-book") as fit_ws,
                client.websocket_connect(
                    f"/internal/test/ws-source/{source_id}",
                    headers={"x-test-source-token": "ws-fit-latency-test-token"},
                ) as source_ws,
            ):
                fit_ws.send_json(
                    {
                        "op": "subscribe",
                        "request_id": "latency-benchmark",
                        "source_id": source_id,
                        "stream": "l2-book",
                        "symbols": ["688525.SH"],
                        "depth": 10,
                    }
                )
                subscribed = fit_ws.receive_json()
                if subscribed.get("event_type") != "control.subscribed":
                    raise AssertionError("L2 benchmark subscription was not accepted")
                ready = source_ws.receive_json()
                if ready.get("event_type") != "control.test_source_ready":
                    raise AssertionError("test source WebSocket was not accepted")

                for sequence in range(1, samples + 1):
                    raw_payload = json.dumps(
                        {
                            "feed_kind": "l2_quote",
                            "operation": "snapshot",
                            "event_time_ns": sequence,
                            "bids": [{"price": 10.0, "quantity": float(sequence)}],
                            "asks": [{"price": 10.1, "quantity": float(sequence)}],
                            "vendor_sequence": sequence,
                        },
                        separators=(",", ":"),
                    ).encode("utf-8")
                    started_ns = perf_counter_ns()
                    source_ws.send_json(
                        {
                            "op": "callback",
                            "source_session_id": session_id,
                            "source_sequence": sequence,
                            "feed_sequence": sequence,
                            "feed_kind": "l2_quote",
                            "symbol": "688525.SH",
                            "exchange": "SH",
                            "payload_encoding": f"{source_id}-json-lossless",
                            "raw_payload_base64": base64.b64encode(raw_payload).decode(
                                "ascii"
                            ),
                            "source_callback_type": "ws_latency_snapshot",
                        }
                    )
                    accepted = source_ws.receive_json()
                    fit_event = fit_ws.receive_json()
                    end_to_end_ns.append(perf_counter_ns() - started_ns)
                    if accepted.get("event_type") != "source.callback.accepted":
                        raise AssertionError(f"source callback {sequence} was rejected")
                    if accepted.get("normalization_status") != "deferred":
                        raise AssertionError(f"source callback {sequence} normalized on the hot path")
                    if fit_event.get("event_type") != "l2.book":
                        raise AssertionError(f"fit event {sequence} is not a book")
                    if fit_event["payload"].get("input_sequence") != sequence:
                        raise AssertionError(f"fit event {sequence} lost sequence integrity")
                    source_accept_ns.append(int(accepted["processing_latency_ns"]))
        finally:
            runtime.runner.stop(drain=True)

    return {
        "benchmark": "ws-test-source-background-worker-wal-to-l2-book-ws",
        "sdk_invoked": False,
        "durable_raw_wal": True,
        "source_id": source_id,
        "samples": samples,
        "worker_mode": "background",
        "source_accept_processing": _summary(source_accept_ns),
        "websocket_end_to_end": _summary(end_to_end_ns),
        "integrity": {"accepted": samples, "l2_snapshots": samples, "sequence_errors": 0},
        "scope": (
            "development TestClient with source accept limited to callback freeze/enqueue and "
            "end-to-end including background worker, QMT normalize, raw WAL fsync, L2 "
            "checkpoint, derived offset fsync, and public WS; not a real SDK or production "
            "latency claim"
        ),
    }


__all__ = ["run_ws_fit_latency"]
