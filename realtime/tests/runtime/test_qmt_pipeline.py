from __future__ import annotations

import base64
import inspect
import json
from datetime import datetime
from pathlib import Path
from time import sleep
from zoneinfo import ZoneInfo

from fastapi.testclient import TestClient

from realtime.providers import QmtSdkOwner, SourceSdkClient
from realtime.runtime import (
    OrderedQmtIngress,
    QmtRunnerState,
    QmtRuntimePaths,
    build_qmt_replay_runtime,
)
from realtime.streaming import (
    FeedKind,
    RawJournalError,
    SourceCapability,
    SourceCatalog,
    StreamKind,
    SubscriptionRequest,
)


def catalog() -> SourceCatalog:
    return SourceCatalog(
        (SourceCapability("qmt", True, frozenset({FeedKind.L2_QUOTE}), 10),)
    )


def paths(root: Path) -> QmtRuntimePaths:
    return QmtRuntimePaths(
        raw_wal=root / "raw-wal",
        l2_checkpoints=root / "l2-checkpoints",
        bar_checkpoints=root / "bar-checkpoints",
        derived_offset=root / "derived-offset",
    )


def runtime(
    root: Path,
    *,
    worker_mode: str = "synchronous",
    source_catalog: SourceCatalog | None = None,
):
    return build_qmt_replay_runtime(
        catalog=source_catalog or catalog(),
        paths=paths(root),
        source_session_id="qmt-ws-session",
        source_generation=3,
        source_sdk_release="ws-source-replacement",
        source_field_schema_revision="qmt-callback-envelope-v1",
        test_source_token="source-fixture-token",
        routing_metadata={
            "trade_date": "2026-09-11",
            "market_key": "SH",
            "subscription_id": "approved-fixture-subscription",
            "subscription_config_hash": "a" * 64,
            "received_at_mono_ns": 1,
        },
        worker_mode=worker_mode,
        lane_capacity=32,
    )


def subscribe(websocket, stream: str) -> None:
    message = {
        "op": "subscribe",
        "source_id": "qmt",
        "stream": stream,
        "symbols": ["688525.SH"],
    }
    if stream == "raw":
        message["feeds"] = ["l2_quote"]
    else:
        message["depth"] = 10
    websocket.send_json(message)
    assert websocket.receive_json()["event_type"] == "control.subscribed"


def callback(
    sequence: int,
    payload: dict[str, object],
    *,
    feed_kind: str = "l2_quote",
) -> dict[str, object]:
    raw_payload = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    return {
        "op": "callback",
        "source_session_id": "qmt-ws-session",
        "source_sequence": sequence,
        "feed_sequence": int(payload.pop("fixture_feed_sequence", sequence)),
        "feed_kind": feed_kind,
        "symbol": "688525.SH",
        "exchange": "SH",
        "payload_encoding": "qmt-json-lossless",
        "raw_payload_base64": base64.b64encode(raw_payload).decode("ascii"),
        "source_callback_type": "ws_runtime_fixture",
    }


def snapshot_payload() -> dict[str, object]:
    return {
        "feed_kind": "l2_quote",
        "operation": "snapshot",
        "event_time_ns": 1,
        "bids": [{"price": 10.0, "quantity": 2}],
        "asks": [{"price": 10.1, "quantity": 3}],
        "unknown_vendor_field": "preserved",
    }


def shanghai_ns(hour: int, minute: int, second: int = 0) -> int:
    value = datetime(2026, 9, 11, hour, minute, second, tzinfo=ZoneInfo("Asia/Shanghai"))
    return int(value.timestamp()) * 1_000_000_000


def test_ws_replacement_runs_four_lane_wal_fit_and_public_ws(tmp_path: Path) -> None:
    qmt = runtime(tmp_path)
    client = TestClient(qmt.app)
    with (
        client.websocket_connect("/ws/raw") as raw_ws,
        client.websocket_connect("/ws/l2-book") as fit_ws,
        client.websocket_connect(
            "/internal/test/ws-source/qmt",
            headers={"x-test-source-token": "source-fixture-token"},
        ) as source_ws,
    ):
        subscribe(raw_ws, "raw")
        subscribe(fit_ws, "l2-book")
        source_ws.receive_json()
        message = callback(1, snapshot_payload())
        source_ws.send_json(message)
        accepted = source_ws.receive_json()
        raw_event = raw_ws.receive_json()
        fit_event = fit_ws.receive_json()

    assert accepted["normalization_status"] == "deferred"
    assert raw_event["event_type"] == "raw.frame"
    assert fit_event["event_type"] == "l2.book"
    assert fit_event["payload"]["quality_state"] == "READY"
    assert fit_event["payload"]["bids"][0] == {
        "level": 1,
        "price": 10.0,
        "quantity": 2.0,
    }
    assert qmt.ingress.snapshot().ordered_depth == 0
    assert list((tmp_path / "raw-wal").rglob("raw.wal.jsonl"))
    assert list((tmp_path / "l2-checkpoints").rglob("checkpoint.json"))
    assert qmt.derived_offset_store.offset.journal_sequence == 1
    assert base64.b64decode(raw_event["payload"]["raw_payload_base64"]) == base64.b64decode(
        message["raw_payload_base64"]
    )


def test_worker_reports_deferred_normalization_failure_after_raw(tmp_path: Path) -> None:
    qmt = runtime(tmp_path)
    client = TestClient(qmt.app)
    with (
        client.websocket_connect("/ws/raw") as raw_ws,
        client.websocket_connect(
            "/internal/test/ws-source/qmt",
            headers={"x-test-source-token": "source-fixture-token"},
        ) as source_ws,
    ):
        subscribe(raw_ws, "raw")
        source_ws.receive_json()
        message = callback(1, {"operation": "snapshot"})
        source_ws.send_json(message)
        accepted = source_ws.receive_json()
        raw = raw_ws.receive_json()
        gap = raw_ws.receive_json()

    assert accepted["normalization_status"] == "deferred"
    assert raw["event_type"] == "raw.frame"
    assert raw["payload"]["metadata"]["normalization_status"] == "failed"
    assert gap["event_type"] == "raw.gap"
    assert gap["payload"]["reason"] == "callback_decode_failure"


def test_four_lane_order_keeps_gap_before_following_mutation(tmp_path: Path) -> None:
    qmt = runtime(tmp_path)
    client = TestClient(qmt.app)
    with (
        client.websocket_connect("/ws/l2-book") as fit_ws,
        client.websocket_connect(
            "/internal/test/ws-source/qmt",
            headers={"x-test-source-token": "source-fixture-token"},
        ) as source_ws,
    ):
        subscribe(fit_ws, "l2-book")
        source_ws.receive_json()
        source_ws.send_json(callback(1, snapshot_payload()))
        source_ws.receive_json()
        assert fit_ws.receive_json()["payload"]["quality_state"] == "READY"

        mutation = {
            "feed_kind": "l2_quote",
            "operation": "upsert",
            "event_time_ns": 2,
            "side": "bid",
            "price": 9.9,
            "quantity": 4,
            "fixture_feed_sequence": 3,
        }
        source_ws.send_json(callback(2, mutation))
        source_ws.receive_json()
        gap_state = fit_ws.receive_json()
        mutation_state = fit_ws.receive_json()
    assert gap_state["event_type"] == "l2.book"
    assert gap_state["payload"]["quality_state"] == "GAP"
    assert mutation_state["event_type"] == "l2.book"
    assert mutation_state["payload"]["quality"] == "PARTIAL"
    assert mutation_state["payload"]["bids"][0] == {
        "level": 1,
        "price": 10.0,
        "quantity": 2.0,
    }


def test_real_sdk_surface_is_retained_but_runtime_test_never_invokes_it() -> None:
    assert {"connect", "subscribe", "unsubscribe", "close"} <= {
        name for name in SourceSdkClient.__dict__ if not name.startswith("_")
    }
    assert {"start", "stop"} <= {
        name for name in QmtSdkOwner.__dict__ if not name.startswith("_")
    }
    owner_source = inspect.getsource(QmtSdkOwner).lower()
    assert "connect(" in owner_source
    assert "subscribe(" in owner_source
    assert "unsubscribe(" in owner_source
    assert "close(" in owner_source
    assert all(name not in owner_source for name in ("xtquant", "xtdata", "emquant"))


def test_background_worker_is_exercised_through_ws_source_replacement(
    tmp_path: Path,
) -> None:
    qmt = runtime(tmp_path, worker_mode="background")
    qmt.runner.start()
    try:
        client = TestClient(qmt.app)
        with (
            client.websocket_connect("/ws/l2-book") as fit_ws,
            client.websocket_connect(
                "/internal/test/ws-source/qmt",
                headers={"x-test-source-token": "source-fixture-token"},
            ) as source_ws,
        ):
            subscribe(fit_ws, "l2-book")
            source_ws.receive_json()
            source_ws.send_json(callback(1, snapshot_payload()))
            accepted = source_ws.receive_json()
            fitted = fit_ws.receive_json()
        assert accepted["event_type"] == "source.callback.accepted"
        assert fitted["event_type"] == "l2.book"
        assert fitted["payload"]["quality_state"] == "READY"
    finally:
        qmt.runner.stop(drain=True)

    runner = qmt.runner.snapshot()
    worker = qmt.worker.snapshot()
    assert runner.state is QmtRunnerState.STOPPED
    assert not runner.thread_alive
    assert runner.failure_type is None
    assert worker.processed_frame_total == 1
    assert worker.processing_failure_total == 0
    assert qmt.ingress.snapshot().ordered_depth == 0


def test_qmt_ingress_source_contains_no_condition_or_deque() -> None:
    source = inspect.getsource(OrderedQmtIngress)
    assert "Condition" not in source
    assert "deque" not in source


def test_background_worker_failure_retains_ordered_head_and_reports_failure(
    tmp_path: Path,
) -> None:
    class FailingJournal:
        durable = True

        def tail(self, max_records: int):
            return ()

        def append(self, fact):
            raise RawJournalError("injected durable failure")

    qmt = runtime(tmp_path, worker_mode="background")
    qmt.service.raw_journal = FailingJournal()
    qmt.runner.start()
    client = TestClient(qmt.app)
    with client.websocket_connect(
        "/internal/test/ws-source/qmt",
        headers={"x-test-source-token": "source-fixture-token"},
    ) as source_ws:
        source_ws.receive_json()
        source_ws.send_json(callback(1, snapshot_payload()))
        assert source_ws.receive_json()["event_type"] == "source.callback.accepted"
    for _ in range(100):
        if qmt.runner.snapshot().state is QmtRunnerState.FAILED:
            break
        sleep(0.01)
    qmt.runner.stop(drain=False)

    assert qmt.runner.snapshot().state is QmtRunnerState.FAILED
    assert qmt.runner.snapshot().failure_type == "RawJournalError"
    assert qmt.worker.snapshot().processing_failure_total == 1
    assert qmt.ingress.snapshot().ordered_depth == 1


def test_restart_scan_keeps_completed_l2_idempotent_on_later_ws_redelivery(
    tmp_path: Path,
) -> None:
    failed = runtime(tmp_path)

    def fail_after_l2(*args, **kwargs):
        raise RuntimeError("injected bar stage failure")

    failed.service.bars.apply = fail_after_l2  # type: ignore[method-assign]
    client = TestClient(failed.app)
    original = callback(1, snapshot_payload())
    with client.websocket_connect(
        "/internal/test/ws-source/qmt",
        headers={"x-test-source-token": "source-fixture-token"},
    ) as source_ws:
        source_ws.receive_json()
        source_ws.send_json(original)
        rejected = source_ws.receive_json()
    assert rejected["event_type"] == "source.callback.rejected"
    assert failed.ingress.snapshot().ordered_depth == 1
    assert list((tmp_path / "l2-checkpoints").rglob("checkpoint.json"))

    restarted = runtime(tmp_path)
    assert restarted.wal_replay_fact_total == 1
    raw_events = restarted.service.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.RAW,
            symbols=("688525.SH",),
            feeds=(FeedKind.L2_QUOTE,),
        )
    )
    l2_events = restarted.service.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.L2_BOOK,
            symbols=("688525.SH",),
            depth=10,
        )
    )
    assert l2_events.next_message(0.01) is None
    restarted_client = TestClient(restarted.app)
    with restarted_client.websocket_connect(
        "/internal/test/ws-source/qmt",
        headers={"x-test-source-token": "source-fixture-token"},
    ) as source_ws:
        source_ws.receive_json()
        source_ws.send_json(original)
        accepted = source_ws.receive_json()
    assert accepted["event_type"] == "source.callback.accepted"
    assert restarted.ingress.snapshot().ordered_depth == 0
    assert raw_events.next_message(0.01) is None
    assert l2_events.next_message(0.01) is None
    wal_lines = next((tmp_path / "raw-wal").rglob("raw.wal.jsonl")).read_text(
        encoding="utf-8"
    ).splitlines()
    assert len(wal_lines) == 1


def test_restart_scan_completes_missing_bar_stage_without_source_redelivery(
    tmp_path: Path,
) -> None:
    bar_catalog = SourceCatalog(
        (
            SourceCapability(
                "qmt",
                True,
                frozenset({FeedKind.L2_TRANSACTION}),
                10,
                bar_input_feed=FeedKind.L2_TRANSACTION,
            ),
        )
    )
    failed = runtime(tmp_path, source_catalog=bar_catalog)

    def fail_bar(*args, **kwargs):
        raise RuntimeError("injected bar checkpoint stage failure")

    failed.service.bars.apply = fail_bar  # type: ignore[method-assign]
    payload = {
        "feed_kind": "l2_transaction",
        "event_time_ns": shanghai_ns(9, 31),
        "price": 10.0,
        "quantity": 2,
        "amount": 20.0,
    }
    original = callback(1, payload, feed_kind="l2_transaction")
    client = TestClient(failed.app)
    with client.websocket_connect(
        "/internal/test/ws-source/qmt",
        headers={"x-test-source-token": "source-fixture-token"},
    ) as source_ws:
        source_ws.receive_json()
        source_ws.send_json(original)
        assert source_ws.receive_json()["event_type"] == "source.callback.rejected"

    restarted = runtime(tmp_path, source_catalog=bar_catalog)
    assert restarted.wal_replay_fact_total == 1
    bars = restarted.service.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.BARS,
            symbols=("688525.SH",),
            periods=("1m", "5m"),
        )
    )
    raw_events = restarted.service.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.RAW,
            symbols=("688525.SH",),
            feeds=(FeedKind.L2_TRANSACTION,),
        )
    )
    first_bar = bars.next_message(0.01)
    second_bar = bars.next_message(0.01)
    assert first_bar is not None and second_bar is not None
    assert {first_bar["payload"]["period"], second_bar["payload"]["period"]} == {
        "1m",
        "5m",
    }
    restarted_client = TestClient(restarted.app)
    with restarted_client.websocket_connect(
        "/internal/test/ws-source/qmt",
        headers={"x-test-source-token": "source-fixture-token"},
    ) as source_ws:
        source_ws.receive_json()
        source_ws.send_json(original)
        assert source_ws.receive_json()["event_type"] == "source.callback.accepted"
    assert bars.next_message(0.01) is None
    assert raw_events.next_message(0.01) is None
    wal_lines = next((tmp_path / "raw-wal").rglob("raw.wal.jsonl")).read_text(
        encoding="utf-8"
    ).splitlines()
    assert len(wal_lines) == 1


def test_restart_scan_recovers_missing_l2_from_ws_injected_raw_bytes(
    tmp_path: Path,
) -> None:
    failed = runtime(tmp_path)

    def fail_l2(*args, **kwargs):
        raise RuntimeError("injected L2 stage failure")

    failed.service.fitter.apply = fail_l2  # type: ignore[method-assign]
    original = callback(1, snapshot_payload())
    client = TestClient(failed.app)
    with client.websocket_connect(
        "/internal/test/ws-source/qmt",
        headers={"x-test-source-token": "source-fixture-token"},
    ) as source_ws:
        source_ws.receive_json()
        source_ws.send_json(original)
        assert source_ws.receive_json()["event_type"] == "source.callback.rejected"
    assert not list((tmp_path / "l2-checkpoints").rglob("checkpoint.json"))

    restarted = runtime(tmp_path)
    assert restarted.wal_replay_fact_total == 1
    l2_events = restarted.service.subscribe(
        SubscriptionRequest(
            source_id="qmt",
            stream=StreamKind.L2_BOOK,
            symbols=("688525.SH",),
            depth=10,
        )
    )
    assert l2_events.next_message(0.01) is None
    event_type, recovered = restarted.service.fitter.current_events(
        source_id="qmt", symbols=("688525.SH",)
    )[0]
    assert event_type == "l2.book"
    assert recovered["quality_state"] == "READY"
    second_restart = runtime(tmp_path)
    assert second_restart.wal_replay_fact_total == 0
    assert second_restart.derived_offset_store.offset.journal_sequence == 1
