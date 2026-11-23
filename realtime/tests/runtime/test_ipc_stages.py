from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from realtime.runtime import DurableIpcBus, QMT_IPC_TOPICS
from realtime.runtime.ipc_stages import (
    BarIpcWorker,
    GatewayIpcWorker,
    L2IpcWorker,
    QmtSourceIpcPublisher,
    RawWalIpcWorker,
)
from realtime.runtime.derived_offset import JsonDerivedOffsetStore
from realtime.streaming import (
    FeedKind,
    JsonBarCheckpointStore,
    JsonL2CheckpointStore,
    JsonlRawWal,
    L2Update,
    PriceLevel,
    RawInput,
    SourceCapability,
    SourceCatalog,
    StreamKind,
    SubscriptionRequest,
    TradeInput,
)
from realtime.streaming.bars import BarBuilder
from realtime.streaming.hub import RealtimeHub
from realtime.streaming.l2_fit import L2Fitter


def catalog() -> SourceCatalog:
    return SourceCatalog(
        (
            SourceCapability(
                source_id="qmt",
                enabled=True,
                feeds=frozenset({FeedKind.L2_QUOTE, FeedKind.L2_TRANSACTION}),
                max_depth=10,
                bar_input_feed=FeedKind.L2_TRANSACTION,
            ),
        )
    )


def facts() -> tuple[RawInput, RawInput]:
    event_time = int(datetime(2026, 9, 11, 1, 31, tzinfo=UTC).timestamp() * 1e9)
    common = {
        "source_id": "qmt",
        "source_session_id": "session-1",
        "source_generation": 1,
        "symbol": "600000.SH",
        "exchange": "SSE",
        "payload_encoding": "json",
        "source_sdk_release": "ws-test-source",
        "source_field_schema_revision": "qmt-callback-envelope-v1",
    }
    return (
        RawInput(
            **common,
            source_sequence=1,
            feed_sequence=1,
            feed_kind=FeedKind.L2_QUOTE,
            received_at_utc_ns=event_time,
            raw_payload=b'{"snapshot":1}',
            l2_update=L2Update(
                operation="snapshot",
                event_time_ns=event_time,
                bids=(PriceLevel(10.0, 100),),
                asks=(PriceLevel(10.1, 120),),
            ),
        ),
        RawInput(
            **common,
            source_sequence=2,
            feed_sequence=1,
            feed_kind=FeedKind.L2_TRANSACTION,
            received_at_utc_ns=event_time + 1_000_000,
            raw_payload=b'{"trade":1}',
            trade=TradeInput(
                event_time_ns=event_time + 1_000_000,
                price=10.05,
                quantity=100,
            ),
        ),
    )




def test_raw_worker_retry_after_partial_fanout_is_idempotent(tmp_path: Path) -> None:
    root = tmp_path / "ipc"
    fact = facts()[0]
    with DurableIpcBus(root=root, role="qmt-source", topics=QMT_IPC_TOPICS) as bus:
        QmtSourceIpcPublisher(bus).publish(fact)
    wal = JsonlRawWal(tmp_path / "wal", records_per_segment=10)
    with DurableIpcBus(root=root, role="raw-worker", topics=QMT_IPC_TOPICS) as bus:
        message = bus.read("source-facts", max_messages=1)[0]
        stored = wal.append(fact)
        bus.publish(
            "derive-facts",
            {
                "journal_sequence": stored.journal_sequence,
                "raw_event_id": stored.event_id,
                "fact": message.payload,
            },
            idempotency_key=stored.event_id,
        )
    with DurableIpcBus(root=root, role="raw-worker", topics=QMT_IPC_TOPICS) as bus:
        result = RawWalIpcWorker(bus=bus, raw_journal=wal).pump(max_messages=1)
        assert result.consumed == 1
        snapshots = {item.topic: item for item in bus.snapshots()}
        assert snapshots["derive-facts"].pending_messages == 1
        assert snapshots["public-raw"].pending_messages == 1
