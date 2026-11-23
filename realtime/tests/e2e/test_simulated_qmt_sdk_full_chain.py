from __future__ import annotations

import importlib
import sys
import time
from pathlib import Path

import pytest

from realtime.providers.qmt import real_binding
from realtime.providers.qmt.sdk_owner import QmtOwnerActivation, QmtSdkOwner
from realtime.providers.sdk_client import SdkSubscription
from realtime.runtime import qmt_pipeline
from realtime.streaming import (
    FeedKind,
    SourceActivationReason,
    SourceCapability,
    SourceCatalog,
    StreamKind,
    SubscriptionRequest,
)


def _wait_until(predicate, timeout: float = 2.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate() and time.monotonic() < deadline:
        time.sleep(0.001)
    assert predicate()


@pytest.mark.parametrize("increment_time_step_ms", [0, 1])
@pytest.mark.parametrize("split_lanes", [False, True])
def test_simulated_sdk_drives_real_binding_async_wal_fit_and_consumers(
    tmp_path: Path, monkeypatch, increment_time_step_ms, split_lanes
) -> None:
    simulator_root = Path(__file__).parents[1] / "qmt_simulator"
    monkeypatch.setenv("DATA_PLATFORM_QMT_SIMULATOR_ALLOWED", "1")
    monkeypatch.setenv("DATA_PLATFORM_QMT_PROVIDER_API", "xtquant.xtdata.v1")
    monkeypatch.syspath_prepend(str(simulator_root))
    for name in tuple(sys.modules):
        if name == "xtquant" or name.startswith("xtquant."):
            del sys.modules[name]
    monkeypatch.setattr(real_binding, "_activate_vendor_site_packages", lambda: None)
    monkeypatch.setattr(real_binding, "_installed_vendor_release", lambda: "1.2.3")
    controller = importlib.import_module(
        "realtime.tests.qmt_simulator.engine"
    ).SimulatorController()
    controller.reset()

    catalog = SourceCatalog(
        (
            SourceCapability(
                "qmt",
                True,
                frozenset(FeedKind),
                10,
            ),
        )
    )
    paths = qmt_pipeline.QmtRuntimePaths(
        raw_wal=tmp_path / "raw-wal",
        l2_checkpoints=tmp_path / "l2-checkpoints",
        bar_checkpoints=tmp_path / "bar-checkpoints",
        derived_offset=tmp_path / "derived-offset",
    )
    (
        service,
        ingress,
        worker,
        adapter,
        derived_offset,
        _,
        persistence,
    ) = qmt_pipeline._build_qmt_data_plane(
        catalog=catalog,
        paths=paths,
        lane_capacity=64,
        trading_calendar=None,
        wal_records_per_segment=32,
        wal_max_segments_per_partition=8,
        async_persistence=True,
    )
    assert persistence is not None
    raw = service.subscribe(
        SubscriptionRequest(
            "qmt",
            StreamKind.RAW,
            ("600000.SH",),
            feeds=tuple(FeedKind),
            encoding="binary",
        )
    )
    fitted = service.subscribe(
        SubscriptionRequest(
            "qmt", StreamKind.L2_BOOK, ("600000.SH",), depth=10
        )
    )
    targets = tuple(
        real_binding._SubscriptionTarget(
            subscription_id=f"approved-{feed.value}",
            symbol="600000.SH",
            feed=feed,
            depth=10 if feed is not FeedKind.L1_TICK else 1,
        )
        for feed in FeedKind
    )
    subscription = SdkSubscription(
        manifest_hash="a" * 64,
        symbols=("600000.SH",),
        feeds=tuple(FeedKind),
        depth=10,
    )
    activation = QmtOwnerActivation(
        source_profile_ref="qmt-linux-prod",
        source_session_id="simulated-full-chain",
        source_generation=1,
        source_sdk_release="1.2.3",
        source_field_schema_revision="qmt-callback-envelope-v1",
        activation_reason=SourceActivationReason.SDK_CONNECT,
    )
    client = real_binding.XtQuantMarketDataClient(
        adapter=adapter,
        activation=activation,
        plan=real_binding._ApprovedPlan("a" * 64, subscription, targets),
        queue_capacity=64,
    )
    if split_lanes:
        client.enable_split_callback_lanes(l1_capacity=64, l2_capacity=64)
    owner = QmtSdkOwner(client=client, adapter=adapter)
    runner = qmt_pipeline.QmtPipelineRunner(ingress=ingress, worker=worker)
    runner.start()
    owner.start(activation=activation, subscription=subscription)
    try:
        assert controller.wait_until_running()
        event_ms = 1_789_632_600_000
        controller.emit(
            "600000.SH",
            "l2quote",
            {
                "time": event_ms,
                "bidPrice": [10.00, 9.99],
                "bidVol": [100, 80],
                "askPrice": [10.01, 10.02],
                "askVol": [120, 90],
                "vendorOnly": "preserved",
            },
        )
        controller.emit(
            "600000.SH",
            "tick",
            {"time": event_ms, "lastPrice": 10.01, "volume": 1_000},
        )
        controller.emit(
            "600000.SH",
            "l2order",
            {
                "time": event_ms + increment_time_step_ms,
                "entrustNo": 7,
                "entrustDirection": 1,
                "entrustType": 1,
                "price": 10.0,
                "volume": 100,
            },
        )
        controller.emit(
            "600000.SH",
            "l2transaction",
            {
                "time": event_ms + 2 * increment_time_step_ms,
                "price": 10.0,
                "volume": 20,
                "amount": 200.0,
                "buyNo": 7,
                "sellNo": 8,
                "tradeFlag": 2,
                "tradeType": 0,
            },
        )
        _wait_until(lambda: client.snapshot().callback_accepted_total == 4)
        _wait_until(lambda: worker.snapshot().processed_frame_total == 4)
        assert persistence.raw.flush(timeout_seconds=2)
        assert persistence.l2.flush(timeout_seconds=2)
        assert persistence.derived.flush(timeout_seconds=2)

        raw_events = [raw.next_message(1) for _ in range(4)]
        assert all(event is not None for event in raw_events)
        assert {event["payload"]["feed_kind"] for event in raw_events} == {
            feed.value for feed in FeedKind
        }
        assert [event["payload"]["source_sequence"] for event in raw_events] == [
            1,
            2,
            3,
            4,
        ]
        assert all(isinstance(event.get("_raw_payload_bytes"), bytes) for event in raw_events)
        fit_events = [fitted.next_message(1) for _ in range(3)]
        assert all(event is not None for event in fit_events)
        assert [event["payload"]["trigger_feed"] for event in fit_events] == [
            "l2_quote",
            "l2_order",
            "l2_transaction",
        ]
        fit = fit_events[-1]
        assert fit["event_type"] == "l2.book"
        assert fit["payload"]["quality_state"] == ("READY" if increment_time_step_ms else "PARTIAL")
        if not increment_time_step_ms:
            # Equal snapshot/increment timestamps lack an ordering contract;
            # preserve every raw frame without double-applying derived volume.
            assert "snapshot_boundary_ambiguous" in fit["payload"]["quality_reasons"]
        assert fit["payload"]["bids"][0] == {
            "level": 1,
            "price": 10.0,
            "quantity": 180.0 if increment_time_step_ms else 100.0,
        }
        snapshot = client.snapshot()
        assert snapshot.callback_overflow_total == 0
        assert snapshot.callback_queue_depth == 0
        assert snapshot.active_subscription_count == 4
        assert persistence.raw.snapshot().durability_lag == 0
        assert derived_offset.offset.journal_sequence == 4
    finally:
        owner.stop()
        runner.stop(drain=True)
        persistence.close()
        for name in tuple(sys.modules):
            if name == "xtquant" or name.startswith("xtquant."):
                del sys.modules[name]
