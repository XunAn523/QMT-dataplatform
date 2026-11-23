from __future__ import annotations

import importlib
import os
import sys
import time
from pathlib import Path
from threading import Lock

from realtime.providers.qmt import real_binding
from realtime.providers.qmt.sdk_owner import QmtOwnerActivation
from realtime.providers.sdk_client import SdkSubscription
from realtime.streaming import FeedKind, SourceActivationReason


class _CountingAdapter:
    def __init__(self) -> None:
        self._lock = Lock()
        self.published = 0
        self.sequence_errors = 0
        self._last_source_sequence = 0
        self._last_feed_sequence: dict[tuple[FeedKind, str], int] = {}

    def emit_source_callback(self, callback: object) -> None:
        source_sequence = int(getattr(callback, "source_sequence"))
        feed_sequence = int(getattr(callback, "feed_sequence"))
        feed_kind = getattr(callback, "feed_kind")
        symbol = str(getattr(callback, "symbol"))
        key = (feed_kind, symbol)
        with self._lock:
            if source_sequence != self._last_source_sequence + 1:
                self.sequence_errors += 1
            if feed_sequence != self._last_feed_sequence.get(key, 0) + 1:
                self.sequence_errors += 1
            self._last_source_sequence = source_sequence
            self._last_feed_sequence[key] = feed_sequence
            self.published += 1


def run_simulated_qmt_ingress_capacity(*, records: int, batch_size: int = 32) -> dict[str, object]:
    if records < 4 or records % 4 or batch_size <= 0:
        raise ValueError("records must be positive and divisible by four")
    simulator_root = Path(__file__).resolve().parent
    os.environ["DATA_PLATFORM_QMT_SIMULATOR_ALLOWED"] = "1"
    os.environ["DATA_PLATFORM_QMT_PROVIDER_API"] = "xtquant.xtdata.v1"
    sys.path.insert(0, str(simulator_root))
    for name in tuple(sys.modules):
        if name == "xtquant" or name.startswith("xtquant."):
            del sys.modules[name]
    original_activate = real_binding._activate_vendor_site_packages
    original_release = real_binding._installed_vendor_release
    real_binding._activate_vendor_site_packages = lambda: None
    real_binding._installed_vendor_release = lambda: "1.2.3"
    controller = importlib.import_module(
        "realtime.tests.qmt_simulator.engine"
    ).SimulatorController()
    controller.reset()
    adapter = _CountingAdapter()
    feeds = tuple(FeedKind)
    periods = {
        FeedKind.L1_TICK: "tick",
        FeedKind.L2_QUOTE: "l2quote",
        FeedKind.L2_ORDER: "l2order",
        FeedKind.L2_TRANSACTION: "l2transaction",
    }
    targets = tuple(
        real_binding._SubscriptionTarget(
            subscription_id=f"capacity-{feed.value}",
            symbol="600000.SH",
            feed=feed,
            depth=10,
        )
        for feed in feeds
    )
    subscription = SdkSubscription(
        manifest_hash="b" * 64,
        symbols=("600000.SH",),
        feeds=feeds,
        depth=10,
    )
    activation = QmtOwnerActivation(
        source_profile_ref="qmt-linux-prod",
        source_session_id="simulated-capacity",
        source_generation=1,
        source_sdk_release="1.2.3",
        source_field_schema_revision="qmt-callback-envelope-v1",
        activation_reason=SourceActivationReason.SDK_CONNECT,
    )
    client = real_binding.XtQuantMarketDataClient(
        adapter=adapter,  # type: ignore[arg-type]
        activation=activation,
        plan=real_binding._ApprovedPlan("b" * 64, subscription, targets),
        queue_capacity=min(1_000_000, max(65_536, records)),
        max_consecutive_overflow=1,
    )
    session = None
    started = time.perf_counter()
    try:
        session = client.connect(source_profile_ref="qmt-linux-prod")
        client.subscribe(session, subscription)
        per_feed = records // 4
        for feed_index, feed in enumerate(feeds):
            period = periods[feed]
            emitted = 0
            while emitted < per_feed:
                count = min(batch_size, per_feed - emitted)
                vendor_records = [
                    _record(feed, feed_index * per_feed + emitted + offset + 1)
                    for offset in range(count)
                ]
                controller.emit("600000.SH", period, vendor_records)
                emitted += count
        deadline = time.monotonic() + max(30.0, records / 5_000)
        while adapter.published < records and time.monotonic() < deadline:
            client.raise_if_failed()
            time.sleep(0.001)
        client.raise_if_failed()
        elapsed = time.perf_counter() - started
        snapshot = client.snapshot()
        passed = (
            adapter.published == records
            and adapter.sequence_errors == 0
            and snapshot.callback_offered_total == records
            and snapshot.callback_accepted_total == records
            and snapshot.callback_overflow_total == 0
            and snapshot.callback_queue_depth == 0
            and snapshot.sdk_run_thread_alive
            and snapshot.active_subscription_count == 4
        )
        return {
            "acceptance": "simulated-qmt-sdk-ingress-capacity.v1",
            "passed": passed,
            "records": records,
            "batch_size": batch_size,
            "elapsed_seconds": elapsed,
            "records_per_second": int(records / max(elapsed, 0.000_001)),
            "published": adapter.published,
            "sequence_errors": adapter.sequence_errors,
            "callback_overflow_total": snapshot.callback_overflow_total,
            "callback_queue_depth": snapshot.callback_queue_depth,
            "sdk_run_thread_alive": snapshot.sdk_run_thread_alive,
            "active_subscription_count": snapshot.active_subscription_count,
        }
    finally:
        if session is not None:
            try:
                client.unsubscribe(session, subscription)
            finally:
                client.close(session)
        real_binding._activate_vendor_site_packages = original_activate
        real_binding._installed_vendor_release = original_release
        sys.path.remove(str(simulator_root))
        for name in tuple(sys.modules):
            if name == "xtquant" or name.startswith("xtquant."):
                del sys.modules[name]


def _record(feed: FeedKind, sequence: int) -> dict[str, object]:
    base: dict[str, object] = {"time": 1_789_632_600_000 + sequence}
    if feed is FeedKind.L2_QUOTE:
        base.update(
            bidPrice=[10.0, 9.99],
            bidVol=[100, 80],
            askPrice=[10.01, 10.02],
            askVol=[120, 90],
        )
    elif feed is FeedKind.L1_TICK:
        base.update(lastPrice=10.0, volume=sequence)
    elif feed is FeedKind.L2_ORDER:
        base.update(orderId=sequence, price=10.0, volume=100)
    else:
        base.update(price=10.0, volume=10, amount=100.0)
    return base


__all__ = ["run_simulated_qmt_ingress_capacity"]
