import ast
import hashlib
import importlib
import json
import os
import sys
import time
from pathlib import Path
from threading import Event
from types import SimpleNamespace

import pytest

from realtime.poller_owner.replay_callback_adapter import subscription_config_hash
from realtime.providers.qmt import real_binding
from realtime.providers.sdk_client import SdkSubscription
from realtime.streaming.contracts import FeedKind, SourceActivationReason


def target(feed: FeedKind, *, depth: int = 10):
    return real_binding._SubscriptionTarget(
        subscription_id=f"{feed.value}-approved",
        symbol="600000.SH",
        feed=feed,
        depth=depth,
    )


def frozen(feed: FeedKind, vendor: dict[str, object]):
    return real_binding._FrozenVendorEvent(
        target=target(feed),
        feed_sequence=1,
        received_at_utc_ns=2,
        received_at_mono_ns=3,
        vendor_record=vendor,
    )


def test_l2_quote_is_mapped_to_a_bounded_snapshot_without_losing_vendor_payload() -> None:
    payload = json.loads(
        real_binding._canonical_payload(
            frozen(
                FeedKind.L2_QUOTE,
                {
                    "time": 1_700_000_000_000,
                    "bidPrice": [10.0, 9.9, 0],
                    "bidVol": [100, 80, 0],
                    "askPrice": [10.1, 10.2],
                    "askVol": [120, 90],
                    "vendorOnly": "retained",
                },
            )
        )
    )
    assert payload["operation"] == "snapshot"
    assert payload["event_time_ns"] == 1_700_000_000_000_000_000
    assert payload["bids"] == [
        {"price": 10.0, "quantity": 100.0},
        {"price": 9.9, "quantity": 80.0},
    ]
    assert payload["vendor_payload"]["vendorOnly"] == "retained"


def test_transaction_is_the_only_vendor_event_mapped_to_a_trade() -> None:
    transaction = json.loads(
        real_binding._canonical_payload(
            frozen(
                FeedKind.L2_TRANSACTION,
                {"time": 1, "price": 10.05, "volume": 10, "amount": 100.5},
            )
        )
    )
    assert transaction["price"] == 10.05
    assert transaction["quantity"] == 10
    for feed in (FeedKind.L1_TICK, FeedKind.L2_ORDER):
        raw_only = json.loads(
            real_binding._canonical_payload(frozen(feed, {"time": 1, "volume": 9}))
        )
        assert raw_only["derived_policy"] == "raw_only"


def test_approved_manifest_is_hash_bound_and_builds_unique_targets(tmp_path: Path) -> None:
    fixture = (
        Path(__file__).parents[1]
        / "fixtures"
        / "replay"
        / "sealed"
        / "subscription_parity_manifest.json"
    )
    document = json.loads(fixture.read_text(encoding="utf-8"))
    periods = {
        "l1tick": "tick",
        "l2quote": "l2quote",
        "l2order": "l2order",
        "l2transaction": "l2transaction",
    }
    for entry in document["subscriptions"]:
        entry["period"] = periods[entry["lane"]]
    document["subscription_config_hash"] = subscription_config_hash(document)
    payload = (json.dumps(document, ensure_ascii=False) + "\n").encode()
    manifest = tmp_path / "approved.json"
    manifest.write_bytes(payload)
    digest = hashlib.sha256(payload).hexdigest()
    plan = real_binding._load_approved_plan(manifest, digest)
    assert plan.manifest_hash == digest
    assert len(plan.targets) == 4
    assert plan.subscription.symbols == ("688525.SH",)
    assert set(plan.subscription.feeds) == set(FeedKind)


def test_vendor_import_and_calls_exist_only_in_the_real_connect_path() -> None:
    path = Path(real_binding.__file__)
    tree = ast.parse(path.read_text(encoding="utf-8"))
    imports = [
        node
        for node in ast.walk(tree)
        if isinstance(node, (ast.Import, ast.ImportFrom))
        and "xtquant" in ast.unparse(node)
    ]
    assert imports == []
    source = path.read_text(encoding="utf-8")
    assert 'import_module("xtquant.xtdata")' in source
    assert ".connect(" in source
    assert ".run()" in source
    assert ".subscribe_whole_quote(" in source
    assert ".subscribe_quote(" in source
    assert ".subscribe_quote_async(" not in source
    assert ".unsubscribe_quote(" in source
    assert ".disconnect(" in source
    assert "dry" not in source.lower().replace("dry-run", "")


def test_directory_installed_vendor_uses_module_release_when_metadata_is_absent(
    monkeypatch,
) -> None:
    monkeypatch.setattr(
        real_binding.importlib.metadata,
        "version",
        lambda _: (_ for _ in ()).throw(
            real_binding.importlib.metadata.PackageNotFoundError("xtquant")
        ),
    )
    monkeypatch.setattr(
        real_binding.importlib,
        "import_module",
        lambda name: SimpleNamespace(__version__="xtquant")
        if name == "xtquant"
        else None,
    )
    assert real_binding._installed_vendor_release() == "xtquant"


class _Adapter:
    def emit_source_callback(self, callback: object) -> None:
        return


class _CapturingAdapter:
    def __init__(self) -> None:
        self.callbacks: list[object] = []

    def emit_source_callback(self, callback: object) -> None:
        self.callbacks.append(callback)

    def emit_source_gap(self, **fields) -> None:
        self.gaps = getattr(self, 'gaps', []) + [fields]


def _client(
    *,
    capacity: int = 1,
    overflow_limit: int = 2,
    adapter: object | None = None,
    stage_latency_metrics_enabled: bool = True,
):
    activation = real_binding.QmtOwnerActivation(
        source_profile_ref="qmt-linux-prod",
        source_session_id="session-1",
        source_generation=1,
        source_sdk_release="1.2.3",
        source_field_schema_revision="qmt-callback-envelope-v1",
        activation_reason=SourceActivationReason.SDK_CONNECT,
    )
    approved_target = target(FeedKind.L2_QUOTE)
    plan = real_binding._ApprovedPlan(
        manifest_hash="a" * 64,
        subscription=SdkSubscription(
            manifest_hash="a" * 64,
            symbols=(approved_target.symbol,),
            feeds=(approved_target.feed,),
            depth=10,
        ),
        targets=(approved_target,),
    )
    client = real_binding.XtQuantMarketDataClient(
        adapter=adapter or _Adapter(),  # type: ignore[arg-type]
        activation=activation,
        plan=plan,
        queue_capacity=capacity,
        max_consecutive_overflow=overflow_limit,
        stage_latency_metrics_enabled=stage_latency_metrics_enabled,
    )
    # Direct callback-boundary unit tests do not open an SDK session.
    client._callbacks_open = True
    return client


def test_source_stage_metrics_do_not_change_callback_message_contract() -> None:
    adapter = _CapturingAdapter()
    client = _client(capacity=2, adapter=adapter)
    callback = client._callback_for(target(FeedKind.L2_QUOTE))

    callback({"600000.SH": {"time": 1, "bidPrice": [10.0], "bidVol": [1]}})
    client._worker_stop.set()
    client._publish_loop()

    snapshot = client.snapshot()
    assert snapshot.callback_enqueue_latency_samples_total == 1
    assert snapshot.queue_wait_latency_samples_total == 1
    assert snapshot.source_prepare_latency_samples_total == 1
    assert len(adapter.callbacks) == 1
    emitted = adapter.callbacks[0]
    assert not any(
        "latency" in key or "enqueued_at" in key
        for key in emitted.metadata
    )


def test_source_stage_metrics_can_be_disabled_without_affecting_publication() -> None:
    adapter = _CapturingAdapter()
    client = _client(
        capacity=2,
        adapter=adapter,
        stage_latency_metrics_enabled=False,
    )
    callback = client._callback_for(target(FeedKind.L2_QUOTE))

    callback({"600000.SH": {"time": 1}})
    client._worker_stop.set()
    client._publish_loop()

    snapshot = client.snapshot()
    stage_metrics = {
        name: value
        for name, value in vars(snapshot).items()
        if name.startswith(
            (
                "callback_enqueue_latency_",
                "queue_wait_latency_",
                "source_prepare_latency_",
            )
        )
    }
    assert stage_metrics
    assert set(stage_metrics.values()) == {0}
    assert len(adapter.callbacks) == 1


def test_callback_does_not_serialize_and_exposes_bounded_overflow_telemetry(
    monkeypatch,
) -> None:
    client = _client()
    callback = client._callback_for(target(FeedKind.L2_QUOTE))
    monkeypatch.setattr(
        real_binding.json,
        "dumps",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            AssertionError("callback must not serialize")
        ),
    )
    batch = {"600000.SH": {"time": 1, "bidPrice": [10.0], "bidVol": [1]}}
    callback(batch)
    callback(batch)
    snapshot = client.snapshot()
    assert snapshot.callback_offered_total == 2
    assert snapshot.callback_accepted_total == 1
    assert snapshot.callback_overflow_total == 1
    assert snapshot.callback_queue_depth == 1


def test_sustained_callback_overflow_fails_closed() -> None:
    client = _client(overflow_limit=2)
    callback = client._callback_for(target(FeedKind.L2_QUOTE))
    batch = {"600000.SH": {"time": 1}}
    callback(batch)
    callback(batch)
    callback(batch)
    with pytest.raises(real_binding.RealQmtBindingError, match="publication failed"):
        client.raise_if_failed()


def test_real_binding_reports_ready_only_after_sdk_owner_start(monkeypatch) -> None:
    order: list[str] = []

    class Owner:
        active = False

        def start(self, **kwargs):
            order.append("sdk-start")
            self.active = True

        def stop(self):
            order.append("sdk-stop")
            self.active = False

    binding = real_binding.RealQmtBinding(
        owner=Owner(),  # type: ignore[arg-type]
        client=_client(),
        activation=object(),  # type: ignore[arg-type]
        subscription=object(),  # type: ignore[arg-type]
    )
    binding.set_ready_callback(lambda: order.append("ready"))
    stop = Event()
    stop.set()
    binding.run(stop_event=stop)
    assert order == ["sdk-start", "ready", "sdk-stop"]


def test_callback_overflow_leaves_a_detectable_feed_sequence_hole() -> None:
    client = _client(overflow_limit=3)
    callback = client._callback_for(target(FeedKind.L2_QUOTE))
    batch = {"600000.SH": {"time": 1}}
    callback(batch)
    callback(batch)
    first = client._queue.get_nowait()
    client._queue.task_done()
    callback(batch)
    recovered = client._queue.get_nowait()
    assert first.feed_sequence == 1
    assert recovered.feed_sequence == 3
    assert client.snapshot().callback_overflow_total == 1


def test_split_callback_lanes_keep_l1_available_during_l2_saturation() -> None:
    adapter = _CapturingAdapter()
    client = _client(capacity=2, overflow_limit=10, adapter=adapter)
    client.enable_split_callback_lanes(l1_capacity=2, l2_capacity=2)
    l1 = client._callback_for(target(FeedKind.L1_TICK))
    l2 = client._callback_for(target(FeedKind.L2_QUOTE))
    l2({"600000.SH": {"time": 1}})
    l2({"600000.SH": {"time": 2}})
    l2({"600000.SH": {"time": 3}})
    l1({"600000.SH": {"time": 4}})
    snapshot = client.snapshot()
    assert snapshot.callback_l1_queue_depth == 1
    assert snapshot.callback_l2_queue_depth == 2
    assert snapshot.callback_l1_queue_overflow_total == 0
    assert snapshot.callback_l2_queue_overflow_total == 1
    client._worker_stop.set()
    client._publish_loop()
    assert [c.feed_kind for c in adapter.callbacks] == [FeedKind.L1_TICK, FeedKind.L2_QUOTE, FeedKind.L2_QUOTE]
    assert [c.source_sequence for c in adapter.callbacks] == [1, 2, 3]


def test_split_callback_lanes_are_not_enabled_after_callbacks_start() -> None:
    client = _client(capacity=2)
    callback = client._callback_for(target(FeedKind.L1_TICK))
    callback({"600000.SH": {"time": 1}})
    with pytest.raises(real_binding.RealQmtBindingError, match="before"):
        client.enable_split_callback_lanes(l1_capacity=2, l2_capacity=2)


def test_split_sustained_l2_overflow_reports_tail_gap_without_stopping_l1() -> None:
    from realtime.providers.qmt.adapter import QmtCallbackAdapter

    class Bridge:
        source_id = 'qmt'
        def __init__(self): self.events = []
        def emit_events(self, events): self.events.extend(events)
        def emit_gap(self, gap): self.events.append(gap)

    bridge = Bridge()
    adapter = QmtCallbackAdapter(bridge=bridge, initial_feed_sequence=1)
    adapter.activate_session(source_session_id='session-1', source_generation=1,
        source_sdk_release='1.2.3', source_field_schema_revision='qmt-callback-envelope-v1',
        activation_reason=SourceActivationReason.SDK_CONNECT)
    client = _client(capacity=1, overflow_limit=2, adapter=adapter)
    client.enable_split_callback_lanes(l1_capacity=1, l2_capacity=1)
    l1 = client._callback_for(target(FeedKind.L1_TICK))
    l2 = client._callback_for(target(FeedKind.L2_QUOTE))
    for seq in range(1, 4): l2({'600000.SH': {'time': seq}})
    l1({'600000.SH': {'time': 4}})
    client.raise_if_failed()
    client._worker_stop.set()
    client._publish_loop()
    assert [item.source_sequence if hasattr(item, 'source_sequence') else item.source_sequence_start
            for item in bridge.events] == [1, 2, 3]
    assert [type(item).__name__ for item in bridge.events] == ['RawInput', 'RawInput', 'RawGap']
    gap = bridge.events[-1]
    assert gap.feed_kind is FeedKind.L2_QUOTE
    assert (gap.sequence_start, gap.sequence_end) == (2, 3)
    l2({'600000.SH': {'time': 5}})
    client._publish_loop()
    assert len(bridge.events) == 4 and bridge.events[-1].feed_sequence == 4


def test_generated_l1_overflow_gap_does_not_degrade_live_l2_book() -> None:
    from realtime.providers.qmt.adapter import QmtCallbackAdapter
    from realtime.runtime.live_stages import L2LiveWorker, QmtSourceLivePublisher
    from realtime.runtime.fact_codec import decode_live_fact
    from realtime.streaming.l2_fit import L2Fitter
    from realtime.tests.runtime.test_live_stages import Publisher, Subscriber

    source_output = Publisher()
    adapter = QmtCallbackAdapter(bridge=QmtSourceLivePublisher(source_output), initial_feed_sequence=1)
    adapter.activate_session(source_session_id='session-1', source_generation=1,
        source_sdk_release='1.2.3', source_field_schema_revision='qmt-callback-envelope-v1',
        activation_reason=SourceActivationReason.SDK_CONNECT)
    client = _client(capacity=1, overflow_limit=2, adapter=adapter)
    client.enable_split_callback_lanes(l1_capacity=1, l2_capacity=1)
    l1 = client._callback_for(target(FeedKind.L1_TICK))
    l2 = client._callback_for(target(FeedKind.L2_QUOTE))
    l1({'600000.SH': {'time': 1789632600000, 'lastPrice': 10}})
    l1({'600000.SH': {'time': 1789632601000, 'lastPrice': 10}})
    l2({'600000.SH': {'time': 1789632600000, 'bidPrice': [10], 'bidVol': [100],
                       'askPrice': [10.1], 'askVol': [100]}})
    client._worker_stop.set()
    client._publish_loop()
    client.raise_if_failed()
    raw_facts = [decode_live_fact(message.binary_header, message.binary_payload)
                 for message in source_output.messages]
    gaps = [item for item in raw_facts if type(item).__name__ == 'RawGap']
    assert len(gaps) == 1 and gaps[0].feed_kind is FeedKind.L1_TICK
    assert (gaps[0].sequence_start, gaps[0].sequence_end) == (2, 2)
    fitted_output = Publisher()
    worker = L2LiveWorker(subscriber=Subscriber(source_output.messages),
                          publisher=fitted_output, fitter=L2Fitter(max_depth=10))
    worker.pump(max_messages=10)
    assert len(fitted_output.messages) == 1
    assert fitted_output.messages[0].payload['payload']['quality'] == 'COMPLETE'


def test_split_gap_barrier_preserves_ranges_while_gap_is_in_flight() -> None:
    import queue
    from realtime.providers.qmt.split_callback_queue import CallbackGap, SplitCallbackQueue
    lane = SplitCallbackQueue(l1_capacity=1, l2_capacity=1, native=False, max_gap_keys=2)
    def item(seq):
        return SimpleNamespace(target=target(FeedKind.L2_ORDER), feed_sequence=seq, received_at_utc_ns=100 + seq)
    lane.put_nowait(item(1))
    with pytest.raises(queue.Full): lane.put_nowait(item(2))
    assert lane.get_nowait().feed_sequence == 1
    lane.task_done()
    first_gap = lane.get_nowait()
    assert isinstance(first_gap, CallbackGap) and (first_gap.sequence_start, first_gap.sequence_end) == (2, 2)
    with pytest.raises(queue.Full): lane.put_nowait(item(3))
    with pytest.raises(queue.Full): lane.put_nowait(item(4))
    lane.task_done()
    second_gap = lane.get_nowait()
    assert (second_gap.sequence_start, second_gap.sequence_end) == (3, 4)
    lane.task_done()
    lane.put_nowait(item(5))
    assert lane.get_nowait().feed_sequence == 5
    lane.task_done()


def test_split_lane_reports_first_lost_sequence_even_without_prior_fact() -> None:
    import queue
    from realtime.providers.qmt.split_callback_queue import CallbackGap, SplitCallbackQueue
    from dataclasses import replace
    lane = SplitCallbackQueue(l1_capacity=1, l2_capacity=1, native=False, max_gap_keys=2)
    first = SimpleNamespace(target=target(FeedKind.L2_ORDER), feed_sequence=1, received_at_utc_ns=100)
    second = SimpleNamespace(target=replace(target(FeedKind.L2_ORDER), symbol='000001.SZ'),
                             feed_sequence=1, received_at_utc_ns=101)
    lane.put_nowait(first)
    with pytest.raises(queue.Full): lane.put_nowait(second)
    assert lane.qsize() == 1 and lane.pending_gaps() == (0, 1)
    marker = lane.get_nowait()
    assert isinstance(marker, CallbackGap)
    assert (marker.target.symbol, marker.sequence_start, marker.sequence_end) == ('000001.SZ', 1, 1)
    lane.task_done()
    assert lane.get_nowait() is first
    lane.task_done()


def test_split_gap_publication_failure_preserves_pending_gap_and_fails_closed() -> None:
    from realtime.providers.qmt.adapter import QmtCallbackAdapter

    class Bridge:
        source_id = 'qmt'
        def emit_events(self, events): pass
        def emit_gap(self, gap): raise RuntimeError('gap transport unavailable')

    adapter = QmtCallbackAdapter(bridge=Bridge(), initial_feed_sequence=1)
    adapter.activate_session(source_session_id='session-1', source_generation=1,
        source_sdk_release='1.2.3', source_field_schema_revision='qmt-callback-envelope-v1',
        activation_reason=SourceActivationReason.SDK_CONNECT)
    client = _client(capacity=1, overflow_limit=5, adapter=adapter)
    client.enable_split_callback_lanes(l1_capacity=1, l2_capacity=1)
    callback = client._callback_for(target(FeedKind.L2_ORDER))
    callback({'600000.SH': {'time': 1}})
    callback({'600000.SH': {'time': 2}})
    client._worker_stop.set()
    client._publish_loop()
    with pytest.raises(real_binding.RealQmtBindingError, match='publication failed'):
        client.raise_if_failed()
    assert client.snapshot().callback_l2_pending_gap_keys == 1
    assert not client._queue.empty()


def test_split_concurrent_same_feed_serializes_without_blocking_other_lane(monkeypatch) -> None:
    import threading
    client = _client(capacity=8, overflow_limit=10)
    client.enable_split_callback_lanes(l1_capacity=8, l2_capacity=8)
    l1 = client._callback_for(target(FeedKind.L1_TICK))
    l2 = client._callback_for(target(FeedKind.L2_QUOTE))
    entered, release = Event(), Event()
    original = real_binding._freeze_callback_record
    def freeze(record):
        if record.get('time') == 1:
            entered.set()
            assert release.wait(3)
        return original(record)
    monkeypatch.setattr(real_binding, '_freeze_callback_record', freeze)
    first = threading.Thread(target=l2, args=({'600000.SH': {'time': 1}},))
    second = threading.Thread(target=l2, args=({'600000.SH': {'time': 2}},))
    first.start()
    assert entered.wait(2)
    second.start()
    l1({'600000.SH': {'time': 9}})
    assert client.snapshot().callback_l1_queue_depth == 1
    assert client.snapshot().callback_l2_queue_depth == 0
    release.set()
    first.join(3); second.join(3)
    assert not first.is_alive() and not second.is_alive()
    events = []
    while not client._queue.empty():
        events.append(client._queue.get_nowait())
        client._queue.task_done()
    l2_events = [event for event in events if event.target.feed is FeedKind.L2_QUOTE]
    assert [event.feed_sequence for event in l2_events] == [1, 2]
    assert [event.vendor_record['time'] for event in l2_events] == [1, 2]


def test_split_callback_queue_configuration_is_explicit_and_power_of_two(monkeypatch) -> None:
    monkeypatch.delenv('DATA_PLATFORM_QMT_CALLBACK_LANE_MODE', raising=False)
    assert real_binding._callback_lane_settings() is None
    monkeypatch.setenv('DATA_PLATFORM_QMT_CALLBACK_LANE_MODE', 'split')
    monkeypatch.setenv('DATA_PLATFORM_QMT_CALLBACK_L1_QUEUE_CAPACITY', '8')
    monkeypatch.setenv('DATA_PLATFORM_QMT_CALLBACK_L2_QUEUE_CAPACITY', '16')
    assert real_binding._callback_lane_settings() == (8, 16)
    monkeypatch.setenv('DATA_PLATFORM_QMT_CALLBACK_L2_QUEUE_CAPACITY', '15')
    with pytest.raises(real_binding.RealQmtBindingError, match='power'):
        real_binding._callback_lane_settings()
    monkeypatch.setenv('DATA_PLATFORM_QMT_CALLBACK_LANE_MODE', 'other')
    with pytest.raises(real_binding.RealQmtBindingError, match='lane'):
        real_binding._callback_lane_settings()


def test_split_callback_lanes_use_native_rings_when_requested(monkeypatch) -> None:
    library = os.environ.get('DATA_PLATFORM_QMT_NATIVE_INGRESS_LIBRARY')
    if not library:
        pytest.skip('native ingress library must be provided explicitly')
    adapter = _CapturingAdapter()
    client = _client(capacity=2, overflow_limit=10, adapter=adapter)
    client._native_ingress = True
    client.enable_split_callback_lanes(l1_capacity=2, l2_capacity=2)
    try:
        l1 = client._callback_for(target(FeedKind.L1_TICK))
        l2 = client._callback_for(target(FeedKind.L2_QUOTE))
        l2({'600000.SH': {'time': 1}})
        l2({'600000.SH': {'time': 2}})
        l2({'600000.SH': {'time': 3}})
        l1({'600000.SH': {'time': 4}})
        assert client.snapshot().callback_l2_queue_overflow_total == 1
        client._worker_stop.set()
        client._publish_loop()
        assert [item.feed_kind for item in adapter.callbacks] == [
            FeedKind.L1_TICK, FeedKind.L2_QUOTE, FeedKind.L2_QUOTE]
        assert [item.source_sequence for item in adapter.callbacks] == [1, 2, 3]
    finally:
        client._queue.close()


def test_native_callback_metadata_survives_record_splitting_and_periods():
    client = _client(capacity=16)
    quote = client._callback_for(target(FeedKind.L2_QUOTE))
    order = client._callback_for(target(FeedKind.L2_ORDER))
    quote({"600000.SH": [{"time": 1}, {"time": 2}]})
    order({"600000.SH": [{"time": 3}]})
    quote({"600000.SH": [{"time": 4}]})
    events = [client._queue.get_nowait() for _ in range(4)]
    assert [e.native_callback_seq for e in events] == [1, 1, 2, 3]
    assert [e.period_callback_seq for e in events] == [1, 1, 1, 2]
    assert [e.symbol_period_seq for e in events] == [1, 1, 1, 2]
    assert [e.native_batch_record_index for e in events] == [0, 1, 0, 0]
    assert [e.native_batch_record_count for e in events] == [2, 2, 1, 1]
    assert [e.native_callback_symbol_index for e in events] == [0, 0, 0, 0]
    assert [e.native_callback_symbol_count for e in events] == [1, 1, 1, 1]


def test_whole_quote_preserves_multi_symbol_callback_membership():
    from dataclasses import replace
    client = _client(capacity=16)
    first = target(FeedKind.L1_TICK)
    second = replace(first, symbol='000001.SZ')
    callback = client._callback_for_targets((first, second))
    callback({'600000.SH': [{'time': 1}, {'time': 2}], '000001.SZ': [{'time': 3}]})
    events = [client._queue.get_nowait() for _ in range(3)]
    assert [e.native_callback_seq for e in events] == [1, 1, 1]
    assert [e.native_callback_symbol_index for e in events] == [0, 0, 1]
    assert [e.native_callback_symbol_count for e in events] == [2, 2, 2]
    assert [e.native_batch_record_count for e in events] == [2, 2, 1]


def test_real_binding_uses_simulated_sdk_run_subscribe_and_shutdown(
    monkeypatch,
) -> None:
    simulator_root = Path(__file__).parents[1] / "qmt_simulator"
    monkeypatch.setenv("DATA_PLATFORM_QMT_SIMULATOR_ALLOWED", "1")
    monkeypatch.setenv("DATA_PLATFORM_QMT_PROVIDER_API", "xtquant.xtdata.v1")
    monkeypatch.syspath_prepend(str(simulator_root))
    for name in tuple(sys.modules):
        if name == "xtquant" or name.startswith("xtquant."):
            del sys.modules[name]
    monkeypatch.setattr(real_binding, "_activate_vendor_site_packages", lambda: None)
    monkeypatch.setattr(
        real_binding, "_installed_vendor_release", lambda: "1.2.3"
    )
    controller = importlib.import_module(
        "realtime.tests.qmt_simulator.engine"
    ).SimulatorController()
    controller.reset()

    class CapturingAdapter:
        def __init__(self) -> None:
            self.callbacks: list[object] = []

        def emit_source_callback(self, callback: object) -> None:
            self.callbacks.append(callback)

    client = _client(capacity=8)
    adapter = CapturingAdapter()
    client._adapter = adapter  # type: ignore[assignment]
    session = client.connect(source_profile_ref="qmt-linux-prod")
    assert controller.wait_until_running()
    assert client.snapshot().sdk_run_thread_alive is True
    client.subscribe(session, client._plan.subscription)
    assert client.snapshot().active_subscription_count == 1
    controller.emit(
        "600000.SH",
        "l2quote",
        {"time": 1, "bidPrice": [10.0], "bidVol": [1]},
    )
    deadline = time.monotonic() + 1
    while not adapter.callbacks and time.monotonic() < deadline:
        time.sleep(0.005)
    assert len(adapter.callbacks) == 1
    client.unsubscribe(session, client._plan.subscription)
    client.close(session)
    assert controller.snapshot()["run_exited"] is True
    assert client.snapshot().sdk_run_thread_alive is False
    for name in tuple(sys.modules):
        if name == "xtquant" or name.startswith("xtquant."):
            del sys.modules[name]


def test_real_binding_retries_a_transient_subscription_without_duplicates(
    monkeypatch,
) -> None:
    client = _client()
    calls = 0

    class TransientXtData:
        def subscribe_quote(self, *args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise RuntimeError("transient vendor rejection")
            return 17

        def unsubscribe_quote(self, subscription_id: int) -> bool:
            return True

    client._xtdata = TransientXtData()
    client._sdk_session_ref = "session"
    monkeypatch.setenv("DATA_PLATFORM_QMT_SUBSCRIBE_RETRY_ATTEMPTS", "2")
    monkeypatch.setenv("DATA_PLATFORM_QMT_SUBSCRIBE_RETRY_DELAY_MS", "1")
    monkeypatch.setattr(real_binding.time, "sleep", lambda _seconds: None)
    client.subscribe(SimpleNamespace(sdk_session_ref="session"), client._plan.subscription)
    assert calls == 2
    assert client.snapshot().active_subscription_count == 1


def test_l1_targets_share_one_verified_whole_quote_handle() -> None:
    client = _client(capacity=8)
    targets = (
        real_binding._SubscriptionTarget(
            subscription_id="l1-approved",
            symbol="600000.SH",
            feed=FeedKind.L1_TICK,
            depth=5,
        ),
        real_binding._SubscriptionTarget(
            subscription_id="l1-approved",
            symbol="000001.SZ",
            feed=FeedKind.L1_TICK,
            depth=5,
        ),
        real_binding._SubscriptionTarget(
            subscription_id="l2-approved",
            symbol="600000.SH",
            feed=FeedKind.L2_QUOTE,
            depth=10,
        ),
    )
    subscription = SdkSubscription(
        manifest_hash="c" * 64,
        symbols=("000001.SZ", "600000.SH"),
        feeds=(FeedKind.L1_TICK, FeedKind.L2_QUOTE),
        depth=10,
    )
    client._plan = real_binding._ApprovedPlan(
        manifest_hash="c" * 64,
        subscription=subscription,
        targets=targets,
    )

    class MixedXtData:
        whole_symbols: tuple[str, ...] = ()
        whole_callback = None
        quote_calls: list[tuple[str, str]] = []
        unsubscribed: list[int] = []

        def subscribe_whole_quote(self, symbols, callback, timeout_second):
            self.whole_symbols = tuple(symbols)
            self.whole_callback = callback
            assert timeout_second == 30
            return 41

        def subscribe_quote(self, symbol, *, period, **_kwargs):
            self.quote_calls.append((symbol, period))
            return 42

        def unsubscribe_quote(self, subscription_id: int) -> bool:
            self.unsubscribed.append(subscription_id)
            return True

    sdk = MixedXtData()
    client._xtdata = sdk
    client._sdk_session_ref = "session"
    session = SimpleNamespace(sdk_session_ref="session")
    client.subscribe(session, subscription)

    assert sdk.whole_symbols == ("600000.SH", "000001.SZ")
    assert sdk.quote_calls == [("600000.SH", "l2quote")]
    assert client.snapshot().active_subscription_count == 3
    assert client.snapshot().sdk_subscription_handle_count == 2

    assert sdk.whole_callback is not None
    sdk.whole_callback(
        {
            "600000.SH": {"time": 1, "lastPrice": 10.0},
            "000001.SZ": {"time": 2, "lastPrice": 11.0},
        }
    )
    events = [client._queue.get_nowait(), client._queue.get_nowait()]
    assert {event.target.symbol for event in events} == {"600000.SH", "000001.SZ"}
    assert all(event.target.feed is FeedKind.L1_TICK for event in events)

    client.unsubscribe(session, subscription)
    assert sdk.unsubscribed == [42, 41]
    assert client.snapshot().active_subscription_count == 0
    assert client.snapshot().sdk_subscription_handle_count == 0


def test_close_clears_logical_and_sdk_subscription_counts() -> None:
    client = _client(capacity=8)

    class XtData:
        def disconnect(self) -> None:
            return None

    client._xtdata = XtData()
    client._sdk_session_ref = "session"
    client._subscription_ids = [41, 42]
    client._active_target_count = 3
    client.close(SimpleNamespace(sdk_session_ref="session"))
    assert client.snapshot().active_subscription_count == 0
    assert client.snapshot().sdk_subscription_handle_count == 0


def test_run_failure_fails_the_real_binding_closed(monkeypatch) -> None:
    simulator_root = Path(__file__).parents[1] / "qmt_simulator"
    monkeypatch.setenv("DATA_PLATFORM_QMT_SIMULATOR_ALLOWED", "1")
    monkeypatch.setenv("DATA_PLATFORM_QMT_PROVIDER_API", "xtquant.xtdata.v1")
    monkeypatch.syspath_prepend(str(simulator_root))
    for name in tuple(sys.modules):
        if name == "xtquant" or name.startswith("xtquant."):
            del sys.modules[name]
    monkeypatch.setattr(real_binding, "_activate_vendor_site_packages", lambda: None)
    monkeypatch.setattr(
        real_binding, "_installed_vendor_release", lambda: "1.2.3"
    )
    controller = importlib.import_module(
        "realtime.tests.qmt_simulator.engine"
    ).SimulatorController()
    controller.reset()
    controller.configure(run_error_after=1)
    client = _client(capacity=8)
    session = client.connect(source_profile_ref="qmt-linux-prod")
    client.subscribe(session, client._plan.subscription)
    controller.emit("600000.SH", "l2quote", {"time": 1})
    deadline = time.monotonic() + 1
    while not client.snapshot().sdk_run_failed and time.monotonic() < deadline:
        time.sleep(0.005)
    with pytest.raises(real_binding.RealQmtBindingError, match="run loop failed"):
        client.raise_if_failed()
    client.unsubscribe(session, client._plan.subscription)
    client.close(session)
    for name in tuple(sys.modules):
        if name == "xtquant" or name.startswith("xtquant."):
            del sys.modules[name]
