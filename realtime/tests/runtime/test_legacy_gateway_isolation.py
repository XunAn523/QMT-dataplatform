from types import SimpleNamespace

from realtime.runtime import role_service
from realtime.streaming import FeedKind, SourceCapability, SourceCatalog


def test_original_replica_telemetry_is_valid_and_unique_with_deployment_color(monkeypatch):
    from realtime.runtime.live_metrics import LiveMetricsReporter
    monkeypatch.setenv("DATA_PLATFORM_REALTIME_DEPLOY_COLOR", "green")
    paths = ("/ws/quote", "/ws/poller/l2/quote", "/ws/poller/l2/order", "/ws/poller/l2/transaction")
    labels = {role_service._original_gateway_replica(i, path) for i in (0, 1) for path in paths}
    assert len(labels) == 8
    for label in labels:
        LiveMetricsReporter(publisher=None, role="legacy-gateway", replica=label)


def test_legacy_gateway_does_not_subscribe_bar_transport() -> None:
    config = SimpleNamespace(
        live_raw_endpoint="ipc:///run/raw.ipc",
        live_l2_endpoint="ipc:///run/l2-{shard}-{replica}.ipc",
        live_bar_endpoint="ipc:///run/bars-{shard}-{replica}.ipc",
        shard_count=2,
        replica_count=2,
    )
    legacy_endpoints, legacy_topics = role_service._live_gateway_inputs(config, legacy=True)
    public_endpoints, public_topics = role_service._live_gateway_inputs(config, legacy=False)
    assert all(topic.startswith("raw.qmt.") for topic in legacy_topics)
    assert legacy_endpoints == (config.live_raw_endpoint,)
    assert all("bars" not in endpoint for endpoint in legacy_endpoints)
    assert public_topics == ("raw.qmt.", "public.l2", "public.bars")
    assert len(public_endpoints) == 9


def test_legacy_gateway_startup_does_not_read_cold_derived_state(monkeypatch) -> None:
    catalog = SourceCatalog((SourceCapability(
        source_id="qmt", enabled=True,
        feeds=frozenset({FeedKind.L1_TICK, FeedKind.L2_QUOTE,
                         FeedKind.L2_ORDER, FeedKind.L2_TRANSACTION}),
        max_depth=10,
    ),))
    monkeypatch.setattr(role_service, "_qmt_catalog", lambda: catalog)
    monkeypatch.setattr(role_service, "_notify", lambda _message: None)
    def fail(*_args, **_kwargs):
        raise AssertionError("legacy startup touched cold derived state")
    monkeypatch.setattr(role_service, "load_trading_calendar_manifest", fail)
    assert not hasattr(role_service, "JsonL2CheckpointStore")
    assert not hasattr(role_service, "JsonBarCheckpointStore")
    service = role_service._recovered_gateway_service(SimpleNamespace(), legacy=True)
    assert service.hub.snapshot()["retained_event_total"] == 0
