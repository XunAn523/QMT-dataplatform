from types import SimpleNamespace
import pytest
from realtime.runtime import role_service as runtime
from realtime.streaming import (
    FeedKind,
    RealtimeService,
    SourceCapability,
    SourceCatalog,
    StreamKind,
    SubscriptionRequest,
)
from realtime.ws_gateway.app import create_app
from realtime.deployment.stream_isolation import layout, render_ingress, render_unit, strip_dependency_links


@pytest.mark.parametrize("route,topic,count", [("/ws/raw", "raw.qmt.", 1),
    ("/ws/l2-book", "public.l2", 4), ("/ws/bars", "public.bars", 4)])
def test_only_own_transport_and_route(monkeypatch, route, topic, count):
    monkeypatch.setenv("DATA_PLATFORM_REALTIME_WS_ROUTE", route)
    config = SimpleNamespace(live_raw_endpoint="raw", live_l2_endpoint="book-{shard}-{replica}",
                             live_bar_endpoint="bars-{shard}-{replica}", shard_count=2, replica_count=2)
    endpoints, topics = runtime._live_gateway_inputs(config, legacy=False)
    assert topics == (topic,)
    assert len(endpoints) == count
    catalog = SourceCatalog((SourceCapability(source_id="qmt", enabled=True, feeds=frozenset(FeedKind), max_depth=10),))
    app = create_app(RealtimeService(catalog=catalog), stream_route=route)
    assert [r.path for r in app.routes if r.path.startswith('/ws/')] == [route]






@pytest.mark.parametrize("capacity", ["0", "3000", "65537"])
def test_derived_gateway_rejects_unbounded_or_non_power_of_two_capacity(
    monkeypatch, capacity
):
    monkeypatch.setenv("DATA_PLATFORM_REALTIME_WS_ROUTE", "/ws/raw")
    monkeypatch.setenv("DATA_PLATFORM_REALTIME_WS_SUBSCRIPTION_CAPACITY", capacity)
    monkeypatch.setattr(runtime, "_qmt_catalog", lambda: SourceCatalog((SourceCapability(
        source_id="qmt", enabled=True, feeds=frozenset(FeedKind), max_depth=10),)))

    with pytest.raises(runtime.RoleServiceError):
        runtime._recovered_gateway_service(SimpleNamespace())


def test_invalid_route_fails_closed(monkeypatch):
    monkeypatch.setenv("DATA_PLATFORM_REALTIME_WS_ROUTE", "/ws/typo")
    with pytest.raises(runtime.RoleServiceError): runtime._isolated_ws_route()


def test_queue_metrics_are_added_only_for_isolated_derived_gateway():
    worker = {"consumed_total": 3}
    hub = {"consumer_queue_depth": 2, "consumer_queue_peak": 7}

    assert runtime._gateway_live_snapshot(worker, None) == worker
    assert runtime._gateway_live_snapshot(worker, hub) == {
        "consumed_total": 3,
        "consumer_queue_depth": 2,
        "consumer_queue_peak": 7,
    }


def test_layout_and_narrow_ingress_patch():
    entries = layout()
    assert len({e['port'] for e in entries}) == len({e['unit'] for e in entries}) == 6
    before = 'sentinel\n    location ~ ^/ws/(raw|l2-book|bars)$ {\n        proxy_pass http://old;\n    }\noriginal-ws-untouched'
    result = render_ingress(before)
    assert result.endswith('original-ws-untouched') and 'sentinel' in result
    for entry in entries:
        text = render_unit('[Unit]\nPartOf=data-platform-realtime.target\nRequires=other.service\n[Service]\n', 'a'*40, entry)
        assert 'PartOf=\n' in text and 'MemoryMax=2G' in text
        assert 'PartOf=data-platform' not in text and 'Requires=other.service' not in text
        assert f"DATA_PLATFORM_REALTIME_WS_ROUTE={entry['route']}" in text
        assert (
            "DATA_PLATFORM_REALTIME_WS_SUBSCRIPTION_CAPACITY=4096" in text
        ) is (entry["name"] == "bars")
        assert f"location = {entry['route']}" in result
    with pytest.raises(ValueError): render_ingress(result)


def test_dependency_removal_is_not_empty_override():
    text = '[Unit]\nPartOf=target\nBindsTo=other\nRequires=third\nBefore=fourth\nAfter=network.target\n[Service]\nCPUWeight=10000\n'
    assert strip_dependency_links(text) == '[Unit]\nAfter=network.target\n[Service]\nCPUWeight=10000\n'
