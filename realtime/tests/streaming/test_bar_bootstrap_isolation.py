from realtime.streaming.contracts import StreamKind, SubscriptionRequest
from realtime.streaming.hub import RealtimeHub

DAY = 86_400_000_000_000


def request(periods=("1m", "5m")):
    return SubscriptionRequest(source_id="qmt", stream=StreamKind.BARS,
                               symbols=("688008.SH",), periods=periods)


def publish(hub, kind, label=None, period=None, identity="test"):
    payload = {"symbol": "688008.SH", "generation": 169}
    if label is not None:
        payload.update(bar_label_ns=label, period=period)
    hub.publish(source_id="qmt", stream=StreamKind.BARS, event_type=kind,
                payload=payload, published_at_utc_ns=label or 1, event_id=identity)


def drain(subscription):
    result = []
    while (message := subscription.try_next_message()) is not None:
        result.append(message)
    return result


def test_quarantine_is_live_evidence_not_bootstrap():
    hub = RealtimeHub()
    live = hub.subscribe(request())
    publish(hub, "bar.quarantined")
    assert drain(live)[0]["event_type"] == "bar.quarantined"
    assert drain(hub.subscribe(request())) == []
    assert not hub.has_current(request())
    assert hub.recent_bar_anomalies()[0]["event_type"] == "bar.quarantined"


def test_diagnostics_are_bounded_and_detached():
    hub = RealtimeHub(retention_capacity=2)
    for index in range(3):
        publish(hub, "bar.quarantined", identity=str(index))
    evidence = hub.recent_bar_anomalies()
    assert [item["event_id"] for item in evidence] == ["1", "2"]
    evidence[0]["payload"]["symbol"] = "changed"
    assert hub.recent_bar_anomalies()[0]["payload"]["symbol"] == "688008.SH"


def test_previous_day_other_period_is_not_current():
    hub = RealtimeHub()
    publish(hub, "bar.final", DAY, "5m")
    publish(hub, "bar.forming", 2 * DAY, "1m")
    seeded = drain(hub.subscribe(request()))
    assert [item["payload"]["bar_label_ns"] for item in seeded] == [2 * DAY]
    assert not hub.has_current(request(("5m",)))
    assert len(hub.current_payloads(source_id="qmt", stream=StreamKind.BARS,
                                   symbols=("688008.SH",))) == 1


def test_old_final_is_delivered_but_does_not_replace_new_root():
    hub = RealtimeHub()
    live = hub.subscribe(request())
    publish(hub, "bar.forming", 2 * DAY, "1m")
    publish(hub, "bar.final", DAY, "1m")
    assert len(drain(live)) == 2
    assert drain(hub.subscribe(request()))[0]["payload"]["bar_label_ns"] == 2 * DAY


def test_gap_evidence_stays_visible():
    hub = RealtimeHub()
    publish(hub, "bar.gap")
    assert drain(hub.subscribe(request()))[0]["event_type"] == "bar.gap"


def test_restored_quarantine_does_not_seed_new_subscriber():
    hub = RealtimeHub()
    hub.remember({"source_id": "qmt", "stream": "bars", "event_type": "bar.quarantined",
                  "payload": {"symbol": "688008.SH"}})
    assert not hub.has_current(request())
    assert len(hub.recent_bar_anomalies()) == 1
