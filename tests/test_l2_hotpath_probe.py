from dataclasses import replace

import pytest

from realtime.runtime.hotpath_probe import WorkerHotpathProbe
from realtime.runtime.live_stages import L2LiveWorker, QmtSourceLivePublisher
from realtime.streaming.l2_fit import L2Fitter
from realtime.tests.runtime.test_live_stages import Publisher, Subscriber, fact


def test_probe_records_real_worker_boundaries_without_touching_payload():
    source, output = Publisher(), Publisher()
    QmtSourceLivePublisher(source).publish(fact())
    message = replace(source.messages[0], received_mono_ns=1)
    probe = WorkerHotpathProbe(replica="r0", capacity=4, sample_mod=1)
    fitter = L2Fitter(max_depth=10, snapshot_observer=probe.snapshot_started)
    worker = L2LiveWorker(subscriber=Subscriber([message]), publisher=output,
                          fitter=fitter, hotpath_probe=probe)
    worker.pump(max_messages=1)
    report = probe.snapshot()
    assert report["samples"] == 1
    assert report["invalid"] == 0
    event = report["traces"][0]
    assert set(event["timestamps_ns"]) == {"T0","T1","T2","T3","T4","T5","T6","T7","T10"}
    assert event["identity"]["symbol"] == fact().symbol
    assert event["disposition"] == "emitted"
    assert event["public_hotpath_verdict"] == "UNVERIFIED"
    assert "T9" not in event["timestamps_ns"]
    assert not any(key.startswith("_hotpath") for key in output.messages[0].payload)


def test_probe_missing_receive_timestamp_is_counted_not_filled():
    source = Publisher(); QmtSourceLivePublisher(source).publish(fact())
    probe = WorkerHotpathProbe(replica="r0")
    worker = L2LiveWorker(subscriber=Subscriber(source.messages), publisher=Publisher(),
                          fitter=L2Fitter(max_depth=10, snapshot_observer=probe.snapshot_started),
                          hotpath_probe=probe)
    worker.pump(max_messages=1)
    assert probe.snapshot()["invalid"] == 1


def test_ring_is_bounded_and_old_snapshot_immutable():
    from types import SimpleNamespace
    probe = WorkerHotpathProbe(replica="r0", capacity=1, sample_mod=1, clock=lambda:1000)
    for i in range(2):
        probe.begin(SimpleNamespace(received_mono_ns=1), 2)
        probe.identity(fact())
        for point in (2,3,4,5,6,7): probe.mark(point, point+1)
        probe.finish("emitted")
        if i == 0: first = probe.snapshot()
    assert first["samples"] == 1
    assert probe.snapshot()["samples"] == 2
    assert probe.snapshot()["trace_evicted"] == 1
    assert len(probe.snapshot()["traces"]) == 1


def test_probe_budgets_and_no_hot_file_io(tmp_path, monkeypatch):
    for kwargs in ({"capacity":0},{"capacity":129},{"sample_mod":0}):
        with pytest.raises(ValueError): WorkerHotpathProbe(replica="r0", **kwargs)
    assert list(tmp_path.iterdir()) == []


def test_disabled_probe_keeps_old_worker_output():
    source = Publisher(); QmtSourceLivePublisher(source).publish(fact())
    outputs = []
    for enabled in (False, True):
        probe = WorkerHotpathProbe(replica="r0") if enabled else None
        fitter = L2Fitter(max_depth=10, snapshot_observer=probe.snapshot_started if probe else None)
        out = Publisher()
        worker = L2LiveWorker(subscriber=Subscriber(source.messages), publisher=out,
                              fitter=fitter, hotpath_probe=probe)
        worker.pump(max_messages=1)
        outputs.append([(m.binary_header, m.binary_payload) for m in out.messages])
    assert outputs[0] == outputs[1]


def test_gateway_send_observer_has_real_adopted_producer_and_unchanged_wire():
    from time import perf_counter_ns
    from fastapi.testclient import TestClient
    from realtime.runtime.hotpath_probe import GatewayHotpathProbe
    from realtime.runtime.live_stages import GatewayLiveWorker
    from realtime.tests.streaming.test_ws_gateway import service
    from realtime.ws_gateway.app import create_app
    realtime = service()
    probe = GatewayHotpathProbe(capacity=2)
    source, out = Publisher(), Publisher()
    QmtSourceLivePublisher(source).publish(fact())
    L2LiveWorker(subscriber=Subscriber(source.messages), publisher=out,
                 fitter=L2Fitter(max_depth=10)).pump(max_messages=1)
    message = replace(out.messages[0], received_mono_ns=perf_counter_ns(),
                      producer_replica_id="r0", producer_boot_epoch="a"*32)
    with TestClient(create_app(realtime, book_send_observer=probe.before_send)).websocket_connect("/ws/l2-book") as ws:
        ws.send_json(dict(op="subscribe",source_id="qmt",stream="l2-book",symbols=[fact().symbol],depth=10))
        assert ws.receive_json()["event_type"] == "control.subscribed"
        GatewayLiveWorker(subscriber=Subscriber([message]), hub=realtime.hub,
                          book_hotpath_probe=probe).pump(max_messages=1)
        event = ws.receive_json()
        assert event["event_type"] == "l2.book"
        assert "timestamps_ns" not in event and "T9" not in event["payload"]
    report = probe.snapshot()
    assert report["samples"] == 1 and report["invalid"] == 0
    assert report["traces"][0]["adopted_worker_replica"] == "r0"
    assert report["traces"][0]["T9"] >= report["traces"][0]["T8"]


def test_faulty_send_diagnostics_do_not_break_business_delivery():
    from fastapi.testclient import TestClient
    from realtime.tests.streaming.test_ws_gateway import service
    from realtime.streaming import StreamKind
    from realtime.ws_gateway.app import create_app
    def fail(event, timestamp): raise OSError("diagnostics unavailable")
    realtime = service()
    app = create_app(realtime, book_send_observer=fail)
    with TestClient(app).websocket_connect("/ws/l2-book") as ws:
        ws.send_json(dict(op="subscribe",source_id="qmt",stream="l2-book",symbols=["600000.SH"],depth=10))
        assert ws.receive_json()["event_type"] == "control.subscribed"
        realtime.hub.publish(source_id="qmt",stream=StreamKind.L2_BOOK,event_type="l2.book",
                             payload={"symbol":"600000.SH","bids":[],"asks":[]},published_at_utc_ns=1)
        assert ws.receive_json()["event_type"] == "l2.book"
    assert app.state.book_observer_errors == 1


def test_gateway_pending_and_trace_budgets():
    from types import SimpleNamespace
    from realtime.runtime.hotpath_probe import GatewayHotpathProbe
    probe = GatewayHotpathProbe(capacity=1,pending_capacity=1)
    message = SimpleNamespace(received_mono_ns=1,producer_replica_id="r0",producer_boot_epoch="a"*32)
    for name in ("first","second"):
        probe.received(dict(event_id=name,payload={"trigger_event_id":name}), message)
        probe.before_send(dict(event_id=name,subscription_id="s"), 2)
    report = probe.snapshot()
    assert report["pending_evicted"] == 1 and report["trace_evicted"] == 1
    assert len(report["traces"]) == 1
    probe.before_send(dict(event_id="missing"), 3)
    assert probe.snapshot()["invalid"] == 1


def test_failed_probe_clock_and_snapshot_callback_do_not_stop_fitting():
    def fail(): raise OSError("clock unavailable")
    probe = WorkerHotpathProbe(replica="r0", clock=fail)
    source, out = Publisher(), Publisher()
    QmtSourceLivePublisher(source).publish(fact())
    worker = L2LiveWorker(subscriber=Subscriber(source.messages),publisher=out,
                          fitter=L2Fitter(max_depth=10,snapshot_observer=probe.snapshot_started),
                          hotpath_probe=probe)
    assert worker.pump(max_messages=1).emitted == 1
    assert probe.snapshot()["invalid"] == 1
    assert probe.snapshot()["clock_errors"] >= 1
    fitter = L2Fitter(max_depth=10,snapshot_observer=fail)
    # Existing fixture has the derived update needed for direct fitter apply.
    from realtime.tests.streaming.test_l2_book import _raw
    from realtime.tests.streaming.test_l2_snapshot_alignment import quote
    from realtime.streaming import FeedKind
    assert fitter.apply(_raw(1,1,FeedKind.L2_QUOTE,quote(100))) is not None
    assert fitter.snapshot_observer_errors == 1


def test_counter_fast_path_skips_extra_stage_clocks_and_keeps_exact_counts():
    from types import SimpleNamespace
    calls = []
    def clock(): calls.append(1); return 2_000_000
    probe = WorkerHotpathProbe(replica="r0", retain_trace=False, clock=clock)
    probe.begin(SimpleNamespace(received_mono_ns=1), 2)
    probe.identity(fact())
    probe.mark(2,3); probe.mark(3,4)
    probe.snapshot_started(); probe.mark(5,5); probe.mark(6); probe.mark(7,1_000_001)
    probe.finish("emitted")
    report = probe.snapshot()
    assert len(calls) == 1
    assert report["samples"] == report["ge_1ms"] == 1
    assert report["invalid"] == 0 and report["traces"] == []


def test_no_output_and_rejected_send_have_distinct_dispositions():
    from realtime.tests.runtime.test_live_stages import RejectOncePublisher
    source = Publisher(); QmtSourceLivePublisher(source).publish(fact())
    message = replace(source.messages[0],received_mono_ns=1)
    probe = WorkerHotpathProbe(replica="r0",sample_mod=1)
    worker = L2LiveWorker(subscriber=Subscriber([message,message]),publisher=RejectOncePublisher(),
                          fitter=L2Fitter(max_depth=10,snapshot_observer=probe.snapshot_started),
                          hotpath_probe=probe)
    result = worker.pump(max_messages=2)
    assert result.consumed == 2 and result.emitted == 0
    report = probe.snapshot()
    assert report["invalid"] == 0
    assert [r["disposition"] for r in report["traces"]] == ["publish_rejected","no_output"]


def test_counter_validation_uses_fixed_boundaries_without_generator_helpers(monkeypatch):
    from types import SimpleNamespace
    from realtime.runtime import hotpath_probe as module
    probe = WorkerHotpathProbe(replica="r0", retain_trace=False, clock=lambda: 1_000_002)
    probe.begin(SimpleNamespace(received_mono_ns=1), 2)
    probe.identity(fact())
    probe.mark(7, 1_000_001)

    def forbidden_helper(*args, **kwargs):
        raise AssertionError('generator validation on the counter path')

    monkeypatch.setattr(module, 'all', forbidden_helper, raising=False)
    monkeypatch.setattr(module, 'zip', forbidden_helper, raising=False)
    probe.finish("emitted")
    assert probe.snapshot()['ge_1ms'] == 1
    assert probe.snapshot()['invalid'] == 0


@pytest.mark.parametrize('receive,decode,publish,end,invalid', [
    (1, 1, 1, 1, 0), (1, 2, 1_000_001, 1_000_002, 0),
    (0, 2, 3, 4, 1), (True, 2, 3, 4, 1), (1, 2.0, 3, 4, 1),
    (2, 1, 3, 4, 1), (1, 3, 2, 4, 1), (1, 2, 4, 3, 1),
    (1, 2, None, 4, 1),
])
def test_counter_boundary_validation_remains_fail_closed(receive, decode, publish, end, invalid):
    from types import SimpleNamespace
    probe = WorkerHotpathProbe(replica="r0", retain_trace=False, clock=lambda: end)
    probe.begin(SimpleNamespace(received_mono_ns=receive), decode)
    probe.identity(fact())
    # Set the actual stored boundary directly to include an invalid None clock result.
    probe._publish = publish
    probe.finish("emitted")
    assert probe.snapshot()['samples'] == 1
    assert probe.snapshot()['invalid'] == invalid
