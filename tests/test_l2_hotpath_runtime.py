import json
import os
from types import SimpleNamespace
import pytest
from realtime.runtime.hotpath_runtime import load_profile,worker_timing,gateway_timing,numeric_metrics,persist_snapshot
from realtime.runtime.hotpath_probe import WorkerHotpathProbe,GatewayHotpathProbe

SHA="a"*40


def profile(tmp_path,**overrides):
    path=tmp_path/"profile.json"
    value=dict(schema="l2-hotpath-runtime.v1",release=SHA,root="/dev/shm/data-platform-l2-hotpath/"+SHA,
               capacity=4096,producers={"l2-s0-r0":SHA,"l2-s0-r1":SHA})
    value.update(overrides)
    path.write_text(json.dumps(value))
    return path


def test_default_disabled_needs_no_file_or_credentials(monkeypatch):
    monkeypatch.delenv("DATA_PLATFORM_L2_HOTPATH_PROFILE",raising=False)
    with worker_timing(SimpleNamespace(),"l2-s0-r0") as worker: assert worker is None
    with gateway_timing() as gateway: assert gateway is None
    assert numeric_metrics(None)=={}
    persist_snapshot(None)


@pytest.mark.parametrize("change", [dict(release="b"*40),dict(root="/var/lib/data-platform/realtime"),
    dict(capacity=65537),dict(producers={"source":SHA}),dict(producers={"l2-s0-r0":"b"*40})])
def test_runtime_profile_rejects_expansion_and_mixed_release(tmp_path,change):
    with pytest.raises(ValueError): load_profile(profile(tmp_path,**change),SHA)


def test_valid_profile_and_cold_snapshot_bounded_failure(tmp_path,monkeypatch):
    assert load_profile(profile(tmp_path),SHA)["capacity"]==4096
    probe=WorkerHotpathProbe(replica="r0")
    probe.snapshot_path=tmp_path/"stats.json"
    persist_snapshot(probe)
    assert json.loads(probe.snapshot_path.read_text())["samples"]==0
    probe._next_dump=0
    monkeypatch.setattr("realtime.runtime.hotpath_runtime.os.replace",lambda *a: (_ for _ in ()).throw(OSError("read only")))
    persist_snapshot(probe)
    assert probe.persist_errors==1
    assert json.loads(probe.snapshot_path.read_text())["samples"]==0
    assert set(p.name for p in tmp_path.iterdir())=={"profile.json","stats.json"}


def test_gateway_inflight_snapshot_is_not_complete():
    probe=GatewayHotpathProbe()
    probe._revision=1
    assert probe.snapshot()["counter_snapshot_consistent"] is False


def test_pending_identity_budget_is_independent_from_detail_ring():
    probe=GatewayHotpathProbe(capacity=1)
    message=SimpleNamespace(producer_replica_id="r0",producer_boot_epoch="b"*32,received_mono_ns=100)
    for i in range(140):
        probe.received(dict(event_id=str(i),payload={"trigger_event_id":"t"}),message)
    probe.before_send(dict(event_id="0"),200)
    assert probe.snapshot()["pending_evicted"]==0
    assert probe.snapshot()["invalid"]==0
    with pytest.raises(ValueError): GatewayHotpathProbe(pending_capacity=8193)


@pytest.mark.skipif(os.name!="posix",reason="Linux timing mmap/flock binding")
def test_worker_gateway_binding_uses_exact_publisher_boot(tmp_path,monkeypatch):
    import realtime.runtime.hotpath_runtime as runtime
    from realtime.tests.runtime.test_live_stages import fact
    configured=dict(root=str(tmp_path),capacity=128,release=SHA,boot_id="local-test-boot",
                    producers={"l2-s0-r0":SHA,"l2-s0-r1":SHA})
    monkeypatch.setattr(runtime,"_active_profile",lambda:configured)
    publisher=SimpleNamespace(producer_boot_epoch="b"*32)
    with worker_timing(publisher,"l2-s0-r0") as worker:
        worker.begin(SimpleNamespace(received_mono_ns=100),110)
        worker.identity(fact())
        worker.record_output(1,dict(source_sequence=fact().source_sequence,trigger_event_id="t"))
        with gateway_timing() as gateway:
            gateway.received(dict(event_id="event",payload={"trigger_event_id":"t"}),
                SimpleNamespace(received_mono_ns=200,producer_replica_id="l2-s0-r0",producer_boot_epoch="b"*32,sequence=1))
            gateway.before_send(dict(event_id="event"),999999)
            assert gateway.snapshot()["public_samples"]==1
            assert gateway.snapshot()["public_missing"]==0
            persist_snapshot(gateway)
            persist_snapshot(worker)
            assert gateway.snapshot_path.is_file() and worker.snapshot_path.is_file()
