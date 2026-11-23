"""Keep deployed worker attribution without importing source changes."""
from dataclasses import replace
from time import perf_counter_ns,time_ns
from time import get_clock_info
import json
import pytest


@pytest.mark.skipif(get_clock_info("monotonic").implementation!=get_clock_info("perf_counter").implementation,
                   reason="deployed probe requires compatible Linux monotonic/perf clocks")
def test_deployed_worker_boundary_schema_and_market_output_survive(tmp_path,monkeypatch):
    from realtime.runtime import latency_attribution as legacy
    from realtime.runtime.live_stages import L2LiveWorker,QmtSourceLivePublisher
    from realtime.streaming.l2_fit import L2Fitter
    from realtime.tests.runtime.test_live_stages import Publisher,Subscriber,fact
    wall=time_ns()
    probe=legacy.AttributionProbe("l2-worker","s0-r0",tmp_path,wall-10**9,wall+60*10**9,boot_id="local-boot")
    raw=replace(fact(),received_at_utc_ns=wall,metadata={"received_at_mono_ns":perf_counter_ns()})
    source=Publisher();QmtSourceLivePublisher(source).publish(raw)
    outputs=[]
    for active in (False,True):
        monkeypatch.setattr(legacy,"_PROBE",probe if active else None)
        out=Publisher()
        worker=L2LiveWorker(subscriber=Subscriber(source.messages),publisher=out,fitter=L2Fitter(max_depth=10))
        worker.pump(max_messages=1)
        outputs.append([(m.binary_header,m.binary_payload) for m in out.messages])
    assert outputs[0]==outputs[1]
    assert probe.counts["observed"]==1
    probe.flush();probe.seal()
    status=json.loads((probe.root/"status.json").read_text())
    assert status["counter_snapshot_consistent"] is True
    assert status["counts"]["observed"]==1
    row=json.loads((probe.root/"trace-0001.jsonl").read_text().splitlines()[0])
    assert row["schema"]=="worker-fit-boundaries.v1"
    assert set(row["timestamps_ns"])=={"callback_enter","worker_decode_begin","worker_decode_end","normalize_end","fit_end","publish_end"}


def test_only_derived_l2_can_activate_old_probe(monkeypatch):
    from realtime.runtime import latency_attribution as legacy
    from realtime.runtime.hotpath_runtime import configure_worker_attribution
    seen=[]
    monkeypatch.setattr(legacy,"configure_from_env",lambda role,replica:seen.append((role,replica)) or "probe")
    for role in ("qmt-source","raw-worker","legacy-gateway","bar-worker","ws-gateway"):
        assert configure_worker_attribution(role,"r0") is None
    assert seen==[]
    assert configure_worker_attribution("l2-worker","s0-r0")=="probe"
    assert seen==[("l2-worker","s0-r0")]


def test_incompatible_clock_guard_is_not_weakened(tmp_path,monkeypatch):
    from types import SimpleNamespace
    from realtime.runtime import latency_attribution as legacy
    monkeypatch.setattr(legacy.time,"get_clock_info",lambda name:SimpleNamespace(implementation=name,resolution=1e-9))
    with pytest.raises(ValueError,match="clock_implementation_mismatch"):
        legacy.AttributionProbe("l2-worker","r0",tmp_path,1,2,boot_id="offline")
