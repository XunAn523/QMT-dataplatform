import json

from realtime.runtime.worker_latency import WorkerLatencyProbe, SlowEventFile


def observe(probe, elapsed, sequence=1):
    probe.observe(elapsed, identity={"symbol": "601318.SH", "source_sequence": sequence},
                  stages={"fit_ns": elapsed}, thread_cpu_ns=20, cpu_clock_valid=True)


def test_strict_boundary_and_bounded_evidence():
    probe = WorkerLatencyProbe(capacity=2)
    for sequence, elapsed in enumerate((999_999, 1_000_000, 1_000_001, 2_000_000), 1):
        observe(probe, elapsed, sequence)
    assert probe.snapshot()["worker_processing_samples_total"] == 4
    assert probe.snapshot()["worker_processing_ge_1ms_total"] == 3
    assert probe.snapshot()["worker_slow_evicted_total"] == 1
    evidence = probe.evidence()
    assert [e["source_sequence"] for e in evidence["events"]] == [3, 4]
    assert evidence["events"][-1]["thread_cpu_ns"] == 20
    assert evidence["events"][-1]["elapsed_minus_thread_cpu_ns"] == 1_999_980
    assert evidence["events"][-1]["stages_ns"] == {"fit_ns": 2_000_000}


def test_coarse_cpu_clock_is_not_used_for_attribution():
    probe = WorkerLatencyProbe()
    probe.observe(1_000_000, identity={}, stages={}, thread_cpu_ns=0, cpu_clock_valid=False)
    assert probe.evidence()["events"][0]["thread_cpu_ns"] is None
    assert probe.evidence()["events"][0]["elapsed_minus_thread_cpu_ns"] is None


def test_cold_snapshot_is_stable_while_hot_writer_advances():
    probe = WorkerLatencyProbe(capacity=1)
    observe(probe, 1_000_000, 1)
    before = probe.evidence()
    observe(probe, 2_000_000, 2)
    assert before["worker_processing_samples_total"] == 1
    assert before["worker_processing_ge_1ms_total"] == 1
    assert before["events"][0]["source_sequence"] == 1
    assert probe.evidence()["events"][0]["source_sequence"] == 2


def test_evidence_has_no_raw_payload_and_is_persisted_outside_observe(tmp_path):
    probe = WorkerLatencyProbe()
    observe(probe, 1_000_000)
    assert list(tmp_path.iterdir()) == []
    sink = SlowEventFile(tmp_path / "run.json")
    sink.write(probe.evidence())
    value = json.loads((tmp_path / "run.json").read_text())
    assert value["events"][0]["symbol"] == "601318.SH"
    assert "raw_payload" not in value["events"][0]
    assert value["pid"] > 0
    assert len(list(tmp_path.iterdir())) == 1


def test_real_worker_records_identity_and_keeps_metrics_bounded(monkeypatch):
    import realtime.runtime.live_stages as stages
    from realtime.tests.runtime.test_live_stages import Publisher, Subscriber, fact
    from realtime.streaming.l2_fit import L2Fitter
    ticks = iter((100, 200, 300, 400, 1_000_100))
    source = Publisher()
    stages.QmtSourceLivePublisher(source).publish(fact())
    monkeypatch.setattr(stages, "perf_counter_ns", lambda: next(ticks))
    worker = stages.L2LiveWorker(subscriber=Subscriber(source.messages),
                                publisher=Publisher(), fitter=L2Fitter(max_depth=10))
    worker.pump(max_messages=1)
    event = worker.latency_probe.evidence()["events"][0]
    assert event["elapsed_ns"] == 1_000_000
    assert event["source_sequence"] == 1
    assert event["feed_kind"] == "l2_quote"
    assert event["state_sizes"]["bid_levels"] >= 0
    assert event["processing_started_mono_ns"] == 100
    assert event["processing_finished_mono_ns"] == 1_000_100
    assert sum(event["stages_ns"].values()) == event["elapsed_ns"]
    assert worker.snapshot()["worker_processing_ge_1ms_total"] == 1
    assert len(worker.snapshot()) + 20 <= 96  # GC and process telemetry reserve
