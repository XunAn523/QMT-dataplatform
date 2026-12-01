"""Development pressure and exact batching contracts through the P5 entry point."""

import json
import os
from pathlib import Path
from time import perf_counter_ns

import httpx
import pytest

from realtime.fit_archive.records import canonical, digest
from realtime.runtime.fact_codec import encode_fact
from realtime.split_runtime.l2_book_policy import L2BookPolicy
from realtime.standalone.config import load
from realtime.standalone.native import NativeFailure, NativeProcess
from realtime.standalone.runtime import Standalone
from realtime.standalone.telemetry import Histogram
from verification.native.p5.test_standalone import (AUTH, EXTRA, NS, START, SYMBOL, available,
                                                      launch, profile, quoted, replay_frames)
from verification.native.p6.workload import configuration, symbols, workload
from verification.native.p6.observe import collect, sample_process

ROOT = Path(__file__).resolve().parents[3]


def executable():
    root = os.environ.get("QMT_P5_NATIVE_BIN", ROOT / "build/native-windows-release/Release")
    return Path(root) / "qmt-l2-replay.exe"


def native(commands, *, batched):
    runner = NativeProcess(executable(), "--fit-service-trace")
    try:
        assert runner.call(configuration(symbols(2)))["result"] is True
        out = []
        for chunk in commands:
            out.extend(runner.call_many(chunk) if batched else [runner.call(item) for item in chunk])
        return out
    finally:
        runner.close()


def test_batch_exact_with_rejection_duplicate_and_gap_barrier():
    steps = list(workload(symbols(2), 6))
    duplicate = steps[1]
    step_with_mapping_failure = dict(steps[4], mapping="failed")
    chunks = [steps[:2] + [duplicate], [steps[2], steps[3], step_with_mapping_failure],
              [dict(op="gap", symbol=symbols(2)[1], reason="TEST_GAP", now=START+NS)], steps[5:]]
    one = native(chunks, batched=False)
    assert native(chunks, batched=True) == one
    assert one[2]["result"]["outcome"] == "duplicate"
    assert any(row["result"]["outcome"] == "gap" for row in one)


def test_native_batch_fails_closed_on_control_or_mixed_epoch():
    engine = NativeProcess(executable(), "--fit-service-trace")
    try:
        engine.call(configuration(symbols(2)))
        first, second = list(workload(symbols(2), 1))
        second = dict(second, input=dict(second["input"], source_generation=2))
        with pytest.raises(NativeFailure):
            engine.call_many([first, second])
    finally:
        engine.close()


def test_histogram_is_bounded_and_has_honest_upper_percentile():
    h = Histogram()
    assert h.snapshot()["p99_upper_ns"] is None
    samples = [0, 3, 9, 12, 25, 110, 289]
    for value in samples:
        h.observe(value)
    out = h.snapshot()
    assert out["count"] == len(samples) and out["max_ns"] == max(samples)
    assert 12 <= out["p50_upper_ns"] <= 15
    assert out["p99_upper_ns"] == max(samples)


def test_large_unverified_policy_is_explicit_and_preserves_legacy_cap():
    with pytest.raises(ValueError):
        L2BookPolicy.unverified(symbols(101))
    policy = L2BookPolicy.unverified(symbols(6600), scope_limit=6600)
    assert len(policy.symbols) == 6600 and not policy.can_increment(policy.symbols[-1])


@pytest.mark.skipif(os.name != "nt", reason="Windows development gate")
def test_resource_sampler_observes_real_process():
    usage = sample_process(os.getpid())
    assert usage["rss_bytes"] > 0 and usage["private_bytes"] > 0 and usage["cpu_seconds"] >= 0


def test_worker_fault_revokes_old_source_evidence_without_status_refresh(tmp_path):
    cfg = profile(tmp_path, port=8123, input_frames=[])
    config = tmp_path / "standalone.json"
    config.write_bytes(canonical(cfg))
    runtime = Standalone(load(config), ("unused", "unused"))
    runtime.source_ready = True
    runtime.pool.status("l1", True, plan_verified=True)
    runtime.pool.status("l2", True, plan_verified=True)
    runtime.pool.publish("l2_quote", {"symbol": SYMBOL})

    def fail():
        raise RuntimeError("fixture owner fault")

    thread = runtime._thread("source", fail)
    thread.join(2)
    assert not thread.is_alive() and runtime.failure == "source:RuntimeError"
    assert runtime.stop.is_set() and not runtime.source_ready
    assert not runtime.pool.plans and not runtime.pool.sources and not runtime.pool.values


def pressure_frames(rate, events=384):
    l1 = [row for row in replay_frames()
          if row["kind"] == "fact" and row["fact"]["feed_kind"] == "l1_tick"]
    records = l1[:2]
    for n in range(events):
        fact = quoted(100+n, 3, n//2+1, symbol=(SYMBOL, EXTRA)[n % 2])
        records.append(dict(kind="fact", fact=encode_fact(fact), now_ns=START+4*NS))
    records += l1[2:]
    rows = [dict(row, arrival_offset_ns=n*NS//rate) for n, row in enumerate(records)]
    return [dict(kind="wait", milliseconds=350), *rows, dict(kind="barrier")]


def sample_for(report, name):
    path = os.environ.get("QMT_P6_TRIAL_DIR")
    if path:
        (Path(path) / name).write_bytes(canonical(report) + b"\n")


@pytest.mark.parametrize(("tag", "rate", "batch"), [
    ("1x", 800, 16), ("2x", 1600, 16), ("2x_scalar", 1600, 1),
])
def test_open_loop_full_chain(launch, tmp_path, tag, rate, batch):
    planned = pressure_frames(rate)
    cfg = profile(tmp_path, port=os.environ["QMT_FIT_CH_PORT"], input_frames=planned)
    cfg["queue_capacity"] = 1024
    cfg["tuning"] = {"l2_batch_rows": batch, "replay_drain_seconds": 40}
    _, base, _ = launch(cfg)
    route = "/api/v1/realtime/l2/history/snapshots"
    expected = 385
    query_ns = []
    with httpx.Client(base_url=base, timeout=8, headers=AUTH) as client:
        polled = 0

        def visible():
            nonlocal polled
            started = perf_counter_ns()
            reply = client.post(route)
            query_ns.append(perf_counter_ns() - started)
            polled += 1
            if reply.status_code != 200:
                return None
            data = reply.json()
            prefix = data["coverage"][0]["queryable_prefix"] if data["coverage"] else 0
            if prefix == expected:
                return data
            client.delete(route + "/" + data["snapshot"])
            return None

        final = available(visible, seconds=55)
        try:
            state = available(lambda: client.get("/api/v1/realtime/status").json(),
                              check=lambda x: x.get("replay_complete"), seconds=45)
        except AssertionError as exc:
            diagnostic = client.get("/api/v1/realtime/status").json()
            raise AssertionError({key: diagnostic.get(key) for key in ("failure", "l1", "archive_error")}) from exc
        coverage = final["coverage"][0]
        assert state["failure"] is None
        assert state["counters"]["l2_accepted"] == state["counters"]["l2_processed"] == expected-1
        assert state["l2_queue"]["rejected_total"] == state["archive"]["dropped"] == 0
        assert state["timings"]["replay_lateness"]["count"] == expected+3
        assert coverage["complete_queryable_prefix"] == expected and not coverage["gaps"]
        url = route + "/" + final["snapshot"]
        row_count, cursor, hashes = 0, None, []
        while True:
            params = dict(table="fit_records", limit=64)
            if cursor is not None:
                params["after"] = json.dumps(cursor)
            begun = perf_counter_ns()
            page = client.get(url, params=params)
            query_ns.append(perf_counter_ns() - begun)
            page.raise_for_status()
            value = page.json()
            for row in value["rows"]:
                body = row["body"]
                if row["seq"] != 1:
                    outputs = body["outputs"]
                    for output in outputs:
                        output["book"].pop("book_epoch", None)
                    hashes.append(digest([body["request"], body["decision"], outputs]))
            row_count += len(value["rows"])
            cursor = value["after"]
            if cursor is None:
                break
        assert row_count == expected and len(hashes) == expected-1
        client.delete(url)
        bars = client.get("/api/v1/realtime/bars/history", params={"symbols": SYMBOL,
                          "allow_incomplete": "true"}).json()
        assert [row["bar_label_ns"] for row in bars["bars"]] == [START, START+60*NS, START+120*NS]
        assert bars["bars"][1]["volume"] == 1.35
        sample_for(dict(rate=rate, batch=batch, planned_records=expected+3, archive_rows=row_count,
                        archive_complete_prefix=coverage["complete_queryable_prefix"],
                        l2_results_sha256=digest(hashes), counters=state["counters"],
                        l2_queue=state["l2_queue"], archive=state["archive"],
                        timings=state["timings"], snapshot_requests=polled, http_samples_ns=query_ns,
                        l1_pending=state["l1"]["pending_minutes"]), tag + ".json")
        if tag == "1x":
            directory = Path(os.environ.get("QMT_P6_TRIAL_DIR", tmp_path))
            observed = collect(base, AUTH["Authorization"][7:], [os.getpid()], directory / "short_soak.jsonl",
                               disk=tmp_path, seconds=2, interval=1)
            assert observed["samples"] >= 2 and observed["missed_or_unhealthy"] == 0
            assert observed["t08_duration"] == "UNVERIFIED"
            sample_for(observed, "short_soak_summary.json")
