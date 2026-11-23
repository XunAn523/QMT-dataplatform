import json

import pytest

from scripts.verify import analyze_l2_hotpath as a


def row(elapsed=800, sequence=1):
    points = {f"T{i}": 10**16 + i * 50 for i in range(11)}
    points["T9"] = points["T0"] + elapsed
    return dict(schema="l2-hotpath-trace.v1", clock="server_monotonic_ns",
                boot_id="boot", worker_boot_id="boot", gateway_boot_id="boot",
                worker_pid=2, gateway_pid=3, worker_replica="r0",
                source_id="qmt", source_session_id="session", source_generation=1,
                source_sequence=sequence, feed_sequence=sequence, symbol="600900.SH",
                feed_kind="l2_order", trigger_event_id=str(sequence),
                start_wall_ns=10**18, end_wall_ns=10**18+elapsed,
                timestamps_ns=points, adopted_worker_replica="r0")


def population(count=1, violations=0):
    return dict(replica="r0", boot_id="boot", worker_pid=2,
                window_start_ns=10**18-1, window_end_ns=10**18+10**9,
                scope="T9-T0", generation="same-window",
                before=dict(generation="same-window", samples=0, ge_1ms=0, invalid=0, observation_drop=0),
                after=dict(generation="same-window", samples=count, ge_1ms=violations, invalid=0, observation_drop=0),
                window_max_ns=1_000_000 if violations else 800,
                output_digest="a"*64, witness_digest="a"*64, witness_count=count,
                witness_kind="independent_gateway_send_identity_ledger")


def analyze(rows, populations=()):
    return a.analyze(rows, replicas=["r0"], window_start_ns=10**18-1,
                     window_end_ns=10**18+10**9, populations=populations, minimum_samples=1)


@pytest.mark.parametrize("ns,verdict", [(999999,"PASS"),(1000000,"FAIL"),(1000001,"FAIL")])
def test_exact_total_boundary_and_population_separation(ns, verdict):
    report = analyze([row(ns)])
    assert report["trace_verdict"] == verdict
    assert report["full_population_verdict"] == "UNVERIFIED"
    assert report["per_replica"]["r0"]["public_hotpath"]["max_ns"] == ns


def test_substages_pass_but_total_fails():
    value = row(1_200_000)
    for i in range(10):
        value["timestamps_ns"][f"T{i}"] = 10**16 + i * 133_334
    value["timestamps_ns"]["T10"] = value["timestamps_ns"]["T7"] + 10
    assert analyze([value])["trace_verdict"] == "FAIL"


@pytest.mark.parametrize("point", ["T0", "T9"])
def test_missing_boundary_never_filled(point):
    value = row(); del value["timestamps_ns"][point]
    with pytest.raises(a.InvalidTrace, match="timestamp"):
        analyze([value])


@pytest.mark.parametrize("field,value", [("worker_boot_id","other"),
    ("gateway_boot_id","other"),("adopted_worker_replica","r1"),
    ("source_sequence",True),("feed_sequence",0),("worker_pid",0)])
def test_identity_and_clock_checks(field, value):
    item = row(); item[field] = value
    with pytest.raises(a.InvalidTrace): analyze([item])


def test_receive_may_precede_sender_return_and_service_end_not_gateway_ordered():
    value = row()
    value["timestamps_ns"]["T7"] = value["timestamps_ns"]["T8"] + 10
    value["timestamps_ns"]["T10"] = value["timestamps_ns"]["T7"] + 10
    result = analyze([value])
    assert result["trace_verdict"] == "PASS"
    assert "network_ns" not in result["per_replica"]["r0"]


def test_duplicates_and_generation_mixing_rejected():
    with pytest.raises(a.InvalidTrace, match="duplicate"): analyze([row(), row()])
    second = row(sequence=2); second["worker_pid"] = 4
    with pytest.raises(a.InvalidTrace, match="generation"): analyze([row(), second])


def test_sample_pass_cannot_hide_population_failure():
    result = analyze([row()], [population(count=100, violations=1)])
    assert result["trace_verdict"] == "PASS"
    assert result["full_population_verdict"] == "FAIL"


@pytest.mark.parametrize("mutation", ["counter_reset","missing_replica","no_witness",
                                      "bad_digest","invalid","observation_drop","bad_max","generation_change"])
def test_incomplete_population_is_not_pass(mutation):
    p = population()
    if mutation == "counter_reset": p["before"]["samples"] = 2
    elif mutation == "missing_replica": p["replica"] = "r1"
    elif mutation == "no_witness": p.pop("witness_count")
    elif mutation == "bad_digest": p["witness_digest"] = "b"*64
    elif mutation in ("invalid","observation_drop"): p["after"][mutation] = 1
    elif mutation == "generation_change": p["after"]["generation"] = "other"
    else: p["window_max_ns"] = 1_000_000
    assert analyze([row()], [p])["full_population_verdict"] == "UNVERIFIED"


def test_complete_population_can_pass_but_not_g00():
    result = analyze([row()], [population()])
    assert result["full_population_verdict"] == "PASS"
    assert result["g00_pass_receipt_created"] is False


def test_window_excludes_crossing_event_and_no_data_is_unverified():
    item = row(); item["end_wall_ns"] = 10**18+10**9
    assert analyze([item])["excluded_outside_window"] == 1
    assert analyze([])["trace_verdict"] == "UNVERIFIED"


def test_slow_record_retention_is_bounded():
    report = analyze([row(1_000_000, i) for i in range(1, 150)])
    assert len(report["slow_events"]) == 128
    assert report["per_replica"]["r0"]["public_hotpath"]["ge_1ms"] == 149


def test_cli_legacy_schema_remains_unverified_and_output_is_not_overwritten(tmp_path):
    source = tmp_path / "trace.jsonl"
    source.write_text(json.dumps({"schema":"server-fit-trace.v1"}), encoding="utf-8")
    target = tmp_path / "result.json"
    args = ["--input", str(source), "--output", str(target),
            "--start","2026-10-21T09:15:00+08:00", "--end","2026-10-21T11:30:00+08:00",
            "--replicas","r0"]
    assert a.main(args) == 2
    assert json.loads(target.read_text())["overall"] == "UNVERIFIED"
    before = target.read_bytes()
    with pytest.raises(a.InvalidTrace, match="new_output"):
        a.main(args)
    assert target.read_bytes() == before
