from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from scripts.verify import accept_g02_g04_original_feeds as original
from scripts.verify import serial_acceptance as serial


RELEASE = "a" * 40


def l2_snapshot():
    record = {"lastPrice": 10.0, "bidPrice": [9.9], "askPrice": [10.1],
              "bidVol": [100], "askVol": [200], "vendor": {"preserved": True}}
    entry = {"symbol": original.SYMBOL, "source_policy": "l2_strict", "selected_source": "L2",
             "records": [record], "orderbook": record, "bids": [], "asks": []}
    return {"contract_version": "qmt_l2_ws.v1", "type": "l2_snapshot", "period": "l2quote",
            "source": "qmt_l2_subscribe", "strict_l2": True, "partial": False,
            "data": {original.SYMBOL: entry}, original.SYMBOL: entry}


def subscribed(stage):
    return {"contract_version": "qmt_l2_ws.v1", "type": "subscribed", "period": stage.period,
            "source": "qmt_l2_subscribe", "symbols": [original.SYMBOL], "history_replay": False,
            "server_ts": 1, "server_ts_ns": 2}


def batch(stage):
    return {"contract_version": "qmt_l2_ws.v1", "type": stage.business_type,
            "period": stage.period, "source": "qmt_l2_subscribe", "symbol": original.SYMBOL,
            "producer_epoch": "epoch", "native_callback_seq": 10, "period_callback_seq": 9,
            "symbol_period_seq": 8, "callback_id": "callback", "event_id": "event",
            "qmt_callback_received_ts_ns": 10, "server_received_ts_ns": 11,
            "server_send_ts_ns": 12, "source_ts_first_ms": 1, "source_ts_last_ms": 2,
            "record_count": 2, "records": [{"id": 1}, {"id": 2}]}


def profile(stage):
    value = original.stage_profile_template(stage)
    value.update(trade_date="2026-10-19", approval_reference="fixture",
                 start="2026-10-19T09:15:00+08:00", end="2026-10-19T11:30:00+08:00",
                 predecessor_receipt_sha256="b" * 64)
    for target in value["targets"]:
        if target["role"].startswith("replica"):
            target["expected_release"] = RELEASE
    value["targets"][-1]["url"] = f"wss://approved.example{stage.route}?symbols={original.SYMBOL}"
    return value


def test_g02_snapshot_contract_and_alias():
    stage = original.STAGES["G02"]
    assert original.validate_original_event(stage, l2_snapshot(), first=True) == "l2_snapshot"
    value = l2_snapshot(); value[original.SYMBOL] = {"different": True}
    with pytest.raises(ValueError, match="l2_quote_alias"):
        original.validate_original_event(stage, value, first=True)
    value = l2_snapshot(); value["data"][original.SYMBOL]["orderbook"] = {"different": True}
    with pytest.raises(ValueError, match="l2_quote_last_record"):
        original.validate_original_event(stage, value, first=True)


@pytest.mark.parametrize("stage_id", ["G03", "G04"])
def test_batch_routes_require_ack_then_complete_records(stage_id):
    stage = original.STAGES[stage_id]
    assert original.validate_original_event(stage, subscribed(stage), first=True) == "subscribed"
    assert original.validate_original_event(stage, batch(stage), first=False) == stage.business_type
    value = batch(stage); value["record_count"] = 1
    with pytest.raises(ValueError, match="batch_records"):
        original.validate_original_event(stage, value, first=False)
    value = subscribed(stage); value["history_replay"] = True
    with pytest.raises(ValueError, match="subscription_contract"):
        original.validate_original_event(stage, value, first=True)


def test_control_stops_and_heartbeat_never_counts_as_initial():
    stage = original.STAGES["G03"]
    with pytest.raises(ValueError, match="explicit_gap_or_degradation"):
        original.validate_original_event(stage, {"event_type": "transport_degraded"}, first=False)
    with pytest.raises(ValueError, match="first_frame_heartbeat"):
        original.validate_original_event(stage, {"type": "heartbeat"}, first=True)


@pytest.mark.parametrize("stage_id,port,unit", [
    ("G02", 28803, "data-platform-original-l2quote-0.service"),
    ("G03", 28805, "data-platform-original-order-0.service"),
    ("G04", 28807, "data-platform-original-transaction-0.service"),
])
def test_templates_freeze_correct_route_ports_and_units(stage_id, port, unit):
    stage = original.STAGES[stage_id]
    value = profile(stage)
    targets = original.validate_targets(stage, value)
    assert targets[0]["url"].startswith(f"ws://127.0.0.1:{port}{stage.route}")
    assert targets[0]["unit"] == unit
    assert value["limits"]["max_connections"] == 1


def test_replica_targets_must_be_loopback_and_release_bound():
    stage = original.STAGES["G04"]
    value = profile(stage)
    value["targets"][0]["url"] = f"ws://remote.example:28807{stage.route}?symbols={original.SYMBOL}"
    with pytest.raises(serial.StageGateError, match="original_stage_replica_loopback"):
        original.validate_targets(stage, value)
    value = profile(stage); value["targets"][1]["expected_release"] = "short"
    with pytest.raises(serial.StageGateError, match="original_stage_release"):
        original.validate_targets(stage, value)


@pytest.mark.parametrize("stage_id", ["G02", "G03", "G04"])
def test_dry_run_has_no_network_and_never_claims_pass(stage_id, capsys):
    with patch.object(original, "run", side_effect=AssertionError("network")):
        assert original.main(["--stage", stage_id]) == 0
    value = json.loads(capsys.readouterr().out)
    assert value["mode"] == f"{stage_id}_DRY_RUN_NO_NETWORK"
    assert value["messages_sent"] == 0 and value["stage_pass_receipt_created"] is False


@pytest.mark.parametrize("stage_id,first,second", [
    ("G02", l2_snapshot(), {"type": "heartbeat"}),
    ("G03", None, None),
    ("G04", None, None),
])
def test_capture_sends_nothing_and_preserves_frames(tmp_path, monkeypatch, stage_id, first, second):
    stage = original.STAGES[stage_id]
    frames = [first or subscribed(stage), second or batch(stage)]
    # Connected-evidence fsync can legitimately exceed this unit test's 10ms
    # synthetic window. Exercise the deadline without depending on disk speed.
    clock=[original.time.monotonic()]
    monkeypatch.setattr(original.time,'monotonic',lambda:clock[0])
    class WS:
        def __enter__(self): return self
        def __exit__(self, *args): return None
        def send(self, value): raise AssertionError("original route must not receive a message")
        def recv(self, timeout):
            if frames:
                clock[0]+=.001
                return json.dumps(frames.pop(0))
            clock[0]+=1
            raise TimeoutError
    target = profile(stage)["targets"][0]
    sink = original.Sink(tmp_path, reserve=0, disk=lambda _: SimpleNamespace(free=10**12))
    counts = original._capture_target(stage, sink, target, original.time.monotonic() + .01,
                                      connector=lambda *args, **kwargs: WS())
    sink.close()
    assert counts[stage.first_type] == 1
    assert sink.frames == 2 and sink.lost == 0
