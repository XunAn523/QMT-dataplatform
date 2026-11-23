from __future__ import annotations

import base64
import gzip
import hashlib
import json
from pathlib import Path

import pytest

from scripts.verify import accept_g05_original_joint_gate as g05
from scripts.verify import simulate_original_ws_acceptance as simulation


def quote():
    return {"type": "quote_snapshot", "partial": False, "data": {g05.SYMBOL: {
        "contract_version": "selected_quote.v1", "schema_version": 2,
        "selection_seq": 1, "freshness_ttl_ms": 6000,
        "book_fresh": True, "price_fresh": True, "selected_source": "L2",
        "market_phase": "OPEN", "stale": False, "bids": [], "asks": [],
    }}}


def l2quote():
    entry = {"symbol": g05.SYMBOL, "source_policy": "l2_strict", "selected_source": "NONE"}
    return {"contract_version": "qmt_l2_ws.v1", "type": "l2_snapshot",
            "period": "l2quote", "source": "qmt_l2_subscribe", "strict_l2": True,
            "partial": False, "data": {g05.SYMBOL: entry}, g05.SYMBOL: entry}


def subscribed(stage_id):
    stage = g05.ORIGINAL_STAGES[stage_id]
    return {"contract_version": "qmt_l2_ws.v1", "type": "subscribed",
            "period": stage.period, "source": "qmt_l2_subscribe",
            "symbols": [g05.SYMBOL], "history_replay": False,
            "server_ts": 1, "server_ts_ns": 2}


def batch(stage_id):
    stage = g05.ORIGINAL_STAGES[stage_id]
    return {"contract_version": "qmt_l2_ws.v1", "type": stage.business_type,
            "period": stage.period, "source": "qmt_l2_subscribe", "symbol": g05.SYMBOL,
            "producer_epoch": "epoch", "native_callback_seq": 10,
            "period_callback_seq": 9, "symbol_period_seq": 8,
            "callback_id": "callback", "event_id": "event",
            "qmt_callback_received_ts_ns": 10, "server_received_ts_ns": 11,
            "server_send_ts_ns": 12, "record_count": 1, "records": [{"id": 1}]}


def _frame(route, event, index):
    wire = json.dumps(event, separators=(",", ":")).encode()
    return {"kind": "frame", "route": route, "index": index,
            "recv_wall_ns": 1000 + index, "recv_monotonic_ns": 2000 + index,
            "wire_type": "text", "wire_length": len(wire),
            "sha256": hashlib.sha256(wire).hexdigest(),
            "frame_b64": base64.b64encode(wire).decode()}


def make_evidence(root: Path) -> Path:
    rows = []
    events = {
        "/ws/quote": [quote(), {"type": "heartbeat"}],
        "/ws/poller/l2/quote": [l2quote(), {"type": "heartbeat"}],
        "/ws/poller/l2/order": [subscribed("G03"), batch("G03")],
        "/ws/poller/l2/transaction": [subscribed("G04"), batch("G04")],
    }
    index = 0
    for route, values in events.items():
        rows.append({"kind": "connected", "route": route})
        for event in values:
            index += 1
            rows.append(_frame(route, event, index))
        rows.append({"kind": "disconnected", "route": route})
    capture = root / "capture-0001.jsonl"
    payload = b"".join((json.dumps(row, separators=(",", ":")) + "\n").encode() for row in rows)
    capture.write_bytes(payload)
    manifest = {"shard": 1, "bytes": len(payload),
                "sha256": hashlib.sha256(payload).hexdigest()}
    (root / "manifest.jsonl").write_text(json.dumps(manifest) + "\n", encoding="utf-8")
    (root / "final.json").write_text(json.dumps({
        "run_id": "fixture", "coverage_complete": False,
        "market_correctness": "UNVERIFIED", "stop_reason": "fixture_end",
    }), encoding="utf-8")
    return capture


def test_offline_replay_checks_all_four_routes_but_never_claims_stage_pass(tmp_path):
    make_evidence(tmp_path)
    result = simulation.simulate(tmp_path)
    assert result["simulation_result"] == "OFFLINE_SIMULATION_PASS"
    assert result["evidence_integrity"] == "PASS"
    assert set(result["routes"]) == set(g05.ROUTES)
    assert all(value["contract_replay"] == "PASS" for value in result["routes"].values())
    assert result["coverage_complete"] is False
    assert result["market_correctness"] == "UNVERIFIED"
    assert result["serial_stage_status"] == "UNVERIFIED"
    assert result["stage_pass_receipt_created"] is False


def test_manifest_corruption_fails_closed(tmp_path):
    capture = make_evidence(tmp_path)
    capture.write_bytes(capture.read_bytes() + b"corrupt\n")
    result = simulation.simulate(tmp_path)
    assert result["simulation_result"] == "OFFLINE_SIMULATION_FAIL"
    assert result["evidence_integrity"] == "FAIL"
    assert result["stage_pass_receipt_created"] is False


def test_gzip_capture_uses_compressed_manifest_hash(tmp_path):
    capture = make_evidence(tmp_path)
    raw = capture.read_bytes()
    compressed = gzip.compress(raw, mtime=0)
    compressed_path = tmp_path / "capture-0001.jsonl.gz"
    compressed_path.write_bytes(compressed)
    capture.unlink()
    manifest = {"shard": 1, "bytes": len(compressed), "logical_bytes": len(raw),
                "compression": "gzip", "sha256": hashlib.sha256(compressed).hexdigest()}
    (tmp_path / "manifest.jsonl").write_text(json.dumps(manifest) + "\n", encoding="utf-8")
    result = simulation.simulate(tmp_path)
    assert result["evidence_integrity"] == "PASS"
    assert result["simulation_result"] == "OFFLINE_SIMULATION_PASS"


def test_missing_business_batch_does_not_pass_route(tmp_path):
    capture = make_evidence(tmp_path)
    rows = [json.loads(line) for line in capture.read_text(encoding="utf-8").splitlines()]
    rows = [row for row in rows if not (
        row.get("kind") == "frame" and row.get("route") == "/ws/poller/l2/order"
        and json.loads(base64.b64decode(row["frame_b64"]))["type"] == "l2_order_batch"
    )]
    payload = b"".join((json.dumps(row, separators=(",", ":")) + "\n").encode() for row in rows)
    capture.write_bytes(payload)
    manifest = {"shard": 1, "bytes": len(payload),
                "sha256": hashlib.sha256(payload).hexdigest()}
    (tmp_path / "manifest.jsonl").write_text(json.dumps(manifest) + "\n", encoding="utf-8")
    result = simulation.simulate(tmp_path)
    route = result["routes"]["/ws/poller/l2/order"]
    assert route["contract_replay"] == "FAIL"
    assert "missing_business_event:l2_order_batch" in route["reasons"]


def test_cli_refuses_to_write_inside_source_evidence(tmp_path):
    make_evidence(tmp_path)
    with pytest.raises(simulation.EvidenceError, match="output_must_not_modify_source_evidence"):
        simulation.main(["--evidence", str(tmp_path),
                         "--output", str(tmp_path / "result.json")])


def test_sealed_fixture_descriptor_preserves_order_identity_and_timestamps(tmp_path):
    make_evidence(tmp_path)
    result = simulation.simulate(tmp_path)
    fixture = {
        "schema": "sealed_original_ws_fixture.v1",
        "source_run_id": result["source_context"]["run_id"],
        "source_final_sha256": result["source_context"]["final_sha256"],
        "manifest_sha256": result["manifest_sha256"],
        "shards": result["shards"],
        "routes": {
            route: {
                "connections": details["connections"],
                "disconnects": details["disconnects"],
                "frames": details["frames"],
                "event_counts": details["event_counts"],
                "first_business_frame": details["first_business_frame"],
                "last_business_frame": details["last_business_frame"],
                "first_business_identity": details["first_business_identity"],
            }
            for route, details in result["routes"].items()
        },
    }

    validation = simulation.validate_fixture(result, fixture)

    assert validation["status"] == "PASS"
    for route in g05.ROUTES:
        identity = result["routes"][route]["first_business_identity"]
        assert identity["route"] == route
        assert identity["capture_recv_wall_ns"] > 0
        assert identity["capture_recv_monotonic_ns"] > 0
    assert result["routes"]["/ws/poller/l2/order"][
        "first_business_identity"
    ]["producer_epoch"] == "epoch"


def test_sealed_fixture_descriptor_fails_closed_on_frame_identity_drift(tmp_path):
    make_evidence(tmp_path)
    result = simulation.simulate(tmp_path)
    fixture = {
        "schema": "sealed_original_ws_fixture.v1",
        "source_run_id": result["source_context"]["run_id"],
        "source_final_sha256": result["source_context"]["final_sha256"],
        "manifest_sha256": result["manifest_sha256"],
        "shards": result["shards"],
        "routes": {
            route: {"first_business_frame": details["first_business_frame"]}
            for route, details in result["routes"].items()
        },
    }
    fixture["routes"]["/ws/quote"]["first_business_frame"] = {
        "shard": 1,
        "line": 999,
        "frame_sha256": "0" * 64,
    }

    with pytest.raises(
        simulation.EvidenceError,
        match="fixture_route_field:/ws/quote:first_business_frame",
    ):
        simulation.validate_fixture(result, fixture)
