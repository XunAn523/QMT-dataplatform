from __future__ import annotations

from datetime import datetime
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from scripts.verify import accept_g01_original_quote as g
from scripts.verify import serial_acceptance as s


RELEASE = "a" * 40


def quote(sequence=1, *, partial=False):
    return {
        "type": "quote_snapshot",
        "partial": partial,
        "data": {
            g.SYMBOL: {
                "contract_version": "selected_quote.v1",
                "schema_version": 2,
                "selection_seq": sequence,
                "freshness_ttl_ms": 6000,
                "book_fresh": True,
                "price_fresh": True,
                "selected_source": "L2",
                "market_phase": "OPEN",
                "stale": False,
                "bids": [{"price": 10.0, "volume": 100}],
                "asks": [{"price": 10.1, "volume": 200}],
            }
        },
    }


def profile():
    value = g.g01_profile_template(s.profile_template("G01"))
    value.update(
        trade_date="2026-10-19",
        approval_reference="approved-fixture",
        start="2026-10-19T09:15:00+08:00",
        end="2026-10-19T11:30:00+08:00",
        predecessor_receipt_sha256="b" * 64,
        profile_sha256="c" * 64,
        predecessor_receipt={"receipt_sha256": "b" * 64},
    )
    for target in value["targets"]:
        target["duration_seconds"] = 60
        if target["role"].startswith("replica"):
            target["expected_release"] = RELEASE
    value["targets"][-1]["url"] = f"wss://approved.example{g.ROUTE}?symbols={g.SYMBOL}"
    return value


def snapshot():
    return {
        "states": {
            unit: {"release": RELEASE}
            for unit in g.REPLICA_UNITS.values()
        }
    }


def test_quote_contract_accepts_snapshot_then_heartbeat():
    assert g.validate_quote_event(quote(), g.SYMBOL, first=True) == "quote_snapshot"
    assert g.validate_quote_event({"type": "heartbeat"}, g.SYMBOL, first=False) == "heartbeat"


def test_quote_contract_accepts_fail_closed_none_source_with_zero_ttl():
    event = quote()
    event["data"][g.SYMBOL].update(
        selected_source="NONE",
        freshness_ttl_ms=0,
        book_fresh=False,
        price_fresh=False,
        stale=True,
        bids=[],
        asks=[],
    )
    assert g.validate_quote_event(event, g.SYMBOL, first=False) == "quote_snapshot"


@pytest.mark.parametrize("change", [
    lambda value: value.update(selected_source="L2", freshness_ttl_ms=0),
    lambda value: value.update(selected_source="NONE", freshness_ttl_ms=0, stale=False),
    lambda value: value.update(selected_source="NONE", freshness_ttl_ms=0, book_fresh=True),
])
def test_zero_ttl_requires_fail_closed_none_source(change):
    event = quote()
    change(event["data"][g.SYMBOL])
    with pytest.raises(ValueError, match="freshness_ttl_ms"):
        g.validate_quote_event(event, g.SYMBOL, first=False)


@pytest.mark.parametrize("change,error", [
    (lambda event: event.update(partial=True), "initial_snapshot_partial"),
    (lambda event: event["data"][g.SYMBOL].update(contract_version="wrong"), "selected_quote_contract"),
    (lambda event: event["data"][g.SYMBOL].update(selected_source=None), "selected_source"),
    (lambda event: event["data"][g.SYMBOL].update(book_fresh=1), "freshness_flags"),
    (lambda event: event["data"][g.SYMBOL].update(bids=[{"price": 1}]), "bids_level"),
])
def test_quote_contract_fails_closed(change, error):
    event = quote(); change(event)
    with pytest.raises(ValueError, match=error):
        g.validate_quote_event(event, g.SYMBOL, first=True)


def test_control_and_heartbeat_cannot_be_initial_business():
    with pytest.raises(ValueError, match="first_frame_heartbeat"):
        g.validate_quote_event({"type": "heartbeat"}, g.SYMBOL, first=True)
    with pytest.raises(ValueError, match="explicit_gap_or_degradation"):
        g.validate_quote_event({"event_type": "transport_degraded"}, g.SYMBOL, first=False)


def test_targets_are_serial_loopback_replicas_and_approved_entry():
    targets = g.validate_g01_targets(profile())
    assert [target["role"] for target in targets] == ["replica-0", "replica-1", "public-entry"]
    value = profile(); value["limits"]["max_connections"] = 2
    with pytest.raises(s.StageGateError, match="g01_requires_one_connection"):
        g.validate_g01_targets(value)
    value = profile(); value["targets"][0]["url"] = (
        f"ws://production.example:28801{g.ROUTE}?symbols={g.SYMBOL}"
    )
    with pytest.raises(s.StageGateError, match="g01_replica_must_be_loopback"):
        g.validate_g01_targets(value)


def test_dry_run_does_not_read_files_or_open_network(capsys):
    with patch.object(g, "run", side_effect=AssertionError("network")):
        assert g.main([]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["mode"] == "G01_DRY_RUN_NO_NETWORK"
    assert result["messages_sent"] == 0


def test_release_gate_checks_both_replica_units():
    targets = g.validate_g01_targets(profile())
    g._verify_releases(snapshot(), targets)
    bad = snapshot(); bad["states"][g.REPLICA_UNITS["replica-1"]]["release"] = "d" * 40
    with pytest.raises(g.BudgetStop, match="g01_replica_release"):
        g._verify_releases(bad, targets)


def test_capture_preserves_wire_and_never_sends(tmp_path):
    clock = [0.0]
    class WS:
        def __init__(self): self.used = False
        def __enter__(self): return self
        def __exit__(self, *args): return None
        def send(self, value): raise AssertionError("original route must not receive client messages")
        def recv(self, timeout):
            if not self.used:
                self.used = True
                clock[0] = 1.0
                return json.dumps(quote())
            raise TimeoutError

    target = profile()["targets"][0]
    target["duration_seconds"] = 1
    sink = g.Sink(tmp_path, reserve=0, disk=lambda _: SimpleNamespace(free=10**12))
    # Exercise capture, not the speed of local fsync/imports within a 10ms wall window.
    with patch.object(g.time, 'monotonic', side_effect=lambda: clock[0]):
        counts = g._capture_target(sink, target, .01,
                                   connector=lambda *args, **kwargs: WS())
    sink.close()
    assert counts == {"quote_snapshot": 1}
    assert sink.frames == 1 and sink.lost == 0


def test_run_captures_targets_serially_and_stays_unverified(tmp_path):
    value = profile()
    captured = []
    def capture(sink, target, end, connector=None):
        captured.append(target["role"])
        return {"quote_snapshot": 1}
    fixture_now = datetime.fromisoformat(value["start"]).timestamp()
    with patch.object(g.time, "time", return_value=fixture_now), \
         patch.object(g, "gates"), patch.object(g, "_capture_target", side_effect=capture), \
         patch.object(g, "_verify_releases"), patch.object(g.Sink, "__init__", autospec=True,
             side_effect=lambda self, out, **kw: _fake_sink_init(self, out)):
        result = g.run(value, tmp_path, snapshotter=Mock(return_value=snapshot()))
    assert captured == ["replica-0", "replica-1", "public-entry"]
    assert result["execution_status"] == "PASS"
    assert result["stage_status"] == "UNVERIFIED"
    assert result["stage_pass_receipt_created"] is False


def _fake_sink_init(self, out):
    self.out = out
    self.frames = 0; self.total = 0; self.lost = 0; self.pending_bytes = 0; self.pending_frames = 0
    self.counts = {}; self.first = {}; self.last = {}; self.metrics = {}; self.closed = False
    self.write = lambda *args, **kwargs: None
    self.close = lambda: setattr(self, "closed", True)
    self.state = lambda: {
        "frames": self.frames, "bytes": self.total, "counts": self.counts,
        "first": self.first, "last": self.last,
        "unpersisted_frames_lower_bound": self.lost,
        "pending_logical_bytes": self.pending_bytes,
        "pending_frames": self.pending_frames, "metrics": self.metrics,
    }
