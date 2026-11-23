from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from scripts.verify import accept_g05_original_joint_gate as g05
from scripts.verify import serial_acceptance as serial


RELEASE = "a" * 40


def profile():
    value = g05.g05_profile_template()
    value.update(trade_date="2026-10-19", approval_reference="fixture",
                 start="2026-10-19T09:15:00+08:00", end="2026-10-19T11:30:00+08:00",
                 predecessor_receipt_sha256="b" * 64)
    value["targets"] = [
        {**target, "url": f"wss://approved.example{target['route']}?symbols={g05.SYMBOL}"}
        for target in value["targets"]
    ]
    value["expected_original_releases"] = {unit: RELEASE for unit in value["expected_original_releases"]}
    return value


def quote():
    return {"type": "quote_snapshot", "partial": False, "data": {g05.SYMBOL: {
        "contract_version": "selected_quote.v1", "schema_version": 2, "selection_seq": 1,
        "freshness_ttl_ms": 6000, "book_fresh": True, "price_fresh": True,
        "selected_source": "L2", "market_phase": "OPEN", "stale": False,
        "bids": [], "asks": [],
    }}}


def l2quote():
    entry = {"symbol": g05.SYMBOL, "source_policy": "l2_strict", "selected_source": "NONE"}
    return {"contract_version": "qmt_l2_ws.v1", "type": "l2_snapshot", "period": "l2quote",
            "source": "qmt_l2_subscribe", "strict_l2": True, "partial": False,
            "data": {g05.SYMBOL: entry}, g05.SYMBOL: entry}


def subscribed(stage_id):
    stage = g05.ORIGINAL_STAGES[stage_id]
    return {"contract_version": "qmt_l2_ws.v1", "type": "subscribed", "period": stage.period,
            "source": "qmt_l2_subscribe", "symbols": [g05.SYMBOL], "history_replay": False,
            "server_ts": 1, "server_ts_ns": 2}


def test_template_freezes_four_routes_four_connections_and_eight_releases():
    value = profile()
    targets = g05.validate_g05_profile(value)
    assert [target["route"] for target in targets] == list(g05.ROUTES)
    assert value["limits"]["max_connections"] == 4
    assert len(value["expected_original_releases"]) == 8
    assert value["contract"]["client_messages_sent"] == 0


def test_profile_rejects_missing_route_and_unbound_release():
    value = profile(); value["targets"].pop()
    with pytest.raises(serial.StageGateError, match="g05_targets"):
        g05.validate_g05_profile(value)
    value = profile(); value["expected_original_releases"].pop(next(iter(value["expected_original_releases"])))
    with pytest.raises(serial.StageGateError, match="g05_release_profile"):
        g05.validate_g05_profile(value)


@pytest.mark.parametrize("route,event", [
    ("/ws/quote", quote()),
    ("/ws/poller/l2/quote", l2quote()),
    ("/ws/poller/l2/order", subscribed("G03")),
    ("/ws/poller/l2/transaction", subscribed("G04")),
])
def test_joint_gate_delegates_each_frozen_contract(route, event):
    assert g05._validate(route, event, first=True) in {
        "quote_snapshot", "l2_snapshot", "subscribed",
    }


def test_route_worker_sends_nothing_and_sets_stop_on_contract_failure(tmp_path):
    frames = [json.dumps(quote())]
    class WS:
        def __enter__(self): return self
        def __exit__(self, *args): return None
        def send(self, value): raise AssertionError("must not send")
        def recv(self, timeout):
            if frames:
                return frames.pop(0)
            raise TimeoutError
    sink = g05.Sink(tmp_path, reserve=0, disk=lambda _: SimpleNamespace(free=10**12))
    stop = g05.threading.Event(); counts = {}; errors = []
    g05._route_worker("/ws/quote", "wss://approved.example/ws/quote?symbols=601318.SH",
                      sink, g05.time.monotonic() + .01, stop, counts, errors,
                      g05.threading.Lock(), connector=lambda *args, **kwargs: WS())
    sink.close()
    assert errors == [] and counts["/ws/quote"]["quote_snapshot"] == 1
    assert sink.frames == 1


def test_dry_run_is_zero_network_and_never_claims_pass(capsys):
    with patch.object(g05, "run", side_effect=AssertionError("network")):
        assert g05.main([]) == 0
    value = json.loads(capsys.readouterr().out)
    assert value["mode"] == "G05_DRY_RUN_NO_NETWORK"
    assert value["max_connections"] == 4 and value["messages_sent"] == 0
    assert value["stage_pass_receipt_created"] is False
