from __future__ import annotations

import json
from pathlib import Path

from scripts.verify.inventory_stable_26001_connections import build_report


ROOT = Path(__file__).resolve().parents[3]


def test_stable_front_contract_keeps_old_surface_and_adds_only_new_ws() -> None:
    contract = json.loads(
        (ROOT / "contracts/realtime/stable_front_contract.v1.json").read_text(
            encoding="utf-8"
        )
    )
    legacy = json.loads(
        (ROOT / contract["legacy_inventory"]).read_text(encoding="utf-8")
    )
    assert contract["public_listener"] == {"host": "0.0.0.0", "port": 26001}
    assert contract["additive_websocket_routes"] == [
        "/ws/raw",
        "/ws/l2-book",
        "/ws/bars",
    ]
    assert contract["additive_http_routes"] == [
        "/api/v1/realtime/raw/replay",
        "/api/v1/realtime/bars/history",
    ]
    assert len(legacy["http_routes"]) == 52
    assert any(
        item["path"] == "/api/v1/realtime/subscriptions"
        for item in legacy["http_routes"]
    )
    assert len(legacy["websocket_routes"]) == 7
    assert contract["source_ownership"] == "exactly_one_qmt_source_owner"
    assert "bounded_automatic_reconnect" in contract["first_cutover_socket_guarantee"]


def test_connection_inventory_includes_remote_and_loopback_consumers() -> None:
    sample = "\n".join(
        (
            'ESTAB 0 0 192.168.251.1:26001 192.168.251.20:43100 users:(("python",pid=101,fd=7))',
            'ESTAB 0 0 127.0.0.1:51500 127.0.0.1:26001 users:(("worker",pid=202,fd=9))',
            'ESTAB 0 0 192.168.251.1:9999 192.168.251.30:44100 users:(("other",pid=303,fd=4))',
        )
    )
    report = build_report(sample)
    assert report["established_total"] == 2
    assert report["remote_consumer_total"] == 1
    assert report["loopback_consumer_total"] == 1
    assert report["zero_socket_loss_listener_replacement_allowed"] is False
    assert {item["pid"] for item in report["connections"]} == {101, 202}


def test_empty_connection_inventory_allows_listener_replacement() -> None:
    report = build_report("")
    assert report["established_total"] == 0
    assert report["zero_socket_loss_listener_replacement_allowed"] is True


def test_ubuntu_ss_filtered_output_without_state_column_is_supported() -> None:
    sample = "\n".join(
        (
            '0 0 127.0.0.1:26001 127.0.0.1:33546 users:(("python",pid=2535431,fd=32))',
            '0 0 127.0.0.1:33546 127.0.0.1:26001 users:(("node",pid=2901626,fd=1603))',
        )
    )
    report = build_report(sample)
    assert report["established_total"] == 1
    assert report["loopback_consumer_total"] == 1
    assert report["remote_consumer_total"] == 0
    assert report["connections"][0]["pid"] == 2901626
    assert report["connections"][0]["program"] == "node"
