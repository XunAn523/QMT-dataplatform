from __future__ import annotations

import json
import hashlib
from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]
CONTRACT_ROOT = ROOT / "contracts" / "realtime" / "legacy"
INVENTORY = CONTRACT_ROOT / "legacy_contract_inventory.json"

EXPECTED_WS_PATHS = {
    "/ws/dashboard",
    "/ws/quote",
    "/ws/poller/l2/quote",
    "/ws/poller/l2/order",
    "/ws/poller/l2/transaction",
    "/ws/intraday",
    "/ws/factor",
}


def _inventory() -> dict[str, object]:
    return json.loads(INVENTORY.read_text(encoding="utf-8"))


def test_inventory_freezes_actual_release_and_surface_counts() -> None:
    document = _inventory()
    assert document["version"] == "legacy_data_platform_contract_inventory.v1"
    releases = document["source_releases"]
    assert releases["data_api"]["git_commit"] == "ea1c117ff3721f870c2d37e6f1c7ee27342291fd"
    assert releases["qmt_poller"]["git_commit"] == "c1aee20de14b0277f1467c453df31638599657d1"
    assert document["public_listener"] == {"host": "0.0.0.0", "port": 26001}
    assert len(document["http_routes"]) == 52
    assert len(document["websocket_routes"]) == 7
    assert len(document["unix_sockets"]) == 6


def test_inventory_routes_are_unique_and_complete() -> None:
    document = _inventory()
    http_routes = {(item["method"], item["path"]) for item in document["http_routes"]}
    assert len(http_routes) == 52
    assert ("GET", "/health") in http_routes
    assert ("GET", "/api/v1/quote/realtime") in http_routes
    assert ("GET", "/api/v1/realtime/subscriptions") in http_routes
    assert ("POST", "/api/v1/admin/ingest") in http_routes
    assert ("PUT", "/api/v1/factors/{name}") in http_routes
    assert {item["path"] for item in document["websocket_routes"]} == EXPECTED_WS_PATHS


def test_qmt_websocket_fixtures_preserve_legacy_event_contracts() -> None:
    document = _inventory()
    fixtures = {
        item["path"]: json.loads((CONTRACT_ROOT / item["fixture"]).read_text(encoding="utf-8"))
        for item in document["websocket_routes"]
        if item.get("fixture") is not None
    }
    quote = fixtures["/ws/quote"]
    assert quote["type"] == "quote_snapshot"
    assert quote["partial"] is False
    assert quote["data"]["688981.SH"]["selected_source"] == "L2"
    l2quote = fixtures["/ws/poller/l2/quote"]
    assert l2quote["contract_version"] == "qmt_l2_ws.v1"
    assert l2quote["type"] == "l2_snapshot"
    assert l2quote["strict_l2"] is True
    assert l2quote["data"]["688981.SH"]["level_count"] == 10
    assert fixtures["/ws/poller/l2/order"]["type"] == "l2_order_batch"
    assert fixtures["/ws/poller/l2/transaction"]["type"] == "l2_transaction_batch"
    for batch in (fixtures["/ws/poller/l2/order"], fixtures["/ws/poller/l2/transaction"]):
        assert batch["contract_version"] == "qmt_l2_ws.v1"
        assert batch["record_count"] == len(batch["records"])
        assert batch["source"] == "qmt_l2_subscribe"


def test_inventory_contains_no_secret_material() -> None:
    text = INVENTORY.read_text(encoding="utf-8").lower()
    for forbidden in ("password", "secret", "private_key", "qmt_token"):
        assert forbidden not in text


def test_legacy_contract_bytes_match_sealed_hashes() -> None:
    for line in (CONTRACT_ROOT / "SHA256SUMS").read_text(encoding="ascii").splitlines():
        expected, relative = line.split("  ", 1)
        actual = hashlib.sha256((CONTRACT_ROOT / relative).read_bytes()).hexdigest()
        assert actual == expected
