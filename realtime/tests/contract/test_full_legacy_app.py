from __future__ import annotations

import json
from pathlib import Path

from fastapi.routing import APIWebSocketRoute

from realtime.legacy_compat.full_app import (
    LEGACY_NON_L2_WS_PATHS,
    NATIVE_REALTIME_WS_PATHS,
    create_full_legacy_app,
)
from scripts.verify.verify_full_legacy_surface import _project_root, verify


ROOT = Path(__file__).resolve().parents[3]


def test_current_release_owns_every_legacy_http_and_websocket_contract() -> None:
    inventory = json.loads(
        (ROOT / "contracts/realtime/legacy/legacy_contract_inventory.json").read_text(
            encoding="utf-8"
        )
    )
    app = create_full_legacy_app()
    openapi = app.openapi()["paths"]
    actual_http = {
        (method.upper(), path)
        for path, methods in openapi.items()
        for method in methods
        if method.lower() in {"get", "post", "put", "patch", "delete"}
    }
    expected_http = {
        (item["method"], item["path"].replace("{_:path}", "{_}"))
        for item in inventory["http_routes"]
    }
    assert actual_http == expected_http

    app_ws = {
        route.path for route in app.routes if isinstance(route, APIWebSocketRoute)
    }
    assert app_ws == set(LEGACY_NON_L2_WS_PATHS)
    expected_ws = {item["path"] for item in inventory["websocket_routes"]}
    assert app_ws | set(NATIVE_REALTIME_WS_PATHS) == expected_ws


def test_complete_legacy_app_does_not_start_or_proxy_old_socket_owners() -> None:
    source = (ROOT / "realtime/legacy_compat/full_app.py").read_text(encoding="utf-8")
    assert "qmt_l2_event_hub.start" not in source
    assert "quote_latest_hub.start" not in source
    assert "26011" not in source
    assert "26012" not in source
    assert "backend_ws_url" not in source


def test_full_legacy_surface_production_verifier() -> None:
    assert verify() == {
        "http_method_path_count": 52,
        "websocket_path_count": 7,
        "old_release_proxy_required": False,
    }


def test_surface_verifier_accepts_explicit_installed_release_root(
    monkeypatch, tmp_path
) -> None:
    inventory = tmp_path / "contracts/realtime/legacy"
    inventory.mkdir(parents=True)
    source = ROOT / "contracts/realtime/legacy/legacy_contract_inventory.json"
    (inventory / source.name).write_bytes(source.read_bytes())
    monkeypatch.setenv("DATA_PLATFORM_PROJECT_ROOT", str(tmp_path))
    assert _project_root() == tmp_path.resolve()
    assert verify()["http_method_path_count"] == 52
