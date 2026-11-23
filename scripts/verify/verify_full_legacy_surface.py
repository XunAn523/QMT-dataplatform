"""Verify that current-release applications own the full old Data API surface."""

from __future__ import annotations

import json
import os
from pathlib import Path

from fastapi.routing import APIWebSocketRoute

from realtime.legacy_compat.full_app import (
    LEGACY_NON_L2_WS_PATHS,
    NATIVE_REALTIME_WS_PATHS,
    create_full_legacy_app,
)


def _project_root() -> Path:
    explicit = os.environ.get("DATA_PLATFORM_PROJECT_ROOT")
    candidates = [Path(explicit)] if explicit else []
    candidates.extend((Path.cwd(), *Path(__file__).resolve().parents))
    for candidate in candidates:
        inventory = (
            candidate
            / "contracts/realtime/legacy/legacy_contract_inventory.json"
        )
        if inventory.is_file():
            return candidate.resolve()
    raise RuntimeError(
        "cannot locate legacy contract inventory; set DATA_PLATFORM_PROJECT_ROOT"
    )


def verify() -> dict[str, object]:
    root = _project_root()
    inventory = json.loads(
        (root / "contracts/realtime/legacy/legacy_contract_inventory.json").read_text(
            encoding="utf-8"
        )
    )
    app = create_full_legacy_app()
    actual_http = {
        (method.upper(), path)
        for path, methods in app.openapi()["paths"].items()
        for method in methods
        if method.lower() in {"get", "post", "put", "patch", "delete"}
    }
    expected_http = {
        (item["method"], item["path"].replace("{_:path}", "{_}"))
        for item in inventory["http_routes"]
    }
    if actual_http != expected_http:
        raise RuntimeError("current-release HTTP surface differs from legacy inventory")
    app_ws = {
        route.path for route in app.routes if isinstance(route, APIWebSocketRoute)
    }
    expected_ws = {item["path"] for item in inventory["websocket_routes"]}
    aggregate_ws = app_ws | set(NATIVE_REALTIME_WS_PATHS)
    if app_ws != set(LEGACY_NON_L2_WS_PATHS) or aggregate_ws != expected_ws:
        raise RuntimeError("current-release WebSocket surface differs from legacy inventory")
    return {
        "http_method_path_count": len(actual_http),
        "websocket_path_count": len(aggregate_ws),
        "old_release_proxy_required": False,
    }


if __name__ == "__main__":
    print(json.dumps(verify(), sort_keys=True, separators=(",", ":")))
