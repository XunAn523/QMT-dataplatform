from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from realtime.legacy_compat import full_app
from realtime.legacy_compat.subscription_scope import (
    SubscriptionScopeError,
    load_verified_subscription_scope,
)


L1 = ["601318.SH", "600900.SH", "920189.BJ"]
L2 = ["601318.SH", "600900.SH"]


def _manifest(*, divergent_l2: bool = False) -> dict[str, object]:
    return {
        "contract_version": "subscription_parity_manifest.v1",
        "manifest_id": "test-production-scope",
        "subscriptions": [
            {"lane": "l1tick", "symbols": L1},
            {"lane": "l2quote", "symbols": L2},
            {"lane": "l2order", "symbols": L2},
            {
                "lane": "l2transaction",
                "symbols": ["601318.SH"] if divergent_l2 else L2,
            },
        ],
    }


def _write_manifest(root: Path, document: dict[str, object] | None = None) -> tuple[Path, str]:
    raw = json.dumps(document or _manifest(), separators=(",", ":")).encode("utf-8")
    path = root / "subscription-manifest"
    path.write_bytes(raw)
    return path, hashlib.sha256(raw).hexdigest()


def _metrics(*, active: int = 9, handles: int = 7, age: float = 0.25) -> str:
    labels = '{role="qmt-source",replica="owner"}'
    return "\n".join(
        (
            f"data_platform_realtime_role_up{labels} 1",
            f"data_platform_realtime_telemetry_age_seconds{labels} {age}",
            f"data_platform_realtime_active_subscription_count{labels} {active}",
            f"data_platform_realtime_sdk_subscription_handle_count{labels} {handles}",
        )
    )


def test_verified_scope_returns_only_consolidated_l1_and_l2_symbols(tmp_path: Path) -> None:
    path, digest = _write_manifest(tmp_path)

    scope = load_verified_subscription_scope(path, digest, _metrics())

    assert scope.public_document() == {"l1": L1, "l2": L2}
    assert scope.manifest_sha256 == digest


@pytest.mark.parametrize(
    ("manifest", "digest", "metrics", "message"),
    (
        (_manifest(), "0" * 64, _metrics(), "SHA-256 mismatch"),
        (_manifest(divergent_l2=True), None, _metrics(active=8, handles=6), "one scope"),
        (_manifest(), None, _metrics(active=8), "active subscription count"),
        (_manifest(), None, _metrics(age=16), "telemetry is stale"),
    ),
)
def test_scope_fails_closed_on_unproven_runtime_state(
    tmp_path: Path,
    manifest: dict[str, object],
    digest: str | None,
    metrics: str,
    message: str,
) -> None:
    path, actual_digest = _write_manifest(tmp_path, manifest)

    with pytest.raises(SubscriptionScopeError, match=message):
        load_verified_subscription_scope(path, digest or actual_digest, metrics)


def test_scope_rejects_duplicate_json_keys(tmp_path: Path) -> None:
    raw = (
        b'{"contract_version":"subscription_parity_manifest.v1",'
        b'"contract_version":"subscription_parity_manifest.v1","subscriptions":[]}'
    )
    path = tmp_path / "subscription-manifest"
    path.write_bytes(raw)

    with pytest.raises(SubscriptionScopeError, match="duplicate keys"):
        load_verified_subscription_scope(path, hashlib.sha256(raw).hexdigest(), _metrics())


def test_http_endpoint_returns_verified_scope_and_no_store_headers(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _, digest = _write_manifest(tmp_path)
    monkeypatch.setenv("CREDENTIALS_DIRECTORY", str(tmp_path))
    monkeypatch.setenv("DATA_PLATFORM_PUBLIC_SUBSCRIPTION_MANIFEST_SHA256", digest)

    async def fetch_metrics() -> str:
        return _metrics()

    monkeypatch.setattr(full_app, "_fetch_source_metrics", fetch_metrics)
    response = TestClient(full_app.create_full_legacy_app()).get(
        "/api/v1/realtime/subscriptions"
    )

    assert response.status_code == 200
    assert response.json() == {"l1": L1, "l2": L2}
    assert response.headers["cache-control"] == "no-store"
    assert response.headers["x-subscription-manifest-sha256"] == digest
    assert response.headers["x-subscription-verification"] == "active"


def test_http_endpoint_returns_503_without_exposing_gate_details(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _, digest = _write_manifest(tmp_path)
    monkeypatch.setenv("CREDENTIALS_DIRECTORY", str(tmp_path))
    monkeypatch.setenv("DATA_PLATFORM_PUBLIC_SUBSCRIPTION_MANIFEST_SHA256", digest)

    async def fetch_metrics() -> str:
        return _metrics(active=8)

    monkeypatch.setattr(full_app, "_fetch_source_metrics", fetch_metrics)
    response = TestClient(full_app.create_full_legacy_app()).get(
        "/api/v1/realtime/subscriptions"
    )

    assert response.status_code == 503
    assert response.json() == {
        "detail": "current production subscription scope is unavailable"
    }
    assert response.headers["cache-control"] == "no-store"
    assert "x-subscription-manifest-sha256" not in response.headers
