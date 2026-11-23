from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]


def _read(relative: str) -> str:
    return (ROOT / relative).read_text(encoding="utf-8")


def test_all_replicated_gateway_upstreams_share_runtime_state() -> None:
    tcp = _read("deployment/nginx/data-platform-stable-26001.conf")
    fitted = _read("deployment/nginx/data-platform-fitted-uds.conf")
    assert "zone data_platform_stable_realtime_gateways 64k" in tcp
    assert "zone data_platform_legacy_compat 64k" in tcp
    assert "zone data_platform_fitted_gateways 64k" in fitted
    assert tcp.count("least_conn;") >= 2
    assert "least_conn;" in fitted


def test_shared_zone_apply_is_hot_and_boot_neutral() -> None:
    apply = _read("deploy/realtime/linux/apply_gateway_shared_zones.sh")
    assert "systemctl reload nginx.service" in apply
    assert "systemctl restart nginx.service" not in apply
    assert "stable WebSocket connection count fell" in apply
    assert "systemctl enable" not in apply
    assert "WEBSOCKETS_RESTARTED=FALSE" in apply
    assert "AUTO_START_CHANGED=FALSE" in apply
