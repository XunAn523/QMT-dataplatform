from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]


def _read(relative: str) -> str:
    return (ROOT / relative).read_text(encoding="utf-8")


def test_legacy_gateway_replica_is_isolated_and_load_balanced() -> None:
    unit = _read(
        "deployment/systemd/data-platform-realtime-legacy-gateway-replica.service"
    )
    nginx = _read("deployment/nginx/data-platform-stable-26001.conf")
    assert "DATA_PLATFORM_LEGACY_PORT=28768" in unit
    assert "DATA_PLATFORM_REALTIME_REPLICA_INDEX=1" in unit
    assert "legacy-gateway-audit-replica" in unit
    assert "CPUWeight=1000" in unit
    assert "server 127.0.0.1:28767" in nginx
    assert "server 127.0.0.1:28768" in nginx
    assert "zone data_platform_legacy_compat 64k" in nginx
    assert "least_conn" in nginx


def test_replica_hot_apply_preserves_existing_connections_and_boot_policy() -> None:
    apply = _read("deploy/realtime/linux/apply_legacy_gateway_replica.sh")
    assert "systemctl reload nginx.service" in apply
    assert "systemctl restart nginx.service" not in apply
    assert "primary legacy gateway changed" in apply
    assert "stable WebSocket connection count fell" in apply
    assert "systemctl enable" not in apply
    assert "EXISTING_WEBSOCKETS_RESTARTED=FALSE" in apply
    assert "AUTO_START_CHANGED=FALSE" in apply
