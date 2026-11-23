from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]


def _read(relative: str) -> str:
    return (ROOT / relative).read_text(encoding="utf-8")


def test_fitted_stable_socket_has_two_isolated_backends() -> None:
    nginx = _read("deployment/nginx/data-platform-fitted-uds.conf")
    replica = _read(
        "deployment/systemd/data-platform-realtime-fitted-gateway-replica.service"
    )
    primary = _read(
        "deployment/systemd/data-platform-realtime-fitted-gateway.service.d/60-fitted-ha.conf"
    )
    assert "listen unix:/run/m1-l2-fitted/m1-l2-fitted-ws.sock" in nginx
    assert "least_conn" in nginx
    assert "zone data_platform_fitted_gateways 64k" in nginx
    assert "/run/data-platform-fitted-primary/fitted.sock" in nginx
    assert "/run/data-platform-fitted-replica/fitted.sock" in nginx
    assert "DATA_PLATFORM_REALTIME_REPLICA_INDEX=0" in primary
    assert "DATA_PLATFORM_REALTIME_REPLICA_INDEX=1" in replica
    assert "RuntimeDirectoryMode=0755" in primary
    assert "RuntimeDirectoryMode=0755" in replica


def test_fitted_ha_transition_is_connection_fenced_and_reversible() -> None:
    apply = _read("deploy/realtime/linux/apply_fitted_gateway_ha.sh")
    rollback = _read("deploy/realtime/linux/rollback_stable_26001.sh")
    assert "stable fitted socket has active consumers" in apply
    assert "a fitted consumer connected during readiness" in apply
    assert "Linux keeps the original bound pathname" in apply
    assert 'grep -F -e "${stable_socket}" -e "${candidate_socket}"' in apply
    assert "probe_fitted_socket.py" in apply
    assert "TCP WebSocket connection count fell" in apply
    assert "systemctl reload nginx.service" in apply
    assert "systemctl restart nginx.service" not in apply
    assert "systemctl enable" not in apply
    assert "AUTO_START_CHANGED=FALSE" in apply
    assert "data-platform-fitted-uds.conf" in rollback
    assert "data-platform-realtime-fitted-gateway-replica.service" in rollback


def test_nginx_recreates_public_uds_with_open_legacy_mode() -> None:
    dropin = _read(
        "deployment/systemd/nginx.service.d/50-data-platform-realtime-resilience.conf"
    )
    assert "UMask=0000" in dropin
    assert "chown --reference=/run/m1-l2-fitted" in dropin
    assert "chmod 0666" in dropin
