from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]


def _read(relative: str) -> str:
    return (ROOT / relative).read_text(encoding="utf-8")


def test_candidate_ports_do_not_collide_with_observed_pa_agent() -> None:
    core = _read("deploy/realtime/env/core.env.example")
    nginx = _read("deployment/nginx/realtime-upstreams/blue.conf")
    start = _read("deploy/realtime/linux/start_linux_l2_candidate.sh")
    assert "DATA_PLATFORM_REALTIME_WS_PORT=28765" in core
    assert "DATA_PLATFORM_LEGACY_PORT=28767" in core
    assert "127.0.0.1:28765" in nginx
    assert "for port in 28765 28766 28767 28768 9108" in start
    assert "DATA_PLATFORM_REALTIME_WS_PORT=8765" not in core


def test_stable_front_preserves_old_and_new_routes() -> None:
    config = _read("deployment/nginx/data-platform-stable-26001.conf")
    assert "listen 192.168.251.1:26001;" in config
    assert "listen 127.0.0.1:26001;" in config
    assert "listen 0.0.0.0:26001" not in config
    assert "ssl_certificate" not in config
    assert "ssl_verify_client" not in config
    assert "include /etc/data-platform/realtime/nginx/upstreams/active.conf;" in config
    assert "^/ws/(raw|l2-book|bars)$" in config
    assert "^/api/v1/realtime/(raw/(replay|locate)|bars/history)$" in config
    assert "proxy_pass http://data_platform_stable_realtime_gateways" in config
    assert "proxy_pass http://data_platform_legacy_compat" in config
    assert "proxy_pass http://data_platform_legacy_backend" in config
    assert "proxy_pass http://data_platform_legacy_factor_ws_backend" in config
    assert "zone data_platform_stable_realtime_gateways 64k" in config
    assert "127.0.0.1:28767" in config
    assert "127.0.0.1:28768" in config
    assert "127.0.0.1:26011" in config
    assert "127.0.0.1:26012" in config
    assert "location = /ws/factor" in config
    assert "^/ws/(quote|poller/l2/(quote|order|transaction))$" in config
    assert "$data_platform_stable_connection_upgrade" in config
    assert "$realtime_connection_upgrade" not in config
    assert "include /etc/data-platform/realtime/nginx/upstreams/active.conf;" in config


def test_blocking_legacy_factor_websocket_has_an_isolated_backend() -> None:
    start = _read(
        "deploy/realtime/linux/start_legacy_factor_ws_backend_26012.sh"
    )
    install = _read("deploy/realtime/linux/install_stage7.sh")
    cutover = _read("deploy/realtime/linux/cutover_stable_26001.sh")
    assert "data-platform-legacy-factor-ws-26012" in start
    assert "--host 127.0.0.1 --port 26012 --workers 1" in start
    assert "OLD_26001_CHANGED=FALSE" in start
    assert "data-platform-legacy-factor-ws-backend-26012-start" in install
    assert "http://127.0.0.1:26012/health" in cutover
    assert "cycle_compat_backend" in cutover
    assert "data-platform-legacy-data-api-26011.service" in cutover
    assert "data-platform-legacy-factor-ws-26012.service" in cutover
    assert 'systemctl kill --kill-who=main --signal=KILL "${unit}"' in cutover
    assert '${current_pid} != "${previous_pid}"' in cutover
    assert "--property=TimeoutStopSec=10s --property=KillMode=mixed" in start


def test_cutover_is_exactly_approved_fenced_and_reversible() -> None:
    cutover = _read("deploy/realtime/linux/cutover_stable_26001.sh")
    rollback = _read("deploy/realtime/linux/rollback_stable_26001.sh")
    reconcile = _read("deploy/realtime/linux/reconcile_fitted_allowlist.sh")
    assert "APPROVE_STABLE_26001_V1" in cutover
    assert "inventory_stable_26001_connections" in cutover
    assert "existing_connection_count=" in cutover
    assert "ALLOW_BOUNDED_RECONNECT ${expected_commit}" in cutover
    assert "existing stable-port connections require exact bounded-reconnect approval" in cutover
    for value in (
        "data_api.pid",
        "data_api.release",
        "data_api.commit",
        "data_api.cmdline_sha256",
        "fitted_socket.inode",
        "fitted_socket.uid",
        "fitted_socket.gid",
        "fitted_socket.mode",
        "fitted_socket.parent.path",
        "fitted_socket.parent.uid",
        "fitted_socket.parent.gid",
        "fitted_socket.parent.mode",
    ):
        assert value in cutover
    assert "kill -TERM \"${old_pid}\"" in cutover
    assert "kill -KILL \"${old_pid}\"" in cutover
    assert "systemctl kill --kill-who=main --signal=KILL m1-l2-fitted.service" in cutover
    assert "systemctl show -p MainPID --value m1-l2-fitted.service" in cutover
    assert "systemctl reset-failed m1-l2-fitted.service" in cutover
    assert 'ss -H -lxnp | grep -F -- "${old_socket}"' in cutover
    assert "legacy fitted socket is still listening after its unit stopped" in cutover
    assert "candidate_socket_moved" in cutover
    assert "fitted_stop_started" in cutover
    assert "data_api_stop_started" in cutover
    assert "if [[ ${candidate_socket_moved} -eq 1 ]]" in cutover
    assert "M1_L2_FITTED_WS_TOKEN=" in cutover
    assert "hmac.compare_digest(legacy, candidate)" in cutover
    assert "candidate fitted credential differs from the retained contract" in cutover
    assert "reconcile_fitted_allowlist.sh" in cutover
    assert 'check "${expected_commit}"' in cutover
    assert "M1_L2_FITTED_WS_ALLOWED_SYMBOLS" in reconcile
    assert "DATA_PLATFORM_FITTED_ALLOWED_SYMBOLS" in reconcile
    assert "subscription_parity_manifest.v1" in reconcile
    for period in ("l2quote", "l2order", "l2transaction"):
        assert period in reconcile
    assert "legacy fitted allow-list differs from the approved L2 subscriptions" in reconcile
    assert "candidate fitted allow-list differs from the retained contract" in reconcile
    assert 'install -d -m 2770 -o root -g dp-realtime "${state_root}"' in reconcile
    assert 'install -d -m 0750 -o root -g dp-realtime "${state_root}"' not in reconcile
    assert "os.replace(temporary, core)" in reconcile
    assert 'chown "${old_socket_uid}:${old_socket_gid}" "${old_socket}"' in cutover
    assert 'chmod "${old_socket_mode_octal}" "${old_socket}"' in cutover
    assert "chown dp-realtime-fitted:dp-realtime" not in cutover
    assert "killall" not in cutover and "pkill" not in cutover
    assert "QMT_SOURCE_CHANGED=FALSE" in cutover
    assert 'systemd-run --unit="data-platform-legacy-data-api-rollback-${operation_id}"' in rollback
    assert "systemctl start m1-l2-fitted.service" in rollback
    assert "OLD_DATA_API_RESTORED=TRUE" in rollback
    capture = _read("scripts/verify/capture_stable_26001_baseline.py")
    assert '"cmdline_sha256": hashlib.sha256(cmdline).hexdigest()' in capture
    assert '"inode": socket_stat.st_ino' in capture
    assert '"uid": parent_stat.st_uid' in capture
    assert '"mode": stat.S_IMODE(parent_stat.st_mode)' in capture
    assert "qmt-trade-records-api.service" in capture
    assert "qmt-kline-api.service" in capture


def test_fitted_gateway_refuses_to_replace_owned_socket() -> None:
    service = _read("realtime/runtime/role_service.py")
    unit = _read("deployment/systemd/data-platform-realtime-fitted-gateway.service")
    core = _read("deploy/realtime/env/core.env.example")
    cutover = _read("deploy/realtime/linux/cutover_stable_26001.sh")
    managed_socket = (
        "/run/data-platform-realtime/fitted-gateway/fitted-candidate.sock"
    )
    assert "socket_path.exists()" in service
    assert "fitted socket path must be absolute and unowned before bind" in service
    assert "RestrictAddressFamilies=AF_UNIX" in unit
    assert "LoadCredential=fitted-ws-token:" in unit
    assert "RuntimeDirectory=data-platform-realtime/fitted-gateway" in unit
    assert "RuntimeDirectoryMode=0750" in unit
    assert f"DATA_PLATFORM_FITTED_SOCKET={managed_socket}" in core
    assert f"candidate_socket={managed_socket}" in cutover


def test_installer_exposes_fitted_allowlist_reconciler() -> None:
    install = _read("deploy/realtime/linux/install_stage7.sh")
    assert "reconcile_fitted_allowlist.sh" in install
    assert "data-platform-realtime-fitted-allowlist" in install
