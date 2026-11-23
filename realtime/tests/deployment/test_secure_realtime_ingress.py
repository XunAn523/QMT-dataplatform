from pathlib import Path
import re


ROOT = Path(__file__).resolve().parents[3]


def _read(relative: str) -> str:
    return (ROOT / relative).read_text(encoding="utf-8")


def test_ingress_is_private_tls_without_consumer_identity_or_connection_quota() -> None:
    nginx = _read("deployment/nginx/data-platform-realtime.conf")
    assert "listen 192.168.251.1:443 ssl;" in nginx
    assert "server_name __REALTIME_SERVER_NAME__;" in nginx
    assert "ssl_protocols TLSv1.3;" in nginx
    assert "ssl_verify_client" not in nginx
    assert "ssl_client_certificate" not in nginx
    assert "ssl_crl" not in nginx
    assert "limit_conn" not in nginx
    assert "Authorization" not in nginx
    assert "X-Client-Cert-Subject" not in nginx
    assert (
        "include /etc/data-platform/realtime/nginx/upstreams/active.conf;" in nginx
    )
    assert "location ~ ^/ws/(raw|l2-book|bars)$" in nginx
    assert "location = /auth/token/refresh" not in nginx
    assert "data_platform_token_renewal_gateways" not in nginx
    ws = re.search(r"location ~ \^/ws/.+?\n    }", nginx, re.DOTALL)
    assert ws is not None and "data_platform_secure_realtime_gateways" in ws.group()


def test_secure_ingress_installer_fails_closed_and_preserves_live_entry() -> None:
    installer = _read(
        "deploy/realtime/linux/install_secure_realtime_ingress.sh"
    )
    assert "realtime.example.invalid" in installer
    assert "openssl x509" in installer
    assert "openssl pkey" in installer
    assert "client-ca.pem" not in installer
    assert "client-crl.pem" not in installer
    assert "nginx -t" in installer
    assert "systemctl reload nginx.service" in installer
    assert "if ! ingress_ready && (( before_connections == 0 )); then" in installer
    assert "systemctl restart nginx.service" in installer
    assert "if [[ ${socket_migration} == controlled_restart_zero_connections ]]" in installer
    assert "192.168.251.1:443" in installer
    assert "REALTIME_TRUSTED_INTRANET_INGRESS=PASS" in installer
    assert "anonymous TLS probe failed" in installer
    assert "before_connections == 0" in installer
    assert "controlled_restart_zero_connections" in installer
    assert "NGINX_SOCKET_MIGRATION=" in installer
    assert "stable WebSocket connection count fell" in installer
    assert "WEBSOCKETS_RESTARTED=FALSE" in installer
    assert "AUTO_START_CHANGED=FALSE" in installer


def test_green_installer_builds_an_immutable_release_and_renders_server_name() -> None:
    installer = _read("deploy/realtime/linux/install_blue_green_gateway.sh")
    assert ".data-platform-release-commit" in installer
    assert "git_source[@]}\" archive" in installer
    assert "provisioned.json" in installer
    assert "s/__REALTIME_SERVER_NAME__/${server_name}/g" in installer
    assert "systemctl reload nginx" in installer
    assert "systemctl restart nginx" not in installer


def test_green_gateways_can_follow_the_production_target_on_boot() -> None:
    for name in (
        "data-platform-realtime-ws-gateway-green.service",
        "data-platform-realtime-ws-gateway-green-replica.service",
    ):
        unit = _read(f"deployment/systemd/{name}")
        assert "[Install]" in unit
        assert "WantedBy=data-platform-realtime.target" in unit


def test_roll_forward_installs_but_does_not_activate_secure_ingress() -> None:
    roll = _read("deploy/realtime/linux/roll_forward_realtime_release.sh")
    assert "/usr/local/libexec/data-platform-realtime-secure-ingress" in roll
    assert "install_secure_realtime_ingress.sh" in roll
    assert "data-platform-realtime-secure-ingress " not in roll
    assert "/usr/local/libexec/data-platform-realtime-internal-pki" in roll
    assert "DATA_PLATFORM_REALTIME_ACCESS_MODE=trusted-intranet" in roll
    assert "DATA_PLATFORM_REALTIME_WS_MAX_CONNECTIONS=0" in roll
    assert "resume-hmac-secret" in roll


def test_internal_pki_provisioning_is_non_overwriting_and_private() -> None:
    provision = _read("deploy/realtime/linux/provision_realtime_internal_pki.sh")
    assert "refusing to overwrite existing PKI path" in provision
    assert "umask 0077" in provision
    assert "chmod 0600" in provision
    assert "subjectAltName=${san}" in provision
    assert "extendedKeyUsage=clientAuth" in provision
    assert "openssl s_client" in provision
    assert "issue_realtime_consumer_token.py" in provision
    assert "SECURE_WEBSOCKET_SUBSCRIPTION=PASS" in provision
    assert "PRIVATE_KEYS_EXPOSED=FALSE" in provision
    assert "systemctl restart" not in provision


def test_consumer_lifecycle_supports_issue_renew_revoke_and_expiry_monitoring() -> None:
    manager = _read("deploy/realtime/linux/manage_realtime_consumer.sh")
    installer = _read("deploy/realtime/linux/install_realtime_consumer_lifecycle.sh")
    ingress = _read("deploy/realtime/linux/install_secure_realtime_ingress.sh")
    service = _read("deployment/systemd/data-platform-realtime-credential-monitor.service")
    timer = _read("deployment/systemd/data-platform-realtime-credential-monitor.timer")
    for action in (
        "issue)",
        "token)",
        "renew)",
        "enable-renewal)",
        "disable-renewal)",
        "revoke)",
        "list)",
        "check)",
    ):
        assert action in manager
    assert "consumer-entitlements" in manager
    assert "openssl ca" in manager
    assert "client-crl.pem" in manager
    assert "server-chain.pem" in manager
    assert "server-key.pem" in manager
    assert "REALTIME_SERVER_CREDENTIALS=HEALTHY" in manager
    assert "check|list) ;;" in manager
    assert "*) initialize_ca ;;" in manager
    assert manager.index("check|list) ;;") < manager.index('case "${action}" in', manager.index("check|list) ;;"))
    assert "client_ca" not in ingress
    assert "client_crl" not in ingress
    assert "systemctl reload nginx.service" in manager
    assert "wait_for_revocation" in manager
    assert "revoked consumer certificate is still accepted by Nginx" in manager
    assert '"https://${server_name}/ws/l2-book"' in manager
    assert '--resolve "${server_name}:443:127.0.0.1"' in manager
    assert "https://127.0.0.1/ws/l2-book" not in manager
    assert "systemctl enable --now data-platform-realtime-credential-monitor.timer" in installer
    assert "AUTO_START_ENABLED=TRUE" in installer
    assert "OnFailure=data-platform-realtime-alert@%n.service" in service
    assert "OnUnitActiveSec=6h" in timer
    assert "WantedBy=timers.target" in timer


def test_consumer_manual_describes_trusted_intranet_and_legacy_entries() -> None:
    manual = _read("docs/realtime/20260915_实时数据接口与调用手册.md")
    assert "wss://192.168.251.1/ws/raw" in manual
    assert "443 精确绑定到 `192.168.251.1`" in manual
    assert "26001 已由新实时兼容入口接管" in manual
    assert "不要求客户端证书、JWT" in manual
    assert "DATA_PLATFORM_REALTIME_WS_MAX_CONNECTIONS=0" in manual
    assert "/auth/token/refresh` 不属于新版本合同" in manual
    assert "异机容灾不在本文范围" in manual
    assert "443 当前不能视为已经启用的生产入口" not in manual
    assert "当前旧 Poller 同时拥有" not in manual
