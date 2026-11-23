from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]


def _read(path: str) -> str:
    return (ROOT / path).read_text(encoding="utf-8")


def test_private_plain_and_loopback_compatibility_share_one_route_contract() -> None:
    nginx = _read("deployment/nginx/data-platform-stable-26001.conf")
    assert "listen 192.168.251.1:26001;" in nginx
    assert "listen 127.0.0.1:26001;" in nginx
    assert "listen 0.0.0.0:26001" not in nginx
    assert "ssl_certificate" not in nginx
    assert "ssl_verify_client" not in nginx
    assert "include /etc/data-platform/realtime/nginx/upstreams/active.conf;" in nginx
    for route in (
        "^/ws/(raw|l2-book|bars)$",
        "^/ws/(quote|poller/l2/(quote|order|transaction))$",
        "location = /ws/factor",
        "^/api/v1/realtime/(raw/(replay|locate)|bars/history)$",
        "location / {",
    ):
        assert route in nginx


def test_migration_is_git_bound_reversible_and_does_not_restart_data_workers() -> None:
    prepare = _read("deploy/realtime/linux/prepare_ingress_26001_tls_release.sh")
    assert 'rev-parse origin/dev' in prepare
    assert 'git_source[@]}" archive' in prepare
    assert 'RUNTIME_LINKS_CHANGED=FALSE' in prepare
    assert '/opt/data-platform/venv-realtime' not in prepare
    script = _read("deploy/realtime/linux/consolidate_ingress_26001_tls.sh")
    assert 'rev-parse origin/dev' in script
    assert '.data-platform-release-commit' in script
    assert 'openssl x509 -in "${server_chain}" -checkip 192.168.251.1' in script
    assert 'cp --preserve=mode,ownership,timestamps "${stable_conf}"' in script
    assert 'cp --preserve=mode,ownership,timestamps "${old_tls_conf}"' in script
    assert 'trap rollback ERR' in script
    assert 'nginx -t' in script
    assert 'systemctl restart nginx.service' in script
    assert 'https://192.168.251.1:26001/ready' in script
    assert 'http://127.0.0.1:26001/ready' in script
    assert 'systemctl start data-platform-realtime-long-run-monitor.service' in script
    assert 'systemctl restart data-platform-realtime-qmt-source' not in script
    assert 'systemctl restart data-platform-realtime-ws-gateway' not in script


def test_retired_443_cannot_be_reintroduced_by_ingress_installers() -> None:
    secure = _read("deploy/realtime/linux/install_secure_realtime_ingress.sh")
    green = _read("deploy/realtime/linux/install_blue_green_gateway.sh")
    boot = _read("deploy/realtime/linux/install_realtime_boot_autostart.sh")
    monitor = _read("scripts/verify/monitor_realtime_production.py")
    marker = "/etc/data-platform/realtime/ingress-26001-tls-active"
    assert marker in secure and "exit 1" in secure
    plain_marker = "/etc/data-platform/realtime/ingress-26001-plain-active"
    assert marker in green and plain_marker in green
    assert "CONSOLIDATED_26001=TRUE" in green
    branch = green.split('if [[ -f /etc/data-platform/realtime/ingress-26001-tls-active', 1)[1].split('exit 0', 1)[0]
    assert 'systemctl daemon-reload' in branch
    assert 'systemd-analyze verify' in branch
    assert marker in boot and "https://192.168.251.1:26001/health" in boot
    assert plain_marker in boot and "http://192.168.251.1:26001/health" in boot
    assert 'Path("/etc/nginx/conf.d/data-platform-stable-26001.conf")' in monitor
    assert "443 in listeners" in monitor
