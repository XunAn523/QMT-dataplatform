from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]


def test_isolation_rolls_only_legacy_gateway_replicas_and_is_reversible() -> None:
    script = (ROOT / "deploy/realtime/linux/hotfix_original_poller_ws_isolation.sh").read_text(
        encoding="utf-8"
    )
    assert 'rev-parse origin/dev' in script
    assert '.data-platform-release-commit' in script
    assert 'flock -n 9' in script
    assert 'trap rollback ERR' in script
    assert 'data-platform-realtime-legacy-gateway-replica.service' in script
    assert 'data-platform-realtime-legacy-gateway.service' in script
    assert 'changed_units+=("${unit}")' in script
    assert 'systemctl restart "${unit}"' in script
    assert 'probe_original_poller_ws.py' in script
    assert 'DATA_PLATFORM_REALTIME_RELEASE_COMMIT=${expected_commit}' in script
    assert 'legacy-gateway-release-commit' in script
    assert 'data-platform-original-poller-ws-probe.py' in script
    assert 'QMT_SOURCE_CHANGED=FALSE' in script
    assert 'systemctl restart data-platform-realtime-qmt-source' not in script
    assert 'systemctl restart nginx' not in script
    assert 'systemctl restart data-platform-realtime-raw-worker' not in script


def test_original_poller_probe_checks_all_four_routes_without_credentials() -> None:
    probe = (ROOT / "scripts/verify/probe_original_poller_ws.py").read_text(
        encoding="utf-8"
    )
    for path in ("/ws/quote", "/ws/poller/l2/quote", "/ws/poller/l2/order",
                 "/ws/poller/l2/transaction"):
        assert path in probe
    assert '"quote_snapshot"' in probe
    assert '"l2_snapshot"' in probe
    assert '"subscribed"' in probe
    assert 'Authorization' not in probe


def test_long_run_monitor_checks_original_ws_after_isolation() -> None:
    monitor = (ROOT / "scripts/verify/monitor_realtime_production.py").read_text(
        encoding="utf-8"
    )
    assert 'LEGACY_GATEWAY_RELEASE_MARKER.is_file()' in monitor
    assert 'checks["original_poller_ws_ready"]' in monitor
    assert 'LEGACY_WS_PROBE' in monitor
