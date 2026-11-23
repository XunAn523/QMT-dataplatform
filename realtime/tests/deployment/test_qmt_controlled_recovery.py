from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]


def _read(relative: str) -> str:
    return (ROOT / relative).read_text(encoding="utf-8")


def test_datacenter_failure_is_single_owner_fenced() -> None:
    datacenter = _read(
        "deployment/systemd/data-platform-realtime-qmt-datacenter.service"
    )
    source = _read("deployment/systemd/data-platform-realtime-qmt-source.service")
    recovery = _read("deployment/systemd/data-platform-realtime-qmt-recovery.service")
    assert "Restart=no" in datacenter
    assert "OnFailure=data-platform-realtime-qmt-recovery.service" in datacenter
    assert "BindsTo=data-platform-realtime-qmt-datacenter.service" in source
    assert "Type=oneshot" in recovery
    assert "TimeoutStartSec=1200s" in recovery
    assert "Restart=on-failure" in recovery
    assert "RestartSec=60s" in recovery
    assert "StartLimitIntervalSec=15min" in recovery
    assert "StartLimitBurst=3" in recovery
    assert "TimeoutStartSec=900s" in source
    assert "WatchdogSec=15s" in source
    assert "DATA_PLATFORM_QMT_SUBSCRIBE_RETRY_ATTEMPTS=5" in source
    assert "DATA_PLATFORM_QMT_WHOLE_QUOTE_TIMEOUT_SECONDS=30" in source
    assert "/usr/local/libexec/data-platform-realtime-production-legacy-guard" in source
    assert "StartLimitIntervalSec=15min" in source
    assert "MemoryMax=4G" in datacenter


def test_recovery_rejects_old_source_and_verifies_real_subscriptions() -> None:
    recover = _read("deploy/realtime/linux/recover_qmt_source_stack.sh")
    assert "qmt-recovery.lock" in recover
    assert "refusing dual-source recovery" in recover
    assert "verify_qmt_owner_guard" in recover
    assert "--sdk-ready-only" in recover
    assert "--subscription-manifest" in recover
    assert "QMT_CONTROLLED_RECOVERY=PASS" in recover
    assert recover.index("data-platform-realtime-production-legacy-guard >/dev/null") < recover.index('systemctl stop "${source_unit}"')
    assert "systemctl enable" not in recover
    assert "ss -tanH" in recover
    assert "quiet_ticks" in recover
    assert "remain quiescent for five seconds" in recover


def test_recovery_deployment_preserves_websockets_and_boot_policy() -> None:
    apply = _read("deploy/realtime/linux/apply_qmt_controlled_recovery.sh")
    assert "stable WebSocket connection count fell" in apply
    assert "ACTIVE_SUBSCRIPTIONS" in apply
    assert "SDK_SUBSCRIPTION_HANDLES" in apply
    assert "WEBSOCKET_SERVICES_RESTARTED=FALSE" in apply
    assert "AUTO_START_CHANGED=FALSE" in apply
    assert "systemctl enable" not in apply
    assert "data-platform-realtime-fitted-guard-refresh" in apply
    assert "data-platform-realtime-legacy-guard.py" in apply


def test_qmt_fixed_ports_are_reserved_from_client_ephemeral_allocation() -> None:
    reserve = _read("deploy/realtime/linux/apply_qmt_reserved_ports.sh")
    roll = _read("deploy/realtime/linux/roll_forward_realtime_release.sh")
    assert "net.ipv4.ip_local_reserved_ports" in reserve
    assert "{58609, 58620, 58621}" in reserve
    assert "QMT_RESERVED_PORTS=PASS" in reserve
    assert "apply_qmt_reserved_ports.sh" in roll


def test_post_fitted_guard_refresh_is_atomic_and_audited() -> None:
    refresh = _read(
        "deploy/realtime/linux/refresh_legacy_guard_after_fitted_ha.sh"
    )
    wrapper = _read("deploy/realtime/linux/verify_production_legacy_guard.sh")
    assert "legacy-guard-baseline-history" in refresh
    assert "allowed_inactive_units=allowed" in refresh
    assert "m1-l2-fitted.service" in refresh
    assert "grep -q nginx" in refresh
    assert "data-platform-fitted-uds.conf" in wrapper
    assert "--allow-inactive-unit m1-l2-fitted.service" in wrapper
    assert "data-platform-realtime-legacy-parquet-writer.service" in wrapper
    assert "--allow-inactive-unit quant-qmt-cold-archive.service" in wrapper
    assert "inactive+=(quant-qmt-cold-archive.service)" in refresh
    assert 'guard_args+=(--allow-inactive-unit "${unit}")' in refresh
    for retired_ingress in (
        "/tmp/xuanling-qmt-l2quote-dev.sock",
        "/tmp/xuanling-qmt-l2order-dev.sock",
        "/tmp/xuanling-qmt-l2transaction-dev.sock",
        "/tmp/xuanling-qmt-latest-dev.sock",
        "/tmp/xuanling-qmt-cold-handoff-dev.sock",
    ):
        assert retired_ingress in wrapper
    assert "retired legacy QMT ingress still exists" in wrapper
    assert '"${guard_program}"' in wrapper
