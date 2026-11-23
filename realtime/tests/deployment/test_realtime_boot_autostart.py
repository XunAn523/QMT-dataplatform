from pathlib import Path


ROOT = Path(__file__).parents[3]


def _read(relative: str) -> str:
    return (ROOT / relative).read_text(encoding="utf-8")


def test_realtime_target_owns_the_complete_production_topology() -> None:
    target = _read("deployment/systemd/data-platform-realtime.target")
    required = {
        "data-platform-realtime-archive-worker.service",
        "data-platform-realtime-bar-worker-replica.service",
        "data-platform-realtime-bar-worker.service",
        "data-platform-realtime-checkpoint-worker.service",
        "data-platform-realtime-compat-writer.service",
        "data-platform-realtime-fitted-gateway-replica.service",
        "data-platform-realtime-fitted-gateway.service",
        "data-platform-realtime-l2-worker-replica.service",
        "data-platform-realtime-l2-worker.service",
        "data-platform-realtime-legacy-api-replica.service",
        "data-platform-realtime-legacy-api.service",
        "data-platform-realtime-legacy-factor-api-replica.service",
        "data-platform-realtime-legacy-factor-api.service",
        "data-platform-realtime-legacy-gateway-replica.service",
        "data-platform-realtime-legacy-gateway.service",
        "data-platform-realtime-legacy-parquet-writer.service",
        "data-platform-realtime-metrics-worker.service",
        "data-platform-realtime-qmt-recovery.service",
        "data-platform-realtime-raw-worker.service",
        "data-platform-realtime-ws-gateway-replica.service",
        "data-platform-realtime-ws-gateway.service",
    }
    assert all(unit in target for unit in required)
    assert "data-platform-realtime-qmt-datacenter.service" not in target
    assert "data-platform-realtime-qmt-source.service" not in target
    assert (
        "After=network-online.target systemd-tmpfiles-setup.service "
        "data-platform-realtime-qmt-recovery.service"
    ) in target
    assert "WantedBy=multi-user.target" in target


def test_boot_contract_recreates_stable_fitted_directory_before_nginx() -> None:
    tmpfiles = _read("deployment/tmpfiles.d/data-platform-realtime.conf")
    nginx = _read(
        "deployment/systemd/nginx.service.d/50-data-platform-realtime-resilience.conf"
    )
    assert "d /run/m1-l2-fitted 0750 xuanling xuanling - -" in tmpfiles
    assert (
        "d /var/lib/data-platform/realtime/raw-wal 0770 "
        "dp-realtime-raw dp-realtime - -"
    ) in tmpfiles
    assert "chown --reference=/run/m1-l2-fitted" in nginx


def test_qmt_source_starts_after_but_does_not_require_cold_parquet_writer() -> None:
    source = _read("deployment/systemd/data-platform-realtime-qmt-source.service")
    writer = "data-platform-realtime-legacy-parquet-writer.service"
    assert writer in next(line for line in source.splitlines() if line.startswith("Wants="))
    assert f"Requires={writer}" not in source
    assert writer in next(line for line in source.splitlines() if line.startswith("After="))
    assert "for attempt in {1..120}" in source
    assert "/dev/tcp/$${DATA_PLATFORM_QMT_SDK_HOST}/$${DATA_PLATFORM_QMT_SDK_PORT}" in source
    assert source.index("/dev/tcp/") < source.index("linux_l2_source --check-service")


def test_cold_chain_hotfixes_guard_qmt_source_isolation() -> None:
    decoupling = _read("deploy/realtime/linux/decouple_qmt_source_cold_chain.sh")
    parquet = _read("deploy/realtime/linux/hotfix_legacy_parquet_writer.sh")
    assert 'grep -Fx "${writer_unit}"' in decoupling
    assert "SOURCE_RESTARTED=FALSE" in decoupling
    assert 'grep -Fx "${unit}"' in parquet
    assert "/usr/bin/env DATA_PLATFORM_REALTIME_RELEASE_COMMIT=" in parquet
    assert 'systemctl restart "${unit}"' in parquet


def test_l2_scheduling_tune_is_rolling_and_guards_raw_ws() -> None:
    tune = _read("deploy/realtime/linux/tune_l2_worker_scheduling.sh")
    assert "local unit cpu root temporary\n  unit=$1\n  cpu=$2" in tune
    assert "CPUAffinity=${cpu}" in tune
    assert "CPUSchedulingPolicy=rr" in tune
    assert "CPUSchedulingPriority=10" in tune
    assert "LimitRTPRIO=10" in tune
    assert "value >= 5000" in tune
    assert "real-market acceptance retains its frozen 10,000-sample minimum" in tune
    assert tune.index('restart_and_verify "${replica_unit}"') < tune.index(
        'restart_and_verify "${primary_unit}"'
    )
    assert "data-platform-realtime-ws-gateway.service" in tune
    assert "data-platform-realtime-ws-gateway-replica.service" in tune
    assert "RAW_WS_RESTARTED=FALSE" in tune


def test_boot_installer_enables_without_rebooting_the_server() -> None:
    installer = _read("deploy/realtime/linux/install_realtime_boot_autostart.sh")
    assert "id -u xuanling" in installer
    assert "getent group dp-realtime" in installer
    assert "id -u dp-realtime" not in installer
    assert "systemctl enable data-platform-realtime.target" in installer
    assert "data-platform-realtime-qmt-source.service" in installer
    assert "systemctl start data-platform-realtime.target" in installer
    assert "systemctl start data-platform-realtime-long-run-monitor.service" not in installer
    assert '"long_run_monitor_deferred_to_timer": True' in installer
    assert "systemctl start nginx.service" in installer
    assert "systemd-tmpfiles --create" in installer
    assert 'echo "ACTIVE_UNITS=${active}"' in installer
    assert "data-platform-realtime-cold-query.service" in installer
    assert "ACTIVE_SUBSCRIPTIONS=${active_subscriptions}" in installer
    assert "REBOOT_TESTED=FALSE" in installer
    assert "NEXT_REBOOT_VALIDATION_REQUIRED=TRUE" in installer
    assert "systemctl stop --no-block m1-l2-fitted.service" in installer
    assert "systemctl kill --kill-who=main --signal=KILL m1-l2-fitted.service" in installer
    assert "systemctl disable m1-l2-fitted.service" in installer
    assert "rollback_legacy_fitted_handoff" in installer
    assert "stable_fitted_owner=" in installer
    assert "users:((\"nginx\"," in installer
    assert "stable fitted socket is owned by an unexpected process" in installer
    assert installer.count('systemd-tmpfiles --create "${tmpfiles_target}"') == 2
    assert '"qmt-trade-records-api.service"' in installer
    assert '"qmt-kline-api.service"' in installer
    assert '"comparison": "active-state"' in installer
    assert 'if any(" inode=* " not in line for line in listeners)' in installer
    assert "realtime stack failed to activate every required service" in installer
    assert "required_units_active" in installer
    assert 'for unit in "${required_units[@]}"' in installer
    assert '"active_units": int(os.environ["ACTIVE_UNITS"])' in installer
    assert "systemctl reboot" not in installer
    assert "shutdown -r" not in installer


def test_real_market_acceptance_timer_survives_reboot() -> None:
    timer = _read(
        "deployment/systemd/data-platform-realtime-real-market-acceptance-20260921.timer"
    )
    service = _read(
        "deployment/systemd/data-platform-realtime-real-market-acceptance-20260921.service"
    )
    assert "OnCalendar=2026-09-21 09:35:00 Asia/Shanghai" in timer
    assert "Persistent=true" in timer
    assert "WantedBy=timers.target" in timer
    assert "Requires=data-platform-realtime.target" in service
    assert "accept_realtime_market_session" not in service
    assert "data-platform-realtime-real-market-acceptance.py" in service
    assert "--duration-seconds 900" in service
