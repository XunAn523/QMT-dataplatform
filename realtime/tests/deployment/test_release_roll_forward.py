from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]


def _read(relative: str) -> str:
    return (ROOT / relative).read_text(encoding="utf-8")


def test_release_roll_forward_is_replica_first_and_source_last() -> None:
    script = _read("deploy/realtime/linux/roll_forward_realtime_release.sh")
    assert script.index("ws-gateway-replica.service") < script.index(
        "ws-gateway.service"
    )
    assert script.index("legacy-gateway-replica.service") < script.index(
        "legacy-gateway.service"
    )
    assert script.index("fitted-gateway-replica.service") < script.index(
        "fitted-gateway.service"
    )
    assert script.index("data-platform-realtime-qmt-recovery.service") > script.index(
        "data-platform-realtime-fitted-gateway.service"
    )


def test_release_roll_forward_is_exact_fenced_and_boot_neutral() -> None:
    script = _read("deploy/realtime/linux/roll_forward_realtime_release.sh")
    unit_publish = script.index('"${release_root}/deployment/systemd/${unit}"')
    env_update = script.index('EXPECTED_COMMIT="${expected_commit}" CORE_ENV="${core_env}"')
    assert unit_publish < env_update
    assert "systemctl daemon-reload" in script
    reset_failed = 'systemctl reset-failed "${unit}" 2>/dev/null || true'
    assert reset_failed in script
    assert script.index(reset_failed) < script.index(
        'systemctl restart "${unit}"'
    )
    assert "data-platform-realtime-production-legacy-guard" in script
    assert "data-platform-realtime-qmt-recovery" in script
    assert script.index("systemctl reset-failed data-platform-realtime-qmt-recovery.service") < script.index("systemctl start data-platform-realtime-qmt-recovery.service")
    assert ".data-platform-release-commit" in script
    assert "venv-realtime-core" in script
    assert "venv-realtime-qmt" in script
    assert "stable WebSocket consumers did not reconnect" in script
    assert "DATA_PLATFORM_REALTIME_RELEASE_COMMIT=${expected_commit}" in script
    assert "ROLL_FORWARD_FAILED line=" in script
    assert "for attempt in $(seq 1 150)" in script
    assert "unit did not expose the expected active release" in script
    assert "retire_release_pin_dropin" in script
    assert (
        "retire_release_pin_dropin data-platform-realtime-archive-worker.service archive-worker"
        in script
    )
    assert "90-hotfix-release.conf" in script
    assert "refusing to remove an unrecognized release-pin drop-in" in script
    assert "systemctl enable" not in script
    assert "AUTO_START_CHANGED=FALSE" in script


def test_release_roll_forward_activates_and_probes_the_isolated_cold_api() -> None:
    script = _read("deploy/realtime/linux/roll_forward_realtime_release.sh")
    assert script.count("data-platform-realtime-cold-query.service") == 2
    restart_loop = script.index("# Persistence and compute first")
    cold_restart = script.index(
        "data-platform-realtime-cold-query.service", restart_loop
    )
    source_recovery = script.index(
        "data-platform-realtime-qmt-recovery.service", restart_loop
    )
    assert cold_restart < source_recovery
    assert "http://127.0.0.1:28769/health" in script
    assert "ss -Hltn 'sport = :28769'" in script


def test_versioned_units_preserve_production_hotfix_resource_limits() -> None:
    checkpoint = _read(
        "deployment/systemd/data-platform-realtime-checkpoint-worker.service"
    )
    l2_primary = _read(
        "deployment/systemd/data-platform-realtime-l2-worker.service"
    )
    l2_replica = _read(
        "deployment/systemd/data-platform-realtime-l2-worker-replica.service"
    )
    assert "MemoryMax=8G" in checkpoint
    assert "MemoryMax=3G" in l2_primary
    assert "MemoryMax=3G" in l2_replica


def test_live_release_prepare_is_atomic_and_does_not_touch_production_marker() -> None:
    script = _read("deploy/realtime/linux/prepare_realtime_release.sh")
    core_ready = script.index('touch "${core_marker}"')
    qmt_ready = script.index('touch "${qmt_marker}"')
    core_publish = script.index(
        'ln -sfn "${release_root}/venv" /opt/data-platform/venv-realtime-core'
    )
    qmt_publish = script.index(
        'ln -sfn "${qmt_runtime}" /opt/data-platform/venv-realtime-qmt'
    )
    release_mode = script.index('chmod 0755 "${temporary}"')
    release_publish = script.index('mv -T "${temporary}" "${release_root}"')
    assert release_mode < release_publish
    assert "tar --warning=no-timestamp -xf -" in script
    assert core_ready < core_publish
    assert qmt_ready < core_publish < qmt_publish
    assert "systemctl restart" not in script
    assert "qmt-production-enabled" not in script
    assert "PRODUCTION_MARKER_CHANGED=FALSE" in script


def test_archive_hotfix_is_exact_observed_and_source_neutral() -> None:
    script = _read("deploy/realtime/linux/hotfix_realtime_archive_worker.sh")
    unit = _read("deployment/systemd/data-platform-realtime-archive-worker.service")
    assert ".data-platform-release-commit" in script
    assert "90-hotfix-release.conf" in script
    assert '"${release_root}/deployment/systemd/${unit}"' in script
    assert "DATA_PLATFORM_REALTIME_RELEASE_COMMIT=${expected_commit}" in script
    assert "--role archive-worker" in script
    assert 'Environment=PYTHONPATH=${release_root}' in script
    assert "ExecStart=/usr/bin/env DATA_PLATFORM_REALTIME_RELEASE_COMMIT=" in script
    assert "NRestarts" in script
    assert "observe_seconds" in script
    assert "stable 26001 connection count fell" in script
    assert "SOURCE_PID_CHANGED=FALSE" in script
    assert "systemctl enable" not in script
    assert "AUTO_START_CHANGED=FALSE" in script
    assert "WatchdogSec=0" in unit
    assert "TimeoutStopSec=10min" in unit
    assert "89-hotfix-stop.conf" in script
    assert "'Restart=no'" in script
    assert "'TimeoutStopSec=60s'" in script
    assert 'systemctl stop "${unit}" || true' in script
