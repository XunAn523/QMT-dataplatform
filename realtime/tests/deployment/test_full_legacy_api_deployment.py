from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]


def _read(path: str) -> str:
    return (ROOT / path).read_text(encoding="utf-8")


def test_permanent_legacy_api_units_run_only_current_release_code() -> None:
    for name, port in (
        ("data-platform-realtime-legacy-api.service", "26011"),
        ("data-platform-realtime-legacy-factor-api.service", "26012"),
        ("data-platform-realtime-legacy-api-replica.service", "26013"),
        ("data-platform-realtime-legacy-factor-api-replica.service", "26014"),
    ):
        unit = _read(f"deployment/systemd/{name}")
        assert "/opt/data-platform/venv-realtime-core/bin/python" in unit
        assert "realtime.legacy_compat.full_app:app" in unit
        assert f"--port {port}" in unit
        assert "/opt/projects/quant/releases" not in unit
        assert "EnvironmentFile=/etc/data-platform/realtime/core.env" in unit
        assert "WantedBy=" not in unit


def test_candidate_start_is_parallel_and_does_not_enable_units() -> None:
    script = _read("deploy/realtime/linux/start_full_legacy_api_candidates.sh")
    assert "26111" in script and "26112" in script
    assert "systemd-run" in script
    assert "systemctl enable" not in script
    assert 'DATA_PLATFORM_PROJECT_ROOT="${release_root}"' in script
    assert "data-platform-realtime-qmt-source.service -p MainPID" in script
    assert "FULL_LEGACY_API_CANDIDATES=PASS" in script


def test_full_legacy_cutover_uses_replica_first_and_has_automatic_rollback() -> None:
    script = _read("deploy/realtime/linux/cutover_full_legacy_api.sh")
    active = script[script.index("trap rollback ERR") :]
    replica_start = active.index(
        "systemctl start data-platform-realtime-legacy-api-replica.service"
    )
    old_stop = active.index("systemctl stop data-platform-legacy-data-api-26011.service")
    primary_start = active.index("systemctl start data-platform-realtime-legacy-api.service")
    assert replica_start < old_stop < primary_start
    assert "trap rollback ERR" in script
    assert "data-platform-legacy-backend-26011-start" in script
    assert "FULL_LEGACY_API_CUTOVER=PASS" in script


def test_nginx_keeps_both_current_release_legacy_replicas() -> None:
    nginx = _read("deployment/nginx/data-platform-stable-26001.conf")
    for port in (26011, 26012, 26013, 26014):
        assert f"127.0.0.1:{port}" in nginx
    assert nginx.count("least_conn;") >= 4


def test_legacy_parquet_cutover_has_exclusive_owner_and_rollback() -> None:
    script = _read("deploy/realtime/linux/cutover_legacy_parquet.sh")
    assert "old cold handoff still has an established producer" in script
    assert "trap rollback ERR" in script
    old_stop = script.index("systemctl stop quant-qmt-cold-archive.service")
    new_start = script.index(
        "systemctl start data-platform-realtime-legacy-parquet-writer.service"
    )
    assert old_stop < new_start
    assert "systemctl disable quant-qmt-cold-archive.service m1-l2-fitted.service" in script
    assert "NEW_AUTO_START_ENABLED=FALSE" in script


def test_legacy_parquet_writer_bounds_library_threads_outside_hot_path() -> None:
    unit = _read("deployment/systemd/data-platform-realtime-legacy-parquet-writer.service")
    assert "Environment=ARROW_NUM_THREADS=2" in unit
    assert "Environment=POLARS_MAX_THREADS=2" in unit
    assert "Environment=OPENBLAS_NUM_THREADS=1" in unit
    assert "Environment=DATA_PLATFORM_LEGACY_PARQUET_RECOVERY_TAIL_RECORDS=16384" in unit
    assert "Environment=DATA_PLATFORM_LEGACY_PARQUET_RECOVERY_BATCH_RECORDS=65536" in unit
    assert "Environment=DATA_PLATFORM_LEGACY_PARQUET_CURSOR_BATCH_RECORDS=256" in unit
    assert "MemoryMax=4G" in unit
    assert "TasksMax=256" in unit
    assert "Slice=data-platform-realtime-cold.slice" in unit


def test_raw_archive_bounds_native_library_threads_outside_hot_path() -> None:
    unit = _read("deployment/systemd/data-platform-realtime-archive-worker.service")
    for setting in (
        "Environment=ARROW_NUM_THREADS=2",
        "Environment=OMP_NUM_THREADS=1",
        "Environment=OPENBLAS_NUM_THREADS=1",
        "Environment=MKL_NUM_THREADS=1",
        "Environment=NUMEXPR_NUM_THREADS=1",
    ):
        assert setting in unit


def test_full_legacy_release_roll_drains_each_backend_before_restart() -> None:
    script = _read("deploy/realtime/linux/roll_full_legacy_api_release.sh")
    assert "set -Eeuo pipefail" in script
    assert 'needle[:-1]+" down;"' in script
    worker_handoff = script.index('wait_for_new_worker_generation "${old_workers}"')
    stable_streak = script.index("verify_stable_streak", worker_handoff)
    drain = script.index('wait_for_zero_backend_connections "${port}"')
    restart = script.index('systemctl restart "${unit}"')
    assert worker_handoff < stable_streak < drain < restart
    assert "new Nginx worker generation did not become ready" in script
    assert "refusing a disruptive restart" in script
    assert "systemctl stop data-platform-realtime-legacy-api-candidate.service" in script
    assert "restore_nginx" in script
    assert "DRAINED_BEFORE_RESTART=TRUE" in script
    assert "qmt_recovery_owns_source" in script
    assert "QMT source PID changed while no controlled recovery owned it" in script
    assert "SOURCE_PID_GUARD=CONTROLLED_RECOVERY_ACTIVE" in script


def test_legacy_parquet_release_roll_is_exact_stable_and_source_neutral() -> None:
    script = _read("deploy/realtime/linux/roll_legacy_parquet_release.sh")
    assert "DATA_PLATFORM_REALTIME_RELEASE_COMMIT=${expected_commit}" in script
    assert "RETIRED_LEGACY_PARQUET_RELEASE_PIN" in script
    assert "refusing to remove an unrecognized legacy Parquet release pin" in script
    assert script.index("90-hotfix-release.conf") < script.index("systemctl daemon-reload")
    assert "systemctl reset-failed" in script
    assert 'sleep 30' in script
    assert '-p NRestarts --value) == 0' in script
    assert "data-platform-realtime-qmt-source.service -p MainPID" in script
    assert "SOURCE_PID_CHANGED=FALSE" in script
    assert "systemctl enable" not in script


def test_main_release_roll_includes_every_compatibility_runtime() -> None:
    script = _read("deploy/realtime/linux/roll_forward_realtime_release.sh")
    publish = script.index("data-platform-realtime-legacy-api-replica.service")
    api_roll = script.index("roll_full_legacy_api_release.sh", publish)
    parquet_roll = script.index("roll_legacy_parquet_release.sh", api_roll)
    monitor = script.index("install_realtime_long_run_monitor.sh", parquet_roll)
    assert publish < api_roll < parquet_roll < monitor


def test_retirement_guard_preserves_historical_apis_and_retires_only_realtime() -> None:
    script = _read("deploy/realtime/linux/verify_realtime_retirement.sh")
    assert "m1-qmt-poller.service m1-l2-fitted.service quant-qmt-cold-archive.service" in script
    assert "qmt-trade-records-api.service" in script
    assert "qmt-kline-api.service" in script
    assert "[[ $(owner_unit 26001) == nginx.service ]]" in script
    assert "[[ $(owner_unit 8086) == qmt-trade-records-api.service ]]" in script
    assert "[[ $(owner_unit 8087) == qmt-kline-api.service ]]" in script
    assert "systemctl stop" not in script
