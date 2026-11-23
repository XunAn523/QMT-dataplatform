from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from threading import Event

import realtime.runtime.role_service as role_service


def test_role_service_import_does_not_load_cold_columnar_libraries() -> None:
    subprocess.run(
        [
            sys.executable,
            "-c",
            "import realtime.runtime.role_service,sys; "
            "assert 'pyarrow' not in sys.modules; assert 'numpy' not in sys.modules",
        ],
        check=True,
    )
from realtime.runtime.role_service import (
    CALENDAR_MARKET_KEY,
    RoleServiceError,
    _colored_replica,
    _filesystem_metrics,
    _nondecreasing_wall_time_ns,
    _requires_public_gateway_security,
    _watchdog_heartbeat,
    main,
)
import pytest
from realtime.poller_owner.runtime_mode import RuntimeMode
from realtime.streaming.raw_journal import RawJournalError


def test_filesystem_metrics_report_free_capacity_outside_the_hot_path(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        role_service.os,
        "statvfs",
        lambda _: SimpleNamespace(f_bavail=10, f_frsize=4096, f_favail=20),
        raising=False,
    )
    metrics = _filesystem_metrics(tmp_path, prefix="wal")
    assert metrics["wal_disk_free_bytes"] == 40960
    assert metrics["wal_disk_free_inodes"] == 20


def test_cold_watchdog_heartbeat_is_independent_from_worker_pump(monkeypatch) -> None:
    stop = Event()
    notifications: list[str] = []

    def notify(message: str) -> None:
        notifications.append(message)
        stop.set()

    monkeypatch.setattr(role_service, "_notify", notify)
    _watchdog_heartbeat(stop, interval_seconds=0.001)
    assert notifications == ["WATCHDOG=1"]




def test_role_service_uses_published_calendar_market_key() -> None:
    repository_root = Path(__file__).resolve().parents[3]
    manifest = json.loads(
        (repository_root / "deploy/realtime/calendar/cn_a_2026.json").read_text(
            encoding="utf-8"
        )
    )
    assert CALENDAR_MARKET_KEY == manifest["market_key"] == "CN_A"


def test_blue_green_telemetry_replica_is_color_scoped(monkeypatch) -> None:
    monkeypatch.delenv("DATA_PLATFORM_REALTIME_DEPLOY_COLOR", raising=False)
    assert _colored_replica("s0-r0") == "s0-r0"
    monkeypatch.setenv("DATA_PLATFORM_REALTIME_DEPLOY_COLOR", "green")
    assert _colored_replica("s0-r0") == "green-s0-r0"
    monkeypatch.setenv("DATA_PLATFORM_REALTIME_DEPLOY_COLOR", "invalid")
    with pytest.raises(RoleServiceError, match="blue or green"):
        _colored_replica("s0-r0")


def test_production_fitted_gateway_stays_outside_public_jwt_boundary() -> None:
    assert _requires_public_gateway_security(RuntimeMode.PRODUCTION, fitted=True) is False
    assert _requires_public_gateway_security(RuntimeMode.PRODUCTION, fitted=False) is True
    assert _requires_public_gateway_security(RuntimeMode.REPLAY, fitted=False) is False






















def test_bar_wall_clock_watermark_never_moves_backwards(monkeypatch) -> None:
    readings = iter((200, 150, 250))
    monkeypatch.setattr(role_service.time, "time_ns", lambda: next(readings))
    first = _nondecreasing_wall_time_ns(0)
    second = _nondecreasing_wall_time_ns(first)
    third = _nondecreasing_wall_time_ns(second)
    assert (first, second, third) == (200, 200, 250)


def _environment(monkeypatch, tmp_path: Path) -> None:
    values = {
        "DATA_PLATFORM_REALTIME_IPC_ROOT": tmp_path / "ipc",
        "DATA_PLATFORM_REALTIME_RAW_WAL_ROOT": tmp_path / "wal",
        "DATA_PLATFORM_REALTIME_ARCHIVE_ROOT": tmp_path / "archive",
        "DATA_PLATFORM_REALTIME_L2_ROOT": tmp_path / "l2",
        "DATA_PLATFORM_REALTIME_BAR_ROOT": tmp_path / "bars",
        "DATA_PLATFORM_REALTIME_CALENDAR": tmp_path / "calendar.json",
    }
    for key, value in values.items():
        monkeypatch.setenv(key, str(value))
    monkeypatch.setenv("DATA_PLATFORM_REALTIME_CALENDAR_SHA256", "a" * 64)


def test_non_source_role_configuration_can_be_checked_without_sdk(
    monkeypatch, tmp_path: Path
) -> None:
    _environment(monkeypatch, tmp_path)
    assert main(["--role", "metrics-worker", "--check"]) == 0


def test_live_data_transport_configuration_is_accepted(
    monkeypatch, tmp_path: Path
) -> None:
    _environment(monkeypatch, tmp_path)
    monkeypatch.setenv("DATA_PLATFORM_REALTIME_DATA_TRANSPORT", "live")
    monkeypatch.setenv("DATA_PLATFORM_REALTIME_LIVE_HIGH_WATERMARK", "1024")
    assert main(["--role", "metrics-worker", "--check"]) == 0


def test_metrics_worker_configuration_is_accepted_without_sdk(
    monkeypatch, tmp_path: Path
) -> None:
    _environment(monkeypatch, tmp_path)
    monkeypatch.setenv("DATA_PLATFORM_REALTIME_DATA_TRANSPORT", "live")
    assert main(["--role", "metrics-worker", "--check"]) == 0


def test_unknown_data_transport_fails_closed(monkeypatch, tmp_path: Path) -> None:
    _environment(monkeypatch, tmp_path)
    monkeypatch.setenv("DATA_PLATFORM_REALTIME_DATA_TRANSPORT", "blocking-broker")
    assert main(["--role", "metrics-worker", "--check"]) == 1


def test_invalid_shard_index_fails_closed(monkeypatch, tmp_path: Path) -> None:
    _environment(monkeypatch, tmp_path)
    monkeypatch.setenv("DATA_PLATFORM_REALTIME_SHARD_COUNT", "2")
    monkeypatch.setenv("DATA_PLATFORM_REALTIME_SHARD_INDEX", "2")
    assert main(["--role", "metrics-worker", "--check"]) == 1


def test_invalid_replica_index_fails_closed(monkeypatch, tmp_path: Path) -> None:
    _environment(monkeypatch, tmp_path)
    monkeypatch.setenv("DATA_PLATFORM_REALTIME_REPLICA_COUNT", "2")
    monkeypatch.setenv("DATA_PLATFORM_REALTIME_REPLICA_INDEX", "2")
    assert main(["--role", "metrics-worker", "--check"]) == 1


def test_qmt_source_role_is_gated_until_controlled_binding_is_installed(
    monkeypatch, tmp_path: Path
) -> None:
    _environment(monkeypatch, tmp_path)
    monkeypatch.delenv("DATA_PLATFORM_QMT_BINDING_MODULE", raising=False)
    assert main(["--role", "qmt-source", "--check"]) == 1


def test_qmt_source_preflight_requires_approved_identity_fields(
    monkeypatch, tmp_path: Path
) -> None:
    _environment(monkeypatch, tmp_path)
    monkeypatch.setenv(
        "DATA_PLATFORM_QMT_BINDING_MODULE", "realtime.providers.qmt.real_binding"
    )
    monkeypatch.setenv("DATA_PLATFORM_QMT_PROFILE_ID", "profile-ref:qmt")
    monkeypatch.setenv("DATA_PLATFORM_QMT_SDK_RELEASE", "approved-sdk")
    monkeypatch.setenv(
        "DATA_PLATFORM_QMT_FIELD_REVISION", "qmt-callback-envelope-v1"
    )
    monkeypatch.setenv("DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256", "invalid")
    assert main(["--role", "qmt-source", "--check"]) == 1
    monkeypatch.setenv("DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256", "a" * 64)
    assert main(["--role", "qmt-source", "--check"]) == 0
