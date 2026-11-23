from __future__ import annotations

import ast
from pathlib import Path

import pytest

from realtime.runtime import IpcError, IpcTopicConfig, QMT_IPC_TOPICS
from realtime.runtime.topology import RealtimeRole, validate_qmt_topology


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]


def test_qmt_topology_is_bounded_one_way_and_complete() -> None:
    validate_qmt_topology()
    assert {topic.name for topic in QMT_IPC_TOPICS} == {
        "source-facts",
        "derive-facts",
        "public-raw",
        "public-l2",
        "public-bars",
        "l2-completions",
        "bar-completions",
    }
    assert all(topic.capacity <= 65_536 for topic in QMT_IPC_TOPICS)
    assert all(topic.writer_role != RealtimeRole.WS_GATEWAY for topic in QMT_IPC_TOPICS)
    assert all(
        RealtimeRole.QMT_SOURCE not in topic.consumer_roles
        for topic in QMT_IPC_TOPICS
    )


def test_qmt_topology_rejects_gateway_to_source_control_edge() -> None:
    invalid = QMT_IPC_TOPICS + (
        IpcTopicConfig(
            "forbidden-control",
            writer_role=RealtimeRole.WS_GATEWAY,
            consumer_roles=(RealtimeRole.QMT_SOURCE,),
            capacity=1,
        ),
    )
    with pytest.raises(IpcError, match="roles|graph|forbidden"):
        validate_qmt_topology(invalid)


def test_only_qmt_source_role_may_import_provider_sdk_surface() -> None:
    runtime_root = REPOSITORY_ROOT / "realtime"
    offenders: list[str] = []
    for path in runtime_root.rglob("*.py"):
        relative = path.relative_to(runtime_root).as_posix()
        if relative.startswith("providers/qmt/") or relative == "providers/sdk_client.py":
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            names: tuple[str, ...] = ()
            if isinstance(node, ast.Import):
                names = tuple(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                names = (node.module,)
            if any("xtquant" in name or "qmt_sdk" in name for name in names):
                offenders.append(relative)
    assert offenders == []


def test_systemd_writable_state_directories_match_runtime_configuration() -> None:
    unit_root = REPOSITORY_ROOT / "deployment/systemd"
    expected = {
        "data-platform-realtime-raw-worker.service": "data-platform/realtime/raw-wal",
        "data-platform-realtime-ws-gateway.service": "data-platform/realtime/gateway-audit",
        "data-platform-realtime-ws-gateway-replica.service": (
            "data-platform/realtime/gateway-audit-replica"
        ),
        "data-platform-realtime-legacy-gateway-replica.service": (
            "data-platform/realtime/legacy-gateway-audit-replica"
        ),
    }
    for filename, state_directory in expected.items():
        unit = (unit_root / filename).read_text(encoding="utf-8")
        assert f"StateDirectory={state_directory}\n" in unit


def test_raw_cold_writer_watchdog_allows_bounded_fsync_stalls() -> None:
    unit = (
        REPOSITORY_ROOT
        / "deployment/systemd/data-platform-realtime-raw-worker.service"
    ).read_text(encoding="utf-8")
    assert "WatchdogSec=120s\n" in unit


def test_linux_qmt_source_uses_an_isolated_runtime_and_linux_only_environment() -> None:
    unit_root = REPOSITORY_ROOT / "deployment/systemd"
    unit = (unit_root / "data-platform-realtime-qmt-source.service").read_text(
        encoding="utf-8"
    )
    assert "/opt/data-platform/venv-realtime-qmt/bin/python" in unit
    assert "DATA_PLATFORM_REALTIME_SOURCE_RUNTIME=linux" in unit
    assert "--check-service" in unit
    assert "RestartSteps=6" in unit
    assert "RestartMaxDelaySec=60s" in unit

    environment = (
        REPOSITORY_ROOT / "deploy/realtime/env/qmt.env.example"
    ).read_text(encoding="utf-8")
    assert "DATA_PLATFORM_QMT_BINDING_MODULE=\n" in environment
    assert "DATA_PLATFORM_QMT_LEGACY_SOURCE_MODE=blocked" in environment
    assert "C:\\" not in environment
    assert "WINDOWS_BIND" not in environment
    assert "WSL" not in environment

    installer = (
        REPOSITORY_ROOT / "deploy/realtime/linux/install_stage7.sh"
    ).read_text(encoding="utf-8")
    assert 'qmt_runtime="${release_root}/venv-qmt"' in installer
    assert 'ln -sfn "${qmt_runtime}" "${qmt_link}"' in installer
    assert "data-platform-realtime-wsl-keeper" not in installer


def test_systemd_replica_parameters_override_the_core_environment_file() -> None:
    unit_root = REPOSITORY_ROOT / "deployment/systemd"
    for filename in (
        "data-platform-realtime-l2-worker-replica.service",
        "data-platform-realtime-bar-worker-replica.service",
        "data-platform-realtime-ws-gateway-replica.service",
        "data-platform-realtime-legacy-gateway-replica.service",
        "data-platform-realtime-fitted-gateway-replica.service",
    ):
        unit = (unit_root / filename).read_text(encoding="utf-8")
        exec_start = next(
            line for line in unit.splitlines() if line.startswith("ExecStart=")
        )
        assert "/usr/bin/env DATA_PLATFORM_" in exec_start
        assert "DATA_PLATFORM_REALTIME_REPLICA_INDEX=1" in exec_start
    gateway = (
        unit_root / "data-platform-realtime-ws-gateway-replica.service"
    ).read_text(encoding="utf-8")
    assert "DATA_PLATFORM_REALTIME_WS_PORT=28766" in gateway
    legacy = (
        unit_root / "data-platform-realtime-legacy-gateway-replica.service"
    ).read_text(encoding="utf-8")
    assert "DATA_PLATFORM_LEGACY_PORT=28768" in legacy
