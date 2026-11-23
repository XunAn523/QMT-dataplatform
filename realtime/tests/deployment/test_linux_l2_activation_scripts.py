from __future__ import annotations

import tomllib
from pathlib import Path


def test_release_package_includes_control_plane_migrations() -> None:
    root = Path(__file__).parents[3]
    project = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    package_data = project["tool"]["setuptools"]["package-data"]

    assert "migrations/postgresql/*.sql" in package_data["realtime"]
    assert sorted(
        path.name for path in (root / "realtime/migrations/postgresql").glob("*.sql")
    ) == [
        "20260902_02_realtime_source_session.sql",
        "20260902_realtime_control_plane.sql",
    ]


def test_installer_never_installs_host_packages_and_marks_immutable_release() -> None:
    root = Path(__file__).parents[3]
    script = (root / "deploy/realtime/linux/install_stage7.sh").read_text(
        encoding="utf-8"
    )
    assert "apt-get" not in script
    assert "package installation needs separate approval" in script
    assert ".data-platform-release-commit" in script
    assert "QMT_PYTHON" in script
    assert ".data-platform-qmt-python-abi" in script
    for command in (
        "data-platform-realtime-linux-l2-candidate-start",
        "data-platform-realtime-linux-l2-activate",
        "data-platform-realtime-linux-l2-rollback",
    ):
        assert command in script


def test_candidate_start_uses_only_new_units_and_never_starts_sdk_or_nginx() -> None:
    root = Path(__file__).parents[3]
    script = (root / "deploy/realtime/linux/start_linux_l2_candidate.sh").read_text(
        encoding="utf-8"
    )
    assert "qmt-production-enabled" in script
    assert "verify_legacy_platform_guard" in script
    assert "legacy-guard-candidate-ready" in script
    assert "data-platform-realtime-qmt-source.service" not in script
    assert "systemctl reload" not in script
    assert "SDK_STARTED=FALSE" in script
    assert "candidate unit is already active" in script
    assert "/run/data-platform-realtime/fitted-gateway/fitted-candidate.sock" in script
    assert "ss -H -lx" in script
    assert "fitted_socket_is_listening" in script
    assert "if ($field == target) found = 1" in script
    assert "for (index =" not in script
    assert "awk '{print $NF}'" not in script
    assert "candidate fitted Unix socket did not become ready" in script
    assert "candidate unit restarted during readiness gate" in script
    assert "--property=NRestarts" in script
    assert ".data-platform-release-commit" in script
    for protected in (
        "/opt/projects/quant",
        "/opt/quant-platform",
        "/cold/thinktrader",
        "/var/lib/xuanling",
        "/run/m1-l2-fitted",
    ):
        assert protected not in script


def test_candidate_installer_is_idempotent_for_installed_guard_inputs() -> None:
    root = Path(__file__).parents[3]
    script = (
        root / "deploy/realtime/linux/install_linux_l2_candidate.sh"
    ).read_text(encoding="utf-8")

    assert "realpath -m" in script
    assert 'chown root:dp-realtime "${installed_spec}"' in script
    assert 'chown root:dp-realtime "${installed_baseline}"' in script


def test_activation_is_evidence_owner_and_exact_marker_gated() -> None:
    root = Path(__file__).parents[3]
    script = (
        root / "deploy/realtime/linux/activate_linux_l2_production.sh"
    ).read_text(encoding="utf-8")
    assert "verify_linux_l2_activation" in script
    assert "--multiprocess-report" in script
    assert "verify_legacy_platform_guard" in script
    assert "--expect-free" in script
    assert "--expect-active" in script
    assert "verify_linux_l2_live_readiness" in script
    assert "APPROVE_LINUX_L2_OFFHOURS_SDK_READY_V1" in script
    assert "--sdk-ready-only" in script
    assert "--subscription-manifest" in script
    assert "sleep 15" in script
    assert "APPROVE_LINUX_L2_PRODUCTION_V1" in script
    assert "ENABLE_LINUX_L2_SOURCE_V1" in script
    assert "systemctl start data-platform-realtime-qmt-source.service" in script
    assert "systemctl reload" not in script
    assert "PREVIOUS_SOURCE_QUIESCED=TRUE" in script
    assert "trap activation_failed ERR" in script
    assert "systemctl stop data-platform-realtime-qmt-source.service" in script
    assert ".data-platform-release-commit" in script
    assert "require_root_dp_file" in script
    assert "root:dp-realtime 640" in script
    assert "DATA_PLATFORM_QMT_PYTHON_ABI" in script
    assert "DATA_PLATFORM_QMT_LEGACY_SOURCE_MODE=single-source-dual-output" in script
    assert "APPROVE_LINUX_L2_SINGLE_SOURCE_DUAL_OUTPUT_V2" in script
    assert 'systemctl stop "${previous_source_unit}"' in script
    assert 'systemctl start "${datacenter_unit}"' in script
    assert 'systemctl stop "${datacenter_unit}"' in script
    assert "sdk_port} -eq 58609" in script
    assert "linux-l2-activation.v3" in script
    assert 'systemctl disable "${previous_source_unit}"' in script
    assert 'systemctl enable "${previous_source_unit}"' in script
    assert 'systemctl stop "${previous_companion_unit}"' in script
    assert 'systemctl disable "${previous_companion_unit}"' in script
    assert 'systemctl enable "${previous_companion_unit}"' in script
    assert 'systemctl start "${previous_companion_unit}"' in script
    assert "previous_source_was_enabled=true" in script
    assert "DATA_PLATFORM_REALTIME_MODE=production" in script
    assert "DATA_PLATFORM_REALTIME_COMPAT_OUTPUT_MODE=production" in script
    assert "DATA_PLATFORM_REALTIME_ACCESS_MODE=trusted-intranet" in script
    assert "resume-hmac-secret" in script
    assert '"/proc/${candidate_pid}/environ"' in script
    assert "candidate process is not running the approved production environment" in script
    assert '--allow-inactive-unit "${previous_source_unit}"' in script
    assert '--allow-inactive-unit "${previous_companion_unit}"' in script
    assert "SINGLE_SOURCE_DUAL_OUTPUT=TRUE" in script


def test_rollback_stops_new_source_and_restores_exact_previous_source() -> None:
    root = Path(__file__).parents[3]
    script = (
        root / "deploy/realtime/linux/rollback_linux_l2_production.sh"
    ).read_text(encoding="utf-8")
    stops = [line.strip() for line in script.splitlines() if "systemctl stop" in line]
    assert stops == [
        "systemctl stop data-platform-realtime-qmt-source.service",
        'systemctl stop "${datacenter_unit}"',
    ]
    assert 'systemctl start "${previous_source_unit}"' in script
    assert 'systemctl start "${previous_companion_unit}"' in script
    assert "verify_legacy_platform_guard" in script
    assert "mv -T" in script
    assert "rm " not in script
    assert "NEW_WAL_DELETED=FALSE" in script
    assert "PREVIOUS_SOURCE_RESTORED=TRUE" in script
    assert "ENABLE_LINUX_L2_SOURCE_V1" in script
    assert "[0-9a-f]{64}" in script
    assert "linux-l2-activation.v3" in script
    assert "QMT datacenter ports did not quiesce" in script
    assert 'systemctl enable "${previous_source_unit}"' in script
    assert 'systemctl enable "${previous_companion_unit}"' in script
    assert "previous_source_was_enabled" in script
