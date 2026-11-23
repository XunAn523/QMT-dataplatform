from __future__ import annotations

import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts.verify import verify_legacy_platform_guard as guard


def _write_spec(tmp_path: Path) -> tuple[Path, list[Path]]:
    paths: list[Path] = []
    for name in ("release", "cold", "spool", "socket", "config"):
        path = tmp_path / name
        if name in {"release", "cold", "spool", "socket"}:
            path.mkdir()
        else:
            path.write_text("stable\n", encoding="utf-8")
        paths.append(path)
    spec = {
        "version": guard.VERSION,
        "protected_paths": [
            {"path": str(paths[0]), "kind": "directory", "sha256": False},
            {"path": str(paths[4]), "kind": "file", "sha256": True},
            {"path": str(paths[1]), "kind": "directory", "sha256": False},
            {"path": str(paths[2]), "kind": "directory", "sha256": False},
            {"path": str(paths[3]), "kind": "directory", "sha256": False},
        ],
        "units": ["legacy.service"],
        "tcp_ports": [8086],
        "health_urls": [],
    }
    spec_path = tmp_path / "spec.json"
    spec_path.write_text(json.dumps(spec), encoding="utf-8")
    return spec_path, paths


def _run(command):
    if command[0] == "systemctl":
        output = "\n".join(
            (
                "LoadState=loaded",
                "ActiveState=active",
                "SubState=running",
                "UnitFileState=enabled",
                "MainPID=42",
                "NRestarts=0",
                "FragmentPath=/etc/systemd/system/legacy.service",
                "ExecMainStartTimestampMonotonic=100",
                "Result=success",
            )
        )
    elif command[:3] == ("ss", "-H", "-lntp"):
        output = 'LISTEN 0 128 192.168.251.1:8086 0.0.0.0:* users:(("legacy",pid=42,fd=3))'
    else:
        output = ""
    return SimpleNamespace(returncode=0, stdout=output, stderr="")


def _run_with_git(command):
    if command[0] != "git":
        return _run(command)
    operation = command[-2:] if command[-2] == "rev-parse" else command[-1:]
    if operation == ("rev-parse", "--show-toplevel"):
        output = command[4]
    elif operation == ("rev-parse", "HEAD"):
        output = "a" * 40
    elif operation == ("--show-current",):
        output = "legacy-production"
    else:
        output = " M retained.py\n?? existing-runtime"
    return SimpleNamespace(returncode=0, stdout=output, stderr="")


def test_capture_and_verify_are_stable_and_hash_protected_config(tmp_path: Path) -> None:
    spec, paths = _write_spec(tmp_path)
    baseline = guard.capture(spec, run=_run)
    baseline_path = tmp_path / "baseline.json"
    guard._write_evidence(baseline_path, baseline)
    current = guard.verify(spec, baseline_path, run=_run)
    assert guard._comparable(current) == guard._comparable(baseline)
    config = next(item for item in baseline["protected_paths"] if item["kind"] == "file")
    assert config["sha256"] == hashlib.sha256(paths[4].read_bytes()).hexdigest()


def test_volatile_runtime_identity_ignores_only_device_and_inode() -> None:
    baseline = {
        "version": guard.VERSION,
        "spec_sha256": "a" * 64,
        "protected_paths": [
            {
                "path": "/run/m1-l2-fitted",
                "kind": "directory",
                "device": 1,
                "inode": 100,
                "uid": 1000,
                "gid": 1000,
                "mode": 0o750,
            }
        ],
        "units": [],
        "listeners": {},
        "health": [],
    }
    recreated = json.loads(json.dumps(baseline))
    recreated["protected_paths"][0]["device"] = 2
    recreated["protected_paths"][0]["inode"] = 200
    volatile = frozenset({"/run/m1-l2-fitted"})
    assert guard._comparable(
        baseline, volatile_paths=volatile
    ) == guard._comparable(recreated, volatile_paths=volatile)
    recreated["protected_paths"][0]["mode"] = 0o777
    assert guard._comparable(
        baseline, volatile_paths=volatile
    ) != guard._comparable(recreated, volatile_paths=volatile)


def test_verify_fails_when_old_config_or_unit_changes(tmp_path: Path) -> None:
    spec, paths = _write_spec(tmp_path)
    baseline = guard.capture(spec, run=_run)
    baseline_path = tmp_path / "baseline.json"
    guard._write_evidence(baseline_path, baseline)
    paths[4].write_text("changed\n", encoding="utf-8")
    with pytest.raises(guard.LegacyPlatformGuardError, match="differs"):
        guard.verify(spec, baseline_path, run=_run)


def test_verify_can_allow_only_one_explicitly_quiesced_source_unit(
    tmp_path: Path,
) -> None:
    spec, _ = _write_spec(tmp_path)
    baseline = guard.capture(spec, run=_run)
    baseline_path = tmp_path / "baseline.json"
    guard._write_evidence(baseline_path, baseline)

    def stopped_source_run(command):
        result = _run(command)
        if command[0] == "systemctl":
            result.stdout = (
                result.stdout.replace("ActiveState=active", "ActiveState=inactive")
                .replace("SubState=running", "SubState=dead")
                .replace("MainPID=42", "MainPID=0")
            )
        return result

    current = guard.verify(
        spec,
        baseline_path,
        run=stopped_source_run,
        allow_inactive_unit="legacy.service",
    )
    assert current["units"][0]["comparison"] == "approved-inactive-source"

    with pytest.raises(guard.LegacyPlatformGuardError, match="not active"):
        guard.verify(spec, baseline_path, run=stopped_source_run)


def test_verify_rejects_unlisted_or_still_active_inactive_source_exception(
    tmp_path: Path,
) -> None:
    spec, _ = _write_spec(tmp_path)
    baseline = guard.capture(spec, run=_run)
    baseline_path = tmp_path / "baseline.json"
    guard._write_evidence(baseline_path, baseline)

    with pytest.raises(guard.LegacyPlatformGuardError, match="not quiesced"):
        guard.verify(
            spec,
            baseline_path,
            run=_run,
            allow_inactive_unit="legacy.service",
        )
    with pytest.raises(guard.LegacyPlatformGuardError, match="absent"):
        guard.verify(
            spec,
            baseline_path,
            run=_run,
            allow_inactive_unit="other.service",
        )


def test_verify_allows_an_explicit_quiesced_source_group(tmp_path: Path) -> None:
    spec, _ = _write_spec(tmp_path)
    document = json.loads(spec.read_text(encoding="utf-8"))
    document["units"] = ["legacy.service", "legacy-companion.service"]
    spec.write_text(json.dumps(document), encoding="utf-8")
    baseline = guard.capture(spec, run=_run)
    baseline_path = tmp_path / "baseline.json"
    guard._write_evidence(baseline_path, baseline)

    def stopped_group_run(command):
        result = _run(command)
        if command[0] == "systemctl":
            result.stdout = (
                result.stdout.replace("ActiveState=active", "ActiveState=inactive")
                .replace("SubState=running", "SubState=dead")
                .replace("MainPID=42", "MainPID=0")
            )
        return result

    current = guard.verify(
        spec,
        baseline_path,
        run=stopped_group_run,
        allow_inactive_units=("legacy.service", "legacy-companion.service"),
    )
    assert {unit["name"] for unit in current["units"]} == {
        "legacy.service",
        "legacy-companion.service",
    }


def test_active_state_unit_allows_scheduler_instance_rotation(tmp_path: Path) -> None:
    spec, _ = _write_spec(tmp_path)
    document = json.loads(spec.read_text(encoding="utf-8"))
    document["units"] = [
        {"name": "legacy.service", "comparison": "active-state"}
    ]
    spec.write_text(json.dumps(document), encoding="utf-8")
    baseline = guard.capture(spec, run=_run)
    baseline_path = tmp_path / "baseline.json"
    guard._write_evidence(baseline_path, baseline)

    def rotated_run(command):
        result = _run(command)
        if command[0] == "systemctl":
            result.stdout = result.stdout.replace("MainPID=42", "MainPID=84").replace(
                "ExecMainStartTimestampMonotonic=100",
                "ExecMainStartTimestampMonotonic=200",
            )
        return result

    current = guard.verify(spec, baseline_path, run=rotated_run)
    unit = current["units"][0]
    assert unit["comparison"] == "active-state"
    assert "MainPID" not in unit
    assert "ExecMainStartTimestampMonotonic" not in unit


def test_active_state_unit_still_rejects_restart_or_unhealthy_state(
    tmp_path: Path,
) -> None:
    spec, _ = _write_spec(tmp_path)
    document = json.loads(spec.read_text(encoding="utf-8"))
    document["units"] = [
        {"name": "legacy.service", "comparison": "active-state"}
    ]
    spec.write_text(json.dumps(document), encoding="utf-8")
    baseline = guard.capture(spec, run=_run)
    baseline_path = tmp_path / "baseline.json"
    guard._write_evidence(baseline_path, baseline)

    def restarted_run(command):
        result = _run(command)
        if command[0] == "systemctl":
            result.stdout = result.stdout.replace("NRestarts=0", "NRestarts=1")
        return result

    with pytest.raises(guard.LegacyPlatformGuardError, match="differs"):
        guard.verify(spec, baseline_path, run=restarted_run)

    def failed_run(command):
        result = _run(command)
        if command[0] == "systemctl":
            result.stdout = result.stdout.replace("Result=success", "Result=exit-code")
        return result

    with pytest.raises(guard.LegacyPlatformGuardError, match="not healthy"):
        guard.verify(spec, baseline_path, run=failed_run)


def test_timer_active_ignores_normal_scheduler_substate_rotation(
    tmp_path: Path,
) -> None:
    spec, _ = _write_spec(tmp_path)
    document = json.loads(spec.read_text(encoding="utf-8"))
    document["units"] = [
        {"name": "legacy.timer", "comparison": "timer-active"}
    ]
    spec.write_text(json.dumps(document), encoding="utf-8")
    baseline = guard.capture(spec, run=_run)
    baseline_path = tmp_path / "baseline.json"
    guard._write_evidence(baseline_path, baseline)

    def waiting_run(command):
        result = _run(command)
        if command[0] == "systemctl":
            result.stdout = result.stdout.replace("SubState=running", "SubState=waiting")
        return result

    current = guard.verify(spec, baseline_path, run=waiting_run)
    unit = current["units"][0]
    assert unit["comparison"] == "timer-active"
    assert "SubState" not in unit
    assert "MainPID" not in unit

    def dead_run(command):
        result = _run(command)
        if command[0] == "systemctl":
            result.stdout = result.stdout.replace("SubState=running", "SubState=dead")
        return result

    with pytest.raises(guard.LegacyPlatformGuardError, match="scheduler state"):
        guard.capture(spec, run=dead_run)


def test_spec_rejects_placeholders_and_new_namespaces(tmp_path: Path) -> None:
    spec, _ = _write_spec(tmp_path)
    document = json.loads(spec.read_text(encoding="utf-8"))
    document["units"] = ["REPLACE_WITH_UNIT.service"]
    spec.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(guard.LegacyPlatformGuardError, match="placeholder"):
        guard.capture(spec, run=_run)


def test_production_example_protects_observed_legacy_qmt_units() -> None:
    root = Path(__file__).parents[3]
    spec = json.loads(
        (root / "deploy/realtime/linux/legacy-platform.example.json").read_text(
            encoding="utf-8"
        )
    )
    unit_names = {
        entry if isinstance(entry, str) else entry["name"] for entry in spec["units"]
    }
    assert unit_names == {
        "m1-l2-fitted.service",
        "quant-qmt-cold-archive.service",
        "quant-qmt-poller-tmux.service",
        "quant-qmt-poller.service",
        "qmt-daily-pipeline.timer",
        "qmt-kline-api.service",
        "qmt-stream-backfill.service",
        "qmt-trade-records-api.service",
        "qmt-trade-records-watchdog.timer",
        "qmt-trade-records.timer",
    }
    backfill = next(
        entry
        for entry in spec["units"]
        if isinstance(entry, dict) and entry["name"] == "qmt-stream-backfill.service"
    )
    assert backfill["comparison"] == "transient-optional"
    poller = next(
        entry
        for entry in spec["units"]
        if isinstance(entry, dict) and entry["name"] == "quant-qmt-poller.service"
    )
    assert poller["comparison"] == "active-state"
    persistent_apis = {
        entry["name"]: entry["comparison"]
        for entry in spec["units"]
        if isinstance(entry, dict)
        and entry["name"]
        in {"qmt-trade-records-api.service", "qmt-kline-api.service"}
    }
    assert persistent_apis == {
        "qmt-trade-records-api.service": "active-state",
        "qmt-kline-api.service": "active-state",
    }
    timers = {
        entry["name"]: entry["comparison"]
        for entry in spec["units"]
        if isinstance(entry, dict) and entry["name"].endswith(".timer")
    }
    assert timers == {
        "qmt-daily-pipeline.timer": "timer-active",
        "qmt-trade-records-watchdog.timer": "timer-active",
        "qmt-trade-records.timer": "timer-active",
    }
    assert "REPLACE_" not in json.dumps(spec)
    protected = {entry["path"]: entry["kind"] for entry in spec["protected_paths"]}
    assert protected["/run/m1-l2-fitted"] == "directory"
    assert protected["/run/m1-l2-fitted/m1-l2-fitted-ws.sock"] == "socket"
    volatile = {
        entry["path"]
        for entry in spec["protected_paths"]
        if entry.get("identity") == "volatile"
    }
    assert volatile == {
        "/run/m1-l2-fitted",
        "/run/m1-l2-fitted/m1-l2-fitted-ws.sock",
    }
    assert set(spec["tcp_ports"]) == {26001, 8086, 8087}
    release = next(
        entry
        for entry in spec["protected_paths"]
        if entry["path"] == "/opt/projects/quant/releases/ce3be8d"
    )
    assert release["git"] is True


def test_finite_backfill_can_finish_without_weaking_persistent_guard(tmp_path: Path) -> None:
    spec, _ = _write_spec(tmp_path)
    document = json.loads(spec.read_text(encoding="utf-8"))
    document["units"].append({"name": "qmt-stream-backfill.service", "comparison": "transient-optional"})
    spec.write_text(json.dumps(document), encoding="utf-8")

    def transient_run(command):
        if command[0] == "systemctl" and command[2] == "qmt-stream-backfill.service":
            return SimpleNamespace(returncode=0, stdout="LoadState=loaded\nActiveState=active\nUnitFileState=transient\nMainPID=43\n", stderr="")
        return _run(command)

    baseline = guard.capture(spec, run=transient_run)
    baseline_path = tmp_path / "baseline.json"
    guard._write_evidence(baseline_path, baseline)

    def absent_run(command):
        if command[0] == "systemctl" and command[2] == "qmt-stream-backfill.service":
            return SimpleNamespace(returncode=0, stdout="LoadState=not-found\nActiveState=inactive\nMainPID=0\n", stderr="")
        return _run(command)

    guard.verify(spec, baseline_path, run=absent_run)

    def replaced_run(command):
        if command[0] == "systemctl" and command[2] == "qmt-stream-backfill.service":
            return SimpleNamespace(returncode=0, stdout="LoadState=loaded\nActiveState=active\nUnitFileState=enabled\nMainPID=43\n", stderr="")
        return _run(command)

    with pytest.raises(guard.LegacyPlatformGuardError, match="replaced"):
        guard.verify(spec, baseline_path, run=replaced_run)


def test_git_fingerprint_preserves_an_existing_dirty_release(tmp_path: Path) -> None:
    spec, _ = _write_spec(tmp_path)
    document = json.loads(spec.read_text(encoding="utf-8"))
    document["protected_paths"][0]["git"] = True
    spec.write_text(json.dumps(document), encoding="utf-8")
    baseline = guard.capture(spec, run=_run_with_git)
    release = baseline["protected_paths"][0]
    assert release["git"]["head"] == "a" * 40
    assert release["git"]["status"] == "M retained.py\n?? existing-runtime"

    def changed_run(command):
        result = _run_with_git(command)
        if command[0] == "git" and command[-3:] == (
            "status",
            "--short",
            "--untracked-files=normal",
        ):
            return SimpleNamespace(
                returncode=0,
                stdout=result.stdout + "\n M unexpected.py",
                stderr="",
            )
        return result

    baseline_path = tmp_path / "baseline.json"
    guard._write_evidence(baseline_path, baseline)
    with pytest.raises(guard.LegacyPlatformGuardError, match="differs"):
        guard.verify(spec, baseline_path, run=changed_run)


def test_baseline_sidecar_is_required_and_verified(tmp_path: Path) -> None:
    spec, _ = _write_spec(tmp_path)
    baseline = guard.capture(spec, run=_run)
    baseline_path = tmp_path / "baseline.json"
    guard._write_evidence(baseline_path, baseline)
    baseline_path.with_suffix(".json.sha256").write_text(
        "0" * 64 + "  baseline.json\n", encoding="ascii"
    )
    with pytest.raises(guard.LegacyPlatformGuardError, match="sidecar differs"):
        guard.verify(spec, baseline_path, run=_run)


def test_listener_normalization_retains_program_but_not_pid_or_fd() -> None:
    normalized = guard._normalize_ss(
        'u_str LISTEN 0 128 /run/example.sock 1 * 0 users:(("nginx",pid=42,fd=7))'
    )
    assert '"nginx"' in normalized
    assert "pid=*" in normalized
    assert "fd=*" in normalized
    assert "inode=*" in normalized
    assert " /run/example.sock 1 " not in normalized
    assert "pid=42" not in normalized


def test_candidate_installer_never_starts_or_reloads_retained_services() -> None:
    root = Path(__file__).parents[3]
    installer = (
        root / "deploy/realtime/linux/install_linux_l2_candidate.sh"
    ).read_text(encoding="utf-8")
    assert "verify_legacy_platform_guard.py" in installer
    assert installer.count("--baseline") == 2
    assert "qmt-production-enabled" in installer
    assert "systemctl start" not in installer
    assert "systemctl restart" not in installer
    assert "systemctl reload" not in installer
    assert "systemctl reload nginx" not in installer
    assert "legacy-platform.json" in installer
    assert "legacy-platform-baseline.json" in installer
    assert 'installed_baseline_sha=$(sha256sum "${installed_baseline}"' in installer
    assert '"$(basename "${installed_baseline}")"' in installer
    assert '"${legacy_baseline}.sha256" "${installed_baseline}.sha256"' not in installer


def test_linux_source_rechecks_legacy_baseline_before_sdk_preflight() -> None:
    root = Path(__file__).parents[3]
    unit = (
        root / "deployment/systemd/data-platform-realtime-qmt-source.service"
    ).read_text(encoding="utf-8")
    exec_pre = [line for line in unit.splitlines() if line.startswith("ExecStartPre=")]
    assert len(exec_pre) == 4
    assert exec_pre[0].startswith("ExecStartPre=+")
    assert "data-platform-realtime-production-legacy-guard" in exec_pre[0]
    wrapper = (
        root / "deploy/realtime/linux/verify_production_legacy_guard.sh"
    ).read_text(encoding="utf-8")
    assert "data-platform-realtime-legacy-guard.py" in wrapper
    assert "DATA_PLATFORM_QMT_PREVIOUS_SOURCE_UNIT" in wrapper
    assert "DATA_PLATFORM_QMT_PREVIOUS_SOURCE_COMPANION_UNIT" in wrapper
    assert "linux_l2_source --check" in exec_pre[1]
    assert "/dev/tcp/" in exec_pre[2]
    assert "linux_l2_source --check-service" in exec_pre[3]
    assert unit.index("production-legacy-guard") < unit.index(
        "linux_l2_source --check"
    )
    assert "ConditionPathExists=/etc/data-platform/realtime/legacy-platform.json" in unit
    assert "legacy-platform-baseline.json.sha256" in unit
