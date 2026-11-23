from __future__ import annotations

from pathlib import Path

import pytest

from realtime.runtime import windows_qmt_source as source


def _configure(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> tuple[Path, Path]:
    manifest = tmp_path / "subscriptions.json"
    manifest.write_text("{}", encoding="utf-8")
    vendor = tmp_path / "vendor-site"
    vendor.mkdir()
    dsn = tmp_path / "control-plane-dsn"
    dsn.write_text("postgresql://realtime:test@127.0.0.1/realtime", encoding="utf-8")
    marker = tmp_path / "qmt-source.enabled"
    marker.write_text(source.ENABLE_MARKER_CONTENT, encoding="utf-8")
    values = {
        "DATA_PLATFORM_QMT_BINDING_MODULE": "realtime.providers.qmt.real_binding",
        "DATA_PLATFORM_QMT_PROFILE_ID": "qmt-prod-v1",
        "DATA_PLATFORM_QMT_SDK_RELEASE": "1.0.0",
        "DATA_PLATFORM_QMT_FIELD_REVISION": "qmt-callback-envelope-v1",
        "DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_PATH": str(manifest),
        "DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256": "a" * 64,
        "DATA_PLATFORM_QMT_VENDOR_SITE_PACKAGES": str(vendor),
        "DATA_PLATFORM_QMT_WINDOWS_BIND_ENDPOINT": "tcp://127.0.0.1:18771",
        "DATA_PLATFORM_QMT_WINDOWS_ENABLE_MARKER": str(marker),
        "DATA_PLATFORM_QMT_CONTROL_PLANE_DSN_FILE": str(dsn),
    }
    for name, value in values.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(source.sys, "version_info", (3, 11, 9, "final", 0))
    return dsn, marker


def test_check_validates_without_importing_binding_or_connecting(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _configure(monkeypatch, tmp_path)

    def forbidden_import(_: str) -> object:
        raise AssertionError("--check must not import the QMT binding")

    monkeypatch.setattr(source, "__import_module", forbidden_import)
    assert source.main(["--check"]) == 0
    assert "QMT_WINDOWS_SOURCE_CONFIG=PASS" in capsys.readouterr().out


@pytest.mark.parametrize(
    "endpoint",
    (
        "tcp://192.0.2.10:18771",
        "ipc:///tmp/qmt.ipc",
        "tcp://127.0.0.1",
        "http://127.0.0.1:18771",
    ),
)
def test_windows_source_rejects_nonlocal_or_invalid_bind_endpoints(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, endpoint: str
) -> None:
    _configure(monkeypatch, tmp_path)
    monkeypatch.setenv("DATA_PLATFORM_QMT_WINDOWS_BIND_ENDPOINT", endpoint)
    with pytest.raises(source.WindowsQmtSourceError):
        source.WindowsQmtSourceConfig.from_environment()


def test_windows_source_requires_exact_manual_enable_marker(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _, marker = _configure(monkeypatch, tmp_path)
    marker.write_text("enabled", encoding="utf-8")
    with pytest.raises(source.WindowsQmtSourceError, match="marker"):
        source.WindowsQmtSourceConfig.from_environment()


def test_windows_source_requires_cpython_311(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure(monkeypatch, tmp_path)
    monkeypatch.setattr(source.sys, "version_info", (3, 12, 8, "final", 0))
    with pytest.raises(source.WindowsQmtSourceError, match="CPython 3.11"):
        source.WindowsQmtSourceConfig.from_environment()


def test_task_is_installed_disabled_and_never_starts_sdk() -> None:
    root = Path(__file__).parents[3]
    installer = (
        root / "deploy" / "realtime" / "windows" / "install_qmt_source_task.ps1"
    ).read_text(encoding="utf-8")
    bootstrap = (
        root / "deploy" / "realtime" / "windows" / "bootstrap_qmt_source.ps1"
    ).read_text(encoding="utf-8")
    assert "Disable-ScheduledTask" in installer
    assert "Start-ScheduledTask" not in installer
    assert "SDK_STARTED=FALSE" in installer
    assert "-3.11" in bootstrap
    assert "SDK_FILES_COPIED=FALSE" in bootstrap
    assert "Copy-Item" not in bootstrap


def test_real_binding_activates_vendor_path_only_inside_connect() -> None:
    root = Path(__file__).parents[3]
    binding = (
        root / "realtime" / "providers" / "qmt" / "real_binding.py"
    ).read_text(encoding="utf-8")
    connect = binding.index("    def connect(")
    activate = binding.index("        _activate_vendor_site_packages()", connect)
    release_identity = binding.index("_installed_vendor_release()", activate)
    vendor_import = binding.index(
        'importlib.import_module("xtquant.xtdata")', release_identity
    )
    assert connect < activate < release_identity < vendor_import
