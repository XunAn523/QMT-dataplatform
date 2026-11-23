from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from realtime.providers.qmt.vendor_identity import vendor_runtime_sha256
from realtime.runtime import linux_l2_source as source


def _write_vendor_runtime(root: Path) -> str:
    package = root / "xtquant"
    libraries = package / ".libs"
    libraries.mkdir(parents=True, exist_ok=True)
    for name in ("__init__.py", "xtconn.py", "xtdata.py"):
        (package / name).write_text(f"# {name}\n", encoding="utf-8")
    (package / "xtdata.ini").write_text("[client]\n", encoding="utf-8")
    (package / f"xtpythonclient.{source._python_abi()}.so").write_bytes(b"client")
    (package / "libxtquantclientbase.so").write_bytes(b"base")
    (libraries / "libzmq.so.5").write_bytes(b"zmq")
    return vendor_runtime_sha256(root, source._python_abi())


def _configure(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> dict[str, Path | str]:
    manifest = tmp_path / "subscriptions.json"
    manifest.write_text('{"subscriptions": []}\n', encoding="utf-8")
    digest = hashlib.sha256(manifest.read_bytes()).hexdigest()
    vendor = tmp_path / "vendor"
    vendor_fingerprint = _write_vendor_runtime(vendor)
    native_ingress = tmp_path / "libdata_platform_fast_ingress.so"
    native_ingress.write_bytes(b"native-ingress-fixture")
    native_ingress_sha256 = hashlib.sha256(native_ingress.read_bytes()).hexdigest()
    approval = tmp_path / "legacy-source-approved"
    approval.write_text(
        f"{source.SINGLE_SOURCE_APPROVAL_PREFIX} qmt-linux-prod 1.2.3 "
        f"{source._python_abi()} {vendor_fingerprint} {digest} "
        "quant-qmt-poller.service 4242 quant-qmt-poller-tmux.service 4343\n",
        encoding="utf-8",
    )
    enable_marker = tmp_path / "qmt-production-enabled"
    enable_marker.write_text(
        f"{source.ENABLE_PREFIX} {'a' * 40} qmt-linux-prod {digest}\n",
        encoding="utf-8",
    )
    values = {
        "DATA_PLATFORM_REALTIME_SOURCE_RUNTIME": "linux",
        "DATA_PLATFORM_QMT_BINDING_MODULE": source.BINDING_MODULE,
        "DATA_PLATFORM_QMT_PROVIDER_API": source.PROVIDER_API,
        "DATA_PLATFORM_QMT_PROFILE_ID": "qmt-linux-prod",
        "DATA_PLATFORM_QMT_SDK_RELEASE": "1.2.3",
        "DATA_PLATFORM_QMT_PYTHON_ABI": source._python_abi(),
        "DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_PATH": str(manifest),
        "DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256": digest,
        "DATA_PLATFORM_QMT_VENDOR_SITE_PACKAGES": str(vendor),
        "DATA_PLATFORM_QMT_VENDOR_RUNTIME_SHA256": vendor_fingerprint,
        "DATA_PLATFORM_QMT_NATIVE_INGRESS_LIBRARY": str(native_ingress),
        "DATA_PLATFORM_QMT_NATIVE_INGRESS_SHA256": native_ingress_sha256,
        "DATA_PLATFORM_QMT_SDK_HOST": "127.0.0.1",
        "DATA_PLATFORM_QMT_SDK_PORT": "58610",
        "DATA_PLATFORM_QMT_DATACENTER_UNIT": "data-platform-realtime-qmt-datacenter.service",
        "DATA_PLATFORM_QMT_LEGACY_SOURCE_MODE": source.SINGLE_SOURCE_DUAL_OUTPUT_MODE,
        "DATA_PLATFORM_QMT_LEGACY_APPROVAL_FILE": str(approval),
        "DATA_PLATFORM_QMT_PREVIOUS_SOURCE_UNIT": "quant-qmt-poller.service",
        "DATA_PLATFORM_QMT_PREVIOUS_SOURCE_PID": "4242",
        "DATA_PLATFORM_QMT_PREVIOUS_SOURCE_COMPANION_UNIT": "quant-qmt-poller-tmux.service",
        "DATA_PLATFORM_QMT_PREVIOUS_SOURCE_COMPANION_PID": "4343",
        "DATA_PLATFORM_REALTIME_RELEASE_COMMIT": "a" * 40,
        "DATA_PLATFORM_QMT_PRODUCTION_ENABLE_MARKER": str(enable_marker),
    }
    for name, value in values.items():
        monkeypatch.setenv(name, value)
    return {
        "manifest": manifest,
        "vendor": vendor,
        "approval": approval,
        "enable_marker": enable_marker,
        "digest": digest,
        "vendor_fingerprint": vendor_fingerprint,
        "native_ingress": native_ingress,
    }


def test_check_is_sdk_free_and_accepts_exact_linux_contract(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _configure(monkeypatch, tmp_path)
    assert source.main(["--check"]) == 0
    output = capsys.readouterr().out
    assert "LINUX_L2_SOURCE_CONFIG=PASS" in output
    assert "sdk_invoked=false" in output


def test_staged_check_requires_activation_files_to_remain_absent(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    configured = _configure(monkeypatch, tmp_path)
    approval = configured["approval"]
    marker = configured["enable_marker"]
    assert isinstance(approval, Path)
    assert isinstance(marker, Path)
    approval.unlink()
    marker.unlink()

    assert source.main(["--check-staged"]) == 0
    output = capsys.readouterr().out
    assert "LINUX_L2_STAGED_READINESS=PASS" in output
    assert "activation_files=absent" in output
    assert "sdk_invoked=false" in output


def test_staged_check_rejects_an_early_activation_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    configured = _configure(monkeypatch, tmp_path)
    marker = configured["enable_marker"]
    assert isinstance(marker, Path)
    marker.unlink()

    assert source.main(["--check-staged"]) == 1


def test_service_check_only_opens_and_closes_the_loopback_socket(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _configure(monkeypatch, tmp_path)

    class Connection:
        closed = False

        def close(self) -> None:
            self.closed = True

    connection = Connection()
    calls: list[tuple[tuple[str, int], float]] = []

    def connect(address: tuple[str, int], *, timeout: float):
        calls.append((address, timeout))
        return connection

    monkeypatch.setattr(source.socket, "create_connection", connect)
    assert source.main(["--check-service"]) == 0
    assert calls == [(('127.0.0.1', 58610), 1.0)]
    assert connection.closed
    output = capsys.readouterr().out
    assert "LINUX_L2_SERVICE_READY=PASS" in output
    assert "sdk_invoked=false" in output


def test_service_check_fails_closed_when_manual_service_is_absent(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure(monkeypatch, tmp_path)
    monkeypatch.setattr(
        source.socket,
        "create_connection",
        lambda *args, **kwargs: (_ for _ in ()).throw(ConnectionRefusedError()),
    )
    assert source.main(["--check-service"]) == 1


@pytest.mark.parametrize(
    "legacy_mode", ("vendor-approved-dual-connection", "exclusive-takeover")
)
def test_previous_ownership_modes_are_rejected(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    legacy_mode: str,
) -> None:
    _configure(monkeypatch, tmp_path)
    monkeypatch.setenv("DATA_PLATFORM_QMT_LEGACY_SOURCE_MODE", legacy_mode)
    with pytest.raises(source.LinuxL2SourceError, match="single-source"):
        source.LinuxL2SourceConfig.from_environment()


@pytest.mark.parametrize(
    ("name", "value", "match"),
    (
        ("DATA_PLATFORM_REALTIME_SOURCE_RUNTIME", "windows", "runtime"),
        ("DATA_PLATFORM_QMT_BINDING_MODULE", "realtime.providers.other", "binding"),
        ("DATA_PLATFORM_QMT_PROVIDER_API", "unknown", "provider API"),
        ("DATA_PLATFORM_QMT_LEGACY_SOURCE_MODE", "blocked", "ownership"),
        ("DATA_PLATFORM_QMT_SDK_HOST", "192.168.251.1", "loopback"),
        ("DATA_PLATFORM_QMT_SDK_PORT", "58609", "fixed 58609 init port"),
        ("DATA_PLATFORM_QMT_PROFILE_ID", "invalid profile", "profile identity"),
        ("DATA_PLATFORM_QMT_PYTHON_ABI", "wrong-abi", "Python ABI"),
        ("DATA_PLATFORM_QMT_VENDOR_RUNTIME_SHA256", "0" * 64, "runtime SHA-256"),
    ),
)
def test_linux_source_rejects_unapproved_boundaries(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    name: str,
    value: str,
    match: str,
) -> None:
    _configure(monkeypatch, tmp_path)
    monkeypatch.setenv(name, value)
    with pytest.raises(source.LinuxL2SourceError, match=match):
        source.LinuxL2SourceConfig.from_environment()


def test_linux_source_rejects_stale_manifest_or_approval(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    configured = _configure(monkeypatch, tmp_path)
    manifest = configured["manifest"]
    assert isinstance(manifest, Path)
    manifest.write_text('{"subscriptions": [{"changed": true}]}\n', encoding="utf-8")
    with pytest.raises(source.LinuxL2SourceError, match="manifest"):
        source.LinuxL2SourceConfig.from_environment()

    _configure(monkeypatch, tmp_path)
    approval = configured["approval"]
    assert isinstance(approval, Path)
    approval.write_text(
        "APPROVE_LINUX_L2_SINGLE_SOURCE_DUAL_OUTPUT_V2 stale\n",
        encoding="utf-8",
    )
    with pytest.raises(source.LinuxL2SourceError, match="approval"):
        source.LinuxL2SourceConfig.from_environment()


def test_linux_source_rejects_stale_production_enable_marker(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    configured = _configure(monkeypatch, tmp_path)
    marker = configured["enable_marker"]
    assert isinstance(marker, Path)
    marker.write_text("ENABLE_LINUX_L2_SOURCE_V1 stale\n", encoding="utf-8")
    with pytest.raises(source.LinuxL2SourceError, match="enable marker"):
        source.LinuxL2SourceConfig.from_environment()
