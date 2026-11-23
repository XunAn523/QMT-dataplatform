from __future__ import annotations

from pathlib import Path

import pytest

from realtime.providers.qmt.vendor_identity import vendor_runtime_sha256
from realtime.runtime import linux_l2_datacenter as datacenter


def _configure(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    vendor = tmp_path / "vendor"
    package = vendor / "xtquant"
    libraries = package / ".libs"
    libraries.mkdir(parents=True)
    for name in ("__init__.py", "xtconn.py", "xtdata.py"):
        (package / name).write_text(f"# {name}\n", encoding="utf-8")
    (package / "xtdata.ini").write_text("[client]\n", encoding="utf-8")
    abi = datacenter._python_abi()
    (package / f"xtpythonclient.{abi}.so").write_bytes(b"client")
    (package / "libxtquantclientbase.so").write_bytes(b"base")
    (libraries / "libzmq.so.5").write_bytes(b"zmq")
    values = {
        "DATA_PLATFORM_REALTIME_SOURCE_RUNTIME": "linux",
        "DATA_PLATFORM_QMT_PYTHON_ABI": str(abi),
        "DATA_PLATFORM_QMT_VENDOR_SITE_PACKAGES": str(vendor),
        "DATA_PLATFORM_QMT_VENDOR_RUNTIME_SHA256": vendor_runtime_sha256(vendor, str(abi)),
        "DATA_PLATFORM_QMT_SDK_RELEASE": "xtquant",
        "DATA_PLATFORM_QMT_SDK_HOST": "127.0.0.1",
        "DATA_PLATFORM_QMT_SDK_PORT": "58620",
        "DATA_PLATFORM_QMT_PREVIOUS_SOURCE_UNIT": "quant-qmt-poller.service",
    }
    for name, value in values.items():
        monkeypatch.setenv(name, value)


def test_check_is_sdk_free_and_requires_old_source_quiesced(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _configure(monkeypatch, tmp_path)
    calls: list[list[str]] = []

    class Result:
        returncode = 3

    def run(command: list[str], **_kwargs: object) -> Result:
        calls.append(command)
        return Result()

    monkeypatch.setattr(datacenter.subprocess, "run", run)
    monkeypatch.setattr(
        datacenter.importlib,
        "import_module",
        lambda _name: (_ for _ in ()).throw(AssertionError("SDK imported")),
    )
    assert datacenter.main(["--check"]) == 0
    assert calls == [["systemctl", "is-active", "--quiet", "quant-qmt-poller.service"]]
    assert "sdk_invoked=false" in capsys.readouterr().out


def test_check_rejects_old_source_or_init_port(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure(monkeypatch, tmp_path)

    class Active:
        returncode = 0

    monkeypatch.setattr(datacenter.subprocess, "run", lambda *_a, **_k: Active())
    assert datacenter.main(["--check"]) == 1

    monkeypatch.setenv("DATA_PLATFORM_QMT_SDK_PORT", "58609")
    with pytest.raises(datacenter.LinuxL2DatacenterError, match="fixed init port"):
        datacenter.LinuxL2DatacenterConfig.from_environment()


def test_staged_check_does_not_probe_old_source_or_import_sdk(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _configure(monkeypatch, tmp_path)
    monkeypatch.setattr(
        datacenter.subprocess,
        "run",
        lambda *_a, **_k: (_ for _ in ()).throw(AssertionError("old source probed")),
    )
    monkeypatch.setattr(
        datacenter.importlib,
        "import_module",
        lambda _name: (_ for _ in ()).throw(AssertionError("SDK imported")),
    )
    assert datacenter.main(["--check-staged"]) == 0
    output = capsys.readouterr().out
    assert "LINUX_L2_DATACENTER_STAGED_READINESS=PASS" in output
    assert "old_source_quiescence_deferred=true" in output
    assert "sdk_invoked=false" in output


def test_qmt_token_is_loaded_only_from_systemd_credential(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    credential_root = tmp_path / "credentials"
    credential_root.mkdir()
    (credential_root / "qmt-token").write_text("token-value\n", encoding="utf-8")
    monkeypatch.setenv("CREDENTIALS_DIRECTORY", str(credential_root))
    assert datacenter._credential("qmt-token") == "token-value"
