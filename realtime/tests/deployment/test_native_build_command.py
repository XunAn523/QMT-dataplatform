from __future__ import annotations

from pathlib import Path

from scripts.release import build_native_ingress


def test_native_build_supports_a_pinned_external_cargo_command(
    monkeypatch, tmp_path: Path
) -> None:
    crate = tmp_path / "native"
    artifact = crate / "target" / "release" / "libdata_platform_fast_ingress.so"
    artifact.parent.mkdir(parents=True)
    artifact.write_bytes(b"native")
    observed: dict[str, object] = {}

    def run(command, *, cwd, check):
        observed.update(command=command, cwd=cwd, check=check)

    monkeypatch.setattr(build_native_ingress, "CRATE", crate)
    monkeypatch.setattr(build_native_ingress.subprocess, "run", run)
    monkeypatch.setattr(build_native_ingress.platform, "system", lambda: "Linux")
    monkeypatch.setenv(
        "DATA_PLATFORM_CARGO_COMMAND",
        "container-cargo --image rust-1.85-pinned",
    )

    assert build_native_ingress.main() == 0
    assert observed == {
        "command": [
            "container-cargo",
            "--image",
            "rust-1.85-pinned",
            "build",
            "--release",
            "--locked",
        ],
        "cwd": crate,
        "check": True,
    }
