from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts.release import migrate_transient_legacy_guard as migration
from scripts.verify import verify_legacy_platform_guard as guard


def test_migration_dry_run_accepts_only_finite_unit_change(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    paths = [tmp_path / name for name in ("release", "config", "cold", "spool", "socket")]
    for path in paths:
        path.write_text("stable", encoding="utf-8")
    spec = tmp_path / "legacy.json"
    spec.write_text(json.dumps({
        "version": guard.VERSION,
        "protected_paths": [{"path": str(path), "kind": "file", "sha256": True} for path in paths],
        "units": ["legacy.service", {"name": migration.BACKFILL, "comparison": "active-state"}],
        "tcp_ports": [8086],
        "health_urls": [],
    }), encoding="utf-8")
    baseline_path = tmp_path / "baseline.json"
    backfill_present = True
    legacy_active = True

    def run(command):
        if command[0] == "systemctl":
            if command[2] == migration.BACKFILL:
                data = ("LoadState=loaded\nActiveState=active\nSubState=running\nUnitFileState=transient\nMainPID=42\nNRestarts=0\nFragmentPath=/run/systemd/transient/qmt-stream-backfill.service\nResult=success\n" if backfill_present else "LoadState=not-found\nActiveState=inactive\nMainPID=0\n")
            else:
                data = f"LoadState=loaded\nActiveState={'active' if legacy_active else 'inactive'}\nSubState=running\nUnitFileState=enabled\nMainPID=41\nNRestarts=0\nFragmentPath=/etc/systemd/system/legacy.service\nExecMainStartTimestampMonotonic=100\n"
            return SimpleNamespace(returncode=0, stdout=data, stderr="")
        if command[:3] == ("ss", "-H", "-lntp"):
            return SimpleNamespace(returncode=0, stdout='LISTEN 0 128 127.0.0.1:8086 0.0.0.0:* users:(("legacy",pid=41,fd=3))', stderr="")
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    guard._write_evidence(baseline_path, guard.capture(spec, run=run))
    backfill_present = False
    original_capture = guard.capture
    def simulated_capture(path, **kwargs):
        kwargs.pop("run", None)
        return original_capture(path, run=run, **kwargs)

    monkeypatch.setattr(migration.guard, "capture", simulated_capture)
    monkeypatch.setattr(migration, "_allowed_inactive", lambda: frozenset())
    monkeypatch.setattr(migration.os, "geteuid", lambda: 0, raising=False)
    assert migration.migrate(spec, baseline_path, tmp_path / "backups", dry_run=True) is None
    assert not (tmp_path / "backups").exists()
    assert json.loads(spec.read_text(encoding="utf-8"))["units"][1]["comparison"] == "active-state"
    legacy_active = False
    with pytest.raises(guard.LegacyPlatformGuardError, match="legacy unit is not active"):
        migration.migrate(spec, baseline_path, tmp_path / "backups", dry_run=True)
    legacy_active = True
    original_verify = guard.verify
    monkeypatch.setattr(migration.guard, "verify", lambda path, baseline, **kwargs: original_verify(path, baseline, run=run, **kwargs))
    monkeypatch.setattr(migration.os, "chown", lambda *_args: None, raising=False)
    backup = migration.migrate(spec, baseline_path, tmp_path / "backups")
    assert backup is not None and (backup / "baseline.json.sha256").is_file()
    assert json.loads(spec.read_text(encoding="utf-8"))["units"][1]["comparison"] == "transient-optional"
    assert migration.migrate(spec, baseline_path, tmp_path / "backups") is None
