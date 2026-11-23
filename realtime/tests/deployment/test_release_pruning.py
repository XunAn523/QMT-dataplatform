from collections import defaultdict
from pathlib import Path

from scripts.maintenance.prune_realtime_releases import (
    CONFIRMATION,
    RELEASE_ROOT,
    build_plan,
)


def _release(root: Path, commit: str, marker: str | None = None) -> Path:
    release = root / commit
    release.mkdir()
    (release / ".data-platform-release-commit").write_text(marker or commit, encoding="ascii")
    return release


def test_prune_plan_keeps_referenced_recent_and_invalid_releases(tmp_path: Path) -> None:
    commits = [f"{value:040x}" for value in range(1, 8)]
    for index, commit in enumerate(commits):
        release = _release(tmp_path, commit)
        # Stable, deterministic ordering independent of test filesystem timestamp precision.
        timestamp = 1_700_000_000 + index
        import os

        os.utime(release, (timestamp, timestamp))
    invalid = "f" * 40
    _release(tmp_path, invalid, "0" * 40)
    protected = defaultdict(set)
    protected[commits[0]].add("running-process")
    plan = build_plan(tmp_path, protected, keep_recent=2)
    assert commits[0] not in plan["candidates"]
    assert commits[-1] not in plan["candidates"]
    assert commits[-2] not in plan["candidates"]
    assert invalid not in plan["candidates"]
    assert plan["protected"][invalid] == ["invalid-or-missing-release-marker"]
    assert plan["candidates"] == sorted(commits[1:-2])


def test_prune_command_has_fixed_root_explicit_confirmation_and_quarantine() -> None:
    source = Path("scripts/maintenance/prune_realtime_releases.py").read_text(encoding="utf-8")
    assert RELEASE_ROOT == Path("/opt/data-platform/releases")
    assert CONFIRMATION in source
    assert "--apply requires --confirm" in source
    assert "resolved.parent != RELEASE_ROOT" in source
    assert ".data-platform-release-commit" in source
    assert ".prune-quarantine-" in source
    assert "os.replace(resolved, quarantine / resolved.name)" in source
    assert "shutil.rmtree(quarantine)" in source
    assert "release set or protection references changed after planning" in source
