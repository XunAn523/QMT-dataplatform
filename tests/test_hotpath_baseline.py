import hashlib
import json
from pathlib import Path

import pytest

from scripts.verify.freeze_l2_hotpath_baseline import freeze


def fake_git(monkeypatch):
    import scripts.verify.freeze_l2_hotpath_baseline as module
    def query(root, *args):
        return {("ls-files", "-z"): "realtime/legacy_compat/frozen.py\0",
                ("rev-parse", "HEAD"): "a" * 40,
                ("branch", "--show-current"): "codex/test",
                ("status", "--porcelain"): ""}[args]
    monkeypatch.setattr(module, "git", query)


def test_freeze_exact_inputs_and_protected_files(tmp_path, monkeypatch):
    fake_git(monkeypatch)
    protected = tmp_path / "realtime/legacy_compat/frozen.py"
    protected.parent.mkdir(parents=True)
    protected.write_bytes(b"immutable\n")
    fixture = tmp_path / "input.json"
    fixture.write_bytes(b"[]")
    output = tmp_path / "run"
    report = freeze(tmp_path, output, [fixture])
    assert report["fixtures"][0]["sha256"] == hashlib.sha256(b"[]").hexdigest()
    assert report["production_operations"] == "none"
    assert report["protected_files_sha256"]["realtime/legacy_compat/frozen.py"] == hashlib.sha256(b"immutable\n").hexdigest()
    assert json.loads((output / "baseline.json").read_text(encoding="utf-8")) == report
    original = (output / "baseline.json").read_bytes()
    with pytest.raises(ValueError, match="new_output"):
        freeze(tmp_path, output, [fixture])
    assert (output / "baseline.json").read_bytes() == original


def test_missing_fixture_creates_no_output(tmp_path):
    with pytest.raises(ValueError, match="fixtures"):
        freeze(tmp_path, tmp_path / "run", [tmp_path / "missing"])
    assert not (tmp_path / "run").exists()
