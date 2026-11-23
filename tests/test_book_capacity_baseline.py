import hashlib
import json

import pytest

from scripts.verify.freeze_book_capacity_baseline import freeze


def setup_root(tmp_path, monkeypatch, *, dirty=""):
    import scripts.verify.freeze_book_capacity_baseline as module

    protected = tmp_path / "realtime/legacy_compat/frozen.py"
    protected.parent.mkdir(parents=True)
    protected.write_bytes(b"immutable\n")
    roles = tmp_path / "realtime/runtime/live_stages.py"
    roles.parent.mkdir(parents=True)
    roles.write_text("\n".join("class " + name + ":\n    pass\n" for name in (
        "QmtSourceLivePublisher", "RawLivePersistenceWorker", "BarLiveWorker", "CheckpointLiveWorker")), encoding="utf-8")
    fixture = tmp_path / "sealed.gz"
    fixture.write_bytes(b"sealed bounded input")
    monkeypatch.setattr(module, "git", lambda root, *args: {
        ("rev-parse", "HEAD"): "a" * 40,
        ("branch", "--show-current"): "codex/test",
        ("status", "--porcelain"): dirty,
        ("ls-files", "-z"): "realtime/legacy_compat/frozen.py\0",
    }[args])
    return fixture, hashlib.sha256(fixture.read_bytes()).hexdigest()


def test_pinned_baseline_and_no_overwrite(tmp_path, monkeypatch):
    fixture, digest = setup_root(tmp_path, monkeypatch)
    output = tmp_path / "run"
    report = freeze(tmp_path, output, fixture, digest)
    assert report["candidate_commit"] == "a" * 40
    assert report["input"]["sha256"] == digest
    assert report["production_operations"] == "none"
    assert report["deployment_allowed"] is False
    assert report["market_correctness"] == "UNVERIFIED"
    assert report["protected_files_sha256"]
    assert json.loads((output / "baseline.json").read_text(encoding="utf-8")) == report
    with pytest.raises(ValueError, match="new_output"):
        freeze(tmp_path, output, fixture, digest)


@pytest.mark.parametrize("dirty", [" M user-document.md", "?? unknown.py"])
def test_dirty_candidate_rejected_before_output(tmp_path, monkeypatch, dirty):
    fixture, digest = setup_root(tmp_path, monkeypatch, dirty=dirty)
    with pytest.raises(ValueError, match="clean_candidate"):
        freeze(tmp_path, tmp_path / "run", fixture, digest)
    assert not (tmp_path / "run").exists()


def test_hash_mismatch_and_missing_input_create_nothing(tmp_path, monkeypatch):
    fixture, _ = setup_root(tmp_path, monkeypatch)
    with pytest.raises(ValueError, match="fixture_hash"):
        freeze(tmp_path, tmp_path / "run", fixture, "0" * 64)
    with pytest.raises(ValueError, match="fixture"):
        freeze(tmp_path, tmp_path / "run", tmp_path / "absent", "0" * 64)
    assert not (tmp_path / "run").exists()


def test_budget_precedes_hash_read(tmp_path, monkeypatch):
    fixture, digest = setup_root(tmp_path, monkeypatch)
    with pytest.raises(ValueError, match="fixture_budget"):
        freeze(tmp_path, tmp_path / "run", fixture, digest, max_fixture_bytes=1)
    assert not (tmp_path / "run").exists()


def test_low_disk_refuses_output(tmp_path, monkeypatch):
    fixture, digest = setup_root(tmp_path, monkeypatch)
    import scripts.verify.freeze_book_capacity_baseline as module
    from collections import namedtuple
    monkeypatch.setattr(module.shutil, "disk_usage", lambda path: namedtuple("Disk", "free")(1))
    with pytest.raises(ValueError, match="disk_reserve"):
        freeze(tmp_path, tmp_path / "run", fixture, digest)


def test_public_exports_do_not_import_runtime(tmp_path, monkeypatch):
    fixture, digest = setup_root(tmp_path, monkeypatch)
    import scripts.verify.freeze_book_capacity_baseline as module
    from pathlib import Path
    source = Path(module.__file__).read_text()
    assert "from realtime." not in source
    assert "import paramiko" not in source
    assert freeze(tmp_path, tmp_path / "run", fixture, digest)["scope"] == "offline_sealed_window"


@pytest.mark.parametrize("missing", [True, False])
def test_missing_protected_roles_are_not_a_valid_baseline(tmp_path, monkeypatch, missing):
    fixture, digest = setup_root(tmp_path, monkeypatch)
    roles = tmp_path / "realtime/runtime/live_stages.py"
    if missing:
        roles.rename(tmp_path / "saved_roles.py")
    else:
        roles.write_text("", encoding="utf-8")
    with pytest.raises(ValueError, match="protected_roles_missing"):
        freeze(tmp_path, tmp_path / "run", fixture, digest)
    assert not (tmp_path / "run").exists()
