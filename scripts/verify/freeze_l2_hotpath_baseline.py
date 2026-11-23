"""Freeze local Git and fixture identities. No SDK, credentials or production I/O."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import platform
import subprocess
import sys


PROTECTED = (
    "realtime/legacy_compat/", "realtime/poller_owner/",
    "realtime/providers/qmt/real_binding.py", "realtime/streaming/raw_journal.py",
    "realtime/streaming/l2_checkpoint.py", "realtime/streaming/bar_checkpoint.py",
)


def git(root, *args):
    return subprocess.check_output(
        ["git", "-C", str(root), *args], timeout=30
    ).decode("utf-8").strip()


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def freeze(root, output, fixtures):
    root = Path(root).resolve()
    output = Path(output).resolve()
    fixture_paths = [Path(item).resolve() for item in fixtures]
    if not fixture_paths or any(not p.is_file() for p in fixture_paths):
        raise ValueError("existing_explicit_fixtures_required")
    if output.exists():
        raise ValueError("new_output_directory_required")
    tracked = git(root, "ls-files", "-z").split("\0")
    protected = {
        name: sha256(root / name) for name in tracked if name
        and any(name == prefix or name.startswith(prefix) for prefix in PROTECTED)
    }
    if not protected:
        raise ValueError("protected_files_missing")
    report = dict(
        schema="l2-hotpath-baseline.v1", created_at=datetime.now(timezone.utc).isoformat(),
        repository=str(root), commit=git(root, "rev-parse", "HEAD"),
        branch=git(root, "branch", "--show-current"),
        working_tree=git(root, "status", "--porcelain"),
        python=sys.version, executable=sys.executable, platform=platform.platform(),
        production_operations="none", production_runtime_verification="NOT_PERFORMED",
        fixture_scope="offline_only_not_independent_market_correctness",
        fixtures=[dict(path=str(p), bytes=p.stat().st_size, sha256=sha256(p)) for p in fixture_paths],
        protected_files_sha256=protected,
    )
    # mkdir without exist_ok prevents accidental evidence replacement.
    output.mkdir(parents=True)
    result = output / "baseline.json"
    result.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    (output / "manifest.sha256").write_text(sha256(result) + "  baseline.json\n", encoding="utf-8")
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--fixture", type=Path, action="append", required=True)
    args = parser.parse_args(argv)
    report = freeze(args.repository, args.output, args.fixture)
    print(json.dumps(dict(commit=report["commit"], output=str(args.output),
                          protected_files=len(report["protected_files_sha256"]))))


if __name__ == "__main__":
    main()
