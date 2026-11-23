"""Freeze a SHA-pinned, bounded offline window; no SDK or production access."""
from __future__ import annotations

import argparse
import ast
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import sys

from scripts.verify.freeze_l2_hotpath_baseline import PROTECTED, git


def bounded_hash(path, maximum):
    path = Path(path)
    if not path.is_file() or path.is_symlink():
        raise ValueError("fixture_regular_file_required")
    size = path.stat().st_size
    if size > maximum:
        raise ValueError("fixture_budget")
    digest = hashlib.sha256()
    read = 0
    with path.open("rb") as source:
        while block := source.read(min(1024 * 1024, maximum - read + 1)):
            read += len(block)
            if read > maximum:
                raise ValueError("fixture_budget")
            digest.update(block)
    if read != size or path.stat().st_size != size:
        raise ValueError("fixture_changed")
    return dict(path=str(path.resolve()), bytes=read, sha256=digest.hexdigest())


def freeze(root, output, fixture, expected_sha256, *, max_fixture_bytes=64 * 1024**2):
    root, output = Path(root).resolve(), Path(output).absolute()
    if output.exists():
        raise ValueError("new_output_directory_required")
    if re.fullmatch(r"[a-f0-9]{64}", expected_sha256 or "") is None:
        raise ValueError("fixture_hash_required")
    if type(max_fixture_bytes) is not int or not 1 <= max_fixture_bytes <= 64 * 1024**2:
        raise ValueError("fixture_budget")
    if git(root, "status", "--porcelain"):
        raise ValueError("fixed_clean_candidate_required")
    commit = git(root, "rev-parse", "HEAD")
    if re.fullmatch(r"[a-f0-9]{40}", commit) is None:
        raise ValueError("full_commit_required")
    record = bounded_hash(fixture, max_fixture_bytes)
    if record["sha256"] != expected_sha256:
        raise ValueError("fixture_hash_mismatch")
    tracked = [name for name in git(root, "ls-files", "-z").split("\0") if name]
    protected = {name: bounded_hash(root / name, 2 * 1024**2)["sha256"] for name in tracked
                 if any(name == prefix or name.startswith(prefix)
                        for prefix in (*PROTECTED, "realtime/fast_ingress/"))}
    if not protected:
        raise ValueError("protected_files_missing")
    role_path = root / "realtime/runtime/live_stages.py"
    role_names = {"QmtSourceLivePublisher", "RawLivePersistenceWorker", "BarLiveWorker", "CheckpointLiveWorker"}
    if not role_path.is_file():
        raise ValueError("protected_roles_missing")
    roles = {}
    if role_path.exists():
        if role_path.stat().st_size > 2 * 1024**2:
            raise ValueError("protected_role_budget")
        roles = {node.name: hashlib.sha256(ast.dump(node, include_attributes=False).encode()).hexdigest()
                 for node in ast.parse(role_path.read_text(encoding="utf-8")).body
                 if isinstance(node, ast.ClassDef) and node.name in role_names}
        if set(roles) != role_names:
            raise ValueError("protected_roles_missing")
    dependencies = {name: bounded_hash(root / name, 1024**2)["sha256"]
                    for name in ("pyproject.toml", "requirements-dev.txt") if (root / name).is_file()}
    ancestor = output.parent
    while not ancestor.exists():
        ancestor = ancestor.parent
    disk = shutil.disk_usage(ancestor)
    if disk.free < 5 * 1024**3:
        raise ValueError("disk_reserve_5GiB")
    if git(root, "rev-parse", "HEAD") != commit or git(root, "status", "--porcelain"):
        raise ValueError("candidate_changed")
    report = dict(schema="book-capacity-baseline.v1", candidate_commit=commit,
                  branch=git(root, "branch", "--show-current"),
                  created_at=datetime.now(timezone.utc).isoformat(),
                  scope="offline_sealed_window", production_operations="none",
                  production_runtime_verification="SEPARATE_OPERATOR_RECEIPT_REQUIRED",
                  deployment_allowed=False, market_correctness="UNVERIFIED",
                  input=record, protected_files_sha256=protected, protected_role_ast_sha256=roles,
                  dependency_files_sha256=dependencies,
                  machine=dict(platform=platform.platform(), logical_cpus=os.cpu_count(),
                               python=sys.version, interpreter=sys.executable, disk_free_bytes=disk.free),
                  limitations=["Hash integrity does not prove capture completeness or market correctness",
                               "No capacity or production performance signed"])
    output.mkdir(parents=True, exist_ok=False)
    result = output / "baseline.json"
    with result.open("x", encoding="utf-8") as handle:
        json.dump(report, handle, ensure_ascii=False, indent=2)
    with (output / "manifest.sha256").open("x", encoding="ascii") as handle:
        handle.write(hashlib.sha256(result.read_bytes()).hexdigest() + "  baseline.json\n")
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args(argv)
    report = freeze(args.repository, args.output, args.fixture, args.sha256)
    print(json.dumps(dict(candidate=report["candidate_commit"],
                          protected_files=len(report["protected_files_sha256"]),
                          protected_roles=len(report["protected_role_ast_sha256"]),
                          deployment_allowed=False)))


if __name__ == "__main__":
    main()
