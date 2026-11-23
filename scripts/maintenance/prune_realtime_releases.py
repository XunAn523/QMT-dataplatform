#!/usr/bin/env python3
"""Safely reclaim immutable realtime releases that cannot be referenced at runtime."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import time
from collections import defaultdict
from pathlib import Path
from typing import Iterable

try:
    import fcntl
except ImportError:  # pragma: no cover - the command is Linux-only; helpers are unit-tested on Windows.
    fcntl = None  # type: ignore[assignment]


RELEASE_ROOT = Path("/opt/data-platform/releases")
STATE_ROOT = Path("/var/lib/data-platform/realtime")
EVIDENCE_ROOT = STATE_ROOT / "deployment" / "release-prune"
LOCK_PATH = Path("/run/data-platform-realtime/release-prune.lock")
COMMIT = re.compile(r"^[0-9a-f]{40}$")
COMMIT_IN_TEXT = re.compile(rb"(?<![0-9a-f])([0-9a-f]{40})(?![0-9a-f])")
CONFIRMATION = "PRUNE_REALTIME_RELEASES_V1"


def _commits(data: bytes) -> set[str]:
    return {match.group(1).decode("ascii") for match in COMMIT_IN_TEXT.finditer(data)}


def _read_limited(path: Path, limit: int = 4 * 1024 * 1024) -> bytes:
    try:
        if not path.is_file() or path.stat().st_size > limit:
            return b""
        return path.read_bytes()
    except (OSError, PermissionError):
        return b""


def _add_text_references(
    protected: dict[str, set[str]], roots: Iterable[Path], reason: str
) -> None:
    for root in roots:
        if not root.exists():
            continue
        paths = [root] if root.is_file() else root.rglob("*")
        for path in paths:
            for commit in _commits(_read_limited(path)):
                protected[commit].add(f"{reason}:{path}")


def _add_files_references(
    protected: dict[str, set[str]], paths: Iterable[Path], reason: str
) -> None:
    for path in paths:
        for commit in _commits(_read_limited(path)):
            protected[commit].add(f"{reason}:{path}")


def _add_runtime_references(protected: dict[str, set[str]]) -> None:
    for process in Path("/proc").glob("[0-9]*"):
        for name in ("cmdline", "environ"):
            for commit in _commits(_read_limited(process / name, limit=1024 * 1024)):
                protected[commit].add(f"running-process:{process.name}:{name}")
        for name in ("exe", "cwd"):
            try:
                target = os.fsencode(os.readlink(process / name))
            except OSError:
                continue
            for commit in _commits(target):
                protected[commit].add(f"running-process:{process.name}:{name}")


def _add_symlink_references(protected: dict[str, set[str]]) -> None:
    for root in (Path("/opt/data-platform"), Path("/etc/nginx")):
        if not root.exists():
            continue
        for current, directories, files in os.walk(root, followlinks=False):
            current_path = Path(current)
            depth = len(current_path.relative_to(root).parts)
            if depth >= 4:
                directories.clear()
            if root == Path("/opt/data-platform") and current_path == root:
                directories[:] = [item for item in directories if item not in {"releases", "native"}]
            for name in directories + files:
                path = current_path / name
                if path.is_symlink():
                    try:
                        target = os.fsencode(path.resolve(strict=False))
                    except OSError:
                        continue
                    for commit in _commits(target):
                        protected[commit].add(f"symlink:{path}")


def _source_head(source_repository: Path) -> str | None:
    try:
        value = subprocess.run(
            ["git", "-c", f"safe.directory={source_repository}", "-C", str(source_repository), "rev-parse", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None
    return value if COMMIT.fullmatch(value) else None


def discover_releases(release_root: Path = RELEASE_ROOT) -> tuple[list[Path], list[Path]]:
    valid: list[Path] = []
    invalid: list[Path] = []
    for path in release_root.iterdir():
        if not path.is_dir() or not COMMIT.fullmatch(path.name):
            continue
        marker = path / ".data-platform-release-commit"
        try:
            marker_value = marker.read_text(encoding="ascii").strip()
        except OSError:
            marker_value = ""
        (valid if marker_value == path.name else invalid).append(path)
    return valid, invalid


def build_plan(
    release_root: Path,
    protected: dict[str, set[str]],
    keep_recent: int,
) -> dict[str, object]:
    valid, invalid = discover_releases(release_root)
    newest = sorted(valid, key=lambda item: (item.stat().st_mtime_ns, item.name), reverse=True)
    for path in newest[:keep_recent]:
        protected[path.name].add(f"newest-{keep_recent}")
    for path in invalid:
        protected[path.name].add("invalid-or-missing-release-marker")
    candidates = sorted(path.name for path in valid if path.name not in protected)
    return {
        "version": "realtime_release_prune.v1",
        "release_root": str(release_root),
        "keep_recent": keep_recent,
        "release_count": len(valid) + len(invalid),
        "valid_release_count": len(valid),
        "invalid_release_count": len(invalid),
        "protected": {key: sorted(value) for key, value in sorted(protected.items())},
        "candidates": candidates,
    }


def _directory_size(path: Path) -> int:
    result = subprocess.run(
        ["du", "-sb", "--", str(path)], check=True, capture_output=True, text=True, timeout=300
    )
    return int(result.stdout.split()[0])


def _write_evidence(path: Path, payload: dict[str, object]) -> str:
    path.parent.mkdir(mode=0o750, parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + f".tmp-{os.getpid()}")
    encoded = (json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n").encode()
    temporary.write_bytes(encoded)
    os.chmod(temporary, 0o640)
    os.replace(temporary, path)
    digest = hashlib.sha256(encoded).hexdigest()
    digest_path = path.with_suffix(path.suffix + ".sha256")
    digest_path.write_text(f"{digest}  {path.name}\n", encoding="ascii")
    os.chmod(digest_path, 0o640)
    return digest


def _default_protection(source_repository: Path) -> dict[str, set[str]]:
    protected: dict[str, set[str]] = defaultdict(set)
    head = _source_head(source_repository)
    if head:
        protected[head].add(f"source-head:{source_repository}")
    _add_runtime_references(protected)
    _add_symlink_references(protected)
    _add_text_references(
        protected,
        (
            Path("/etc/systemd/system"),
            Path("/run/systemd/system"),
            Path("/etc/data-platform/realtime"),
        ),
        "active-config",
    )
    # State files are the authoritative rollback identities. Historical JSON evidence
    # remains useful without retaining its corresponding immutable runtime tree.
    deployment = STATE_ROOT / "deployment"
    if deployment.exists():
        _add_files_references(protected, deployment.rglob("*.state"), "rollback-state")
    return protected


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true", help="move verified candidates to quarantine and delete them")
    parser.add_argument("--confirm", default="", help=f"required with --apply: {CONFIRMATION}")
    parser.add_argument("--keep-recent", type=int, default=5)
    parser.add_argument("--source-repository", type=Path, default=Path("/home/xuanling/data-platform-acceptance"))
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if fcntl is None:
        raise SystemExit("release pruning is supported only on Linux")
    if os.geteuid() != 0:
        raise SystemExit("release pruning must run as root")
    if args.keep_recent < 2:
        raise SystemExit("--keep-recent must be at least 2")
    if args.apply and args.confirm != CONFIRMATION:
        raise SystemExit(f"--apply requires --confirm {CONFIRMATION}")
    if RELEASE_ROOT.resolve() != Path("/opt/data-platform/releases"):
        raise SystemExit("fixed release root validation failed")
    LOCK_PATH.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
    with LOCK_PATH.open("w", encoding="ascii") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        protected = _default_protection(args.source_repository.resolve())
        plan = build_plan(RELEASE_ROOT, protected, args.keep_recent)
        candidates = [RELEASE_ROOT / value for value in plan["candidates"]]
        sizes = {path.name: _directory_size(path) for path in candidates}
        now = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        plan.update(
            {
                "created_at_epoch": int(time.time()),
                "mode": "apply" if args.apply else "dry-run",
                "candidate_bytes": sizes,
                "candidate_total_bytes": sum(sizes.values()),
            }
        )
        evidence = EVIDENCE_ROOT / f"release-prune-{now}-{os.getpid()}.plan.json"
        plan_sha = _write_evidence(evidence, plan)
        print(f"MODE={plan['mode']}")
        print(f"RELEASE_COUNT={plan['release_count']}")
        print(f"PROTECTED_COUNT={len(plan['protected'])}")
        print(f"CANDIDATE_COUNT={len(candidates)}")
        print(f"CANDIDATE_TOTAL_BYTES={plan['candidate_total_bytes']}")
        print(f"PLAN={evidence}")
        print(f"PLAN_SHA256={plan_sha}")
        if not args.apply:
            return 0

        # Re-discover immediately before mutation. Any concurrent release or marker
        # change invalidates the plan rather than widening the deletion set.
        verification = build_plan(RELEASE_ROOT, _default_protection(args.source_repository.resolve()), args.keep_recent)
        if verification["candidates"] != plan["candidates"]:
            raise SystemExit("release set or protection references changed after planning")
        quarantine = RELEASE_ROOT / f".prune-quarantine-{now}-{os.getpid()}"
        quarantine.mkdir(mode=0o700)
        moved: list[str] = []
        try:
            for path in candidates:
                resolved = path.resolve(strict=True)
                if resolved.parent != RELEASE_ROOT or not COMMIT.fullmatch(resolved.name):
                    raise RuntimeError(f"unsafe release candidate: {path}")
                marker = resolved / ".data-platform-release-commit"
                if marker.read_text(encoding="ascii").strip() != resolved.name:
                    raise RuntimeError(f"release marker changed: {path}")
                os.replace(resolved, quarantine / resolved.name)
                moved.append(resolved.name)
        except Exception:
            for commit in reversed(moved):
                os.replace(quarantine / commit, RELEASE_ROOT / commit)
            quarantine.rmdir()
            raise
        shutil.rmtree(quarantine)
        result = dict(plan)
        result.update({"deleted": moved, "completed_at_epoch": int(time.time())})
        result_path = EVIDENCE_ROOT / f"release-prune-{now}-{os.getpid()}.result.json"
        result_sha = _write_evidence(result_path, result)
        print(f"DELETED_COUNT={len(moved)}")
        print(f"RESULT={result_path}")
        print(f"RESULT_SHA256={result_sha}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
