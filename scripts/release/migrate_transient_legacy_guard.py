"""One-time, fail-closed migration of the finite historical backfill guard.

Only the guard's own spec and sealed baseline are changed. Every other
retained-platform fingerprint must still match before the migration commits.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
import shutil
import stat
import subprocess
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from scripts.verify import verify_legacy_platform_guard as guard


BACKFILL = "qmt-stream-backfill.service"


def _replace_bytes(path: Path, payload: bytes, details: os.stat_result) -> None:
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        handle.write(payload)
        temporary = Path(handle.name)
    try:
        os.chown(temporary, details.st_uid, details.st_gid)
        os.chmod(temporary, stat.S_IMODE(details.st_mode))
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _allowed_inactive() -> frozenset[str]:
    qmt_env = Path("/etc/data-platform/realtime/qmt.env").read_text(encoding="utf-8")
    values = dict(line.split("=", 1) for line in qmt_env.splitlines() if "=" in line)
    names = {
        values.get("DATA_PLATFORM_QMT_PREVIOUS_SOURCE_UNIT", ""),
        values.get("DATA_PLATFORM_QMT_PREVIOUS_SOURCE_COMPANION_UNIT", ""),
    }
    socket = "/run/m1-l2-fitted/m1-l2-fitted-ws.sock"
    listeners = subprocess.run(["ss", "-H", "-xlpn"], capture_output=True, text=True, check=True).stdout
    if Path("/etc/nginx/conf.d/data-platform-fitted-uds.conf").is_file() and any(
        socket in line and "nginx" in line for line in listeners.splitlines()
    ):
        names.add("m1-l2-fitted.service")
    if (
        subprocess.run(["systemctl", "is-active", "--quiet", "data-platform-realtime-legacy-parquet-writer.service"], check=False).returncode == 0
        and subprocess.run(["systemctl", "is-active", "--quiet", "quant-qmt-cold-archive.service"], check=False).returncode != 0
    ):
        names.add("quant-qmt-cold-archive.service")
    return frozenset(names - {""})


def _stable(document: dict[str, object], volatile: frozenset[str], ignored: frozenset[str]) -> dict[str, object]:
    value = guard._comparable(document, volatile_paths=volatile)
    value.pop("spec_sha256")
    value["units"] = [
        item for item in value["units"]
        if isinstance(item, dict) and item.get("name") not in ignored
    ]
    return value


def migrate(spec_path: Path, baseline_path: Path, backup_root: Path, *, dry_run: bool = False) -> Path | None:
    if os.geteuid() != 0:
        raise RuntimeError("legacy guard migration requires root")
    guard._verify_sidecar(baseline_path)
    original_spec = spec_path.read_bytes()
    original_baseline = baseline_path.read_bytes()
    original_sidecar = baseline_path.with_suffix(baseline_path.suffix + ".sha256").read_bytes()
    spec = guard._load_spec(spec_path)
    baseline = json.loads(original_baseline)
    if baseline.get("spec_sha256") != hashlib.sha256(original_spec).hexdigest():
        raise RuntimeError("guard spec differs from its sealed baseline")
    targets = [entry for entry in spec["units"] if isinstance(entry, dict) and entry.get("name") == BACKFILL]
    old_targets = [entry for entry in baseline["units"] if isinstance(entry, dict) and entry.get("name") == BACKFILL]
    if len(targets) == 1 and targets[0].get("comparison") == "transient-optional":
        if len(old_targets) != 1 or old_targets[0].get("comparison") != "transient-optional":
            raise RuntimeError("guard spec was migrated without its sealed baseline")
        guard.verify(spec_path, baseline_path, allow_inactive_units=tuple(sorted(_allowed_inactive())))
        return None
    if len(targets) != 1 or targets[0].get("comparison") != "active-state" or len(old_targets) != 1 or old_targets[0].get("UnitFileState") != "transient":
        raise RuntimeError("historical backfill is not the approved transient unit")
    next_spec = copy.deepcopy(spec)
    next_target = next(entry for entry in next_spec["units"] if isinstance(entry, dict) and entry.get("name") == BACKFILL)
    next_target["comparison"] = "transient-optional"
    allowed = _allowed_inactive()
    volatile = frozenset(
        str(entry["path"]) for entry in spec["protected_paths"]
        if isinstance(entry, dict) and entry.get("identity") == "volatile"
    )
    with tempfile.TemporaryDirectory(prefix="realtime-guard-migration-") as temporary:
        candidate_spec = Path(temporary) / "legacy-platform.json"
        candidate_spec.write_text(json.dumps(next_spec, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        candidate = guard.capture(candidate_spec, allowed_inactive_units=allowed)
        if _stable(baseline, volatile, allowed | {BACKFILL}) != _stable(candidate, volatile, allowed | {BACKFILL}):
            raise RuntimeError("retained platform changed beyond the finite backfill unit")
        if dry_run:
            return None
        backup_root.mkdir(mode=0o700, parents=True, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        backup = backup_root / stamp
        backup.mkdir(mode=0o700)
        for source, name in ((spec_path, "spec.json"), (baseline_path, "baseline.json"), (baseline_path.with_suffix(baseline_path.suffix + ".sha256"), "baseline.json.sha256")):
            shutil.copy2(source, backup / name)
        metadata = [(path, path.stat()) for path in (spec_path, baseline_path, baseline_path.with_suffix(baseline_path.suffix + ".sha256"))]
        try:
            _replace_bytes(spec_path, candidate_spec.read_bytes(), metadata[0][1])
            guard._write_evidence(baseline_path, candidate)
            for path, details in metadata:
                os.chown(path, details.st_uid, details.st_gid)
                os.chmod(path, stat.S_IMODE(details.st_mode))
            guard.verify(spec_path, baseline_path, allow_inactive_units=tuple(sorted(allowed)))
        except BaseException:
            for (path, details), payload in zip(metadata, (original_spec, original_baseline, original_sidecar)):
                _replace_bytes(path, payload, details)
            raise
    return backup


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--spec", type=Path, default=Path("/etc/data-platform/realtime/legacy-platform.json"))
    parser.add_argument("--baseline", type=Path, default=Path("/var/lib/data-platform/realtime/deployment/legacy-platform-baseline.json"))
    parser.add_argument("--backup-root", type=Path, default=Path("/var/lib/data-platform/realtime/deployment/legacy-guard-baseline-history"))
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    backup = migrate(args.spec, args.baseline, args.backup_root, dry_run=args.dry_run)
    print(f"TRANSIENT_LEGACY_GUARD_MIGRATION=PASS mode={'dry-run' if args.dry_run else 'apply'} backup={backup or 'unchanged'}")


if __name__ == "__main__":
    main()
