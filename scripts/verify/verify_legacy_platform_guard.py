"""Capture or verify a read-only fingerprint of the retained data platform."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import stat
import subprocess
import tempfile
import time
import urllib.request
from pathlib import Path
from typing import Callable, Mapping, Sequence


VERSION = "legacy_platform_guard.v1"
NEW_NAMESPACES = (
    Path("/opt/data-platform"),
    Path("/etc/data-platform"),
    Path("/var/lib/data-platform"),
    Path("/run/data-platform-realtime"),
)
RunCommand = Callable[[Sequence[str]], subprocess.CompletedProcess[str]]


class LegacyPlatformGuardError(RuntimeError):
    """A retained production object is missing, changed, or unsafe to inspect."""


def _default_run(command: Sequence[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        tuple(command),
        check=False,
        capture_output=True,
        text=True,
        timeout=10,
    )


def _load_spec(path: Path) -> Mapping[str, object]:
    document = json.loads(path.read_text(encoding="utf-8"))
    if document.get("version") != VERSION:
        raise LegacyPlatformGuardError("legacy guard spec version is invalid")
    protected = document.get("protected_paths")
    units = document.get("units")
    tcp_ports = document.get("tcp_ports")
    health_urls = document.get("health_urls")
    minimum_paths = 5
    if document.get('retired_scope') == 'realtime-hot-only.v1':
        from realtime.deployment.cold_retirement import load_manifest
        if load_manifest() is None:
            raise LegacyPlatformGuardError('hot-only retirement approval is missing')
        minimum_paths = 2
    if (
        not isinstance(protected, list)
        or len(protected) < minimum_paths
        or not isinstance(units, list)
        or not units
        or not isinstance(tcp_ports, list)
        or not tcp_ports
        or not isinstance(health_urls, list)
    ):
        raise LegacyPlatformGuardError("legacy guard spec is incomplete")
    encoded = json.dumps(document, ensure_ascii=False)
    if "REPLACE_" in encoded or "example.invalid" in encoded:
        raise LegacyPlatformGuardError("legacy guard spec still contains placeholders")
    return document


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _verify_sidecar(path: Path) -> None:
    sidecar = path.with_suffix(path.suffix + ".sha256")
    try:
        fields = sidecar.read_text(encoding="ascii").strip().split()
    except FileNotFoundError as error:
        raise LegacyPlatformGuardError("legacy baseline SHA-256 sidecar is missing") from error
    if len(fields) != 2 or fields[0] != _sha256(path) or fields[1] != path.name:
        raise LegacyPlatformGuardError("legacy baseline SHA-256 sidecar differs")


def _kind(mode: int) -> str:
    if stat.S_ISREG(mode):
        return "file"
    if stat.S_ISDIR(mode):
        return "directory"
    if stat.S_ISSOCK(mode):
        return "socket"
    if stat.S_ISLNK(mode):
        return "symlink"
    return "other"


def _git_fingerprint(path: Path, run: RunCommand) -> dict[str, object]:
    prefix = ("git", "-c", f"safe.directory={path}", "-C", str(path))
    commands = {
        "top_level": (*prefix, "rev-parse", "--show-toplevel"),
        "head": (*prefix, "rev-parse", "HEAD"),
        "branch": (*prefix, "branch", "--show-current"),
        "status": (*prefix, "status", "--short", "--untracked-files=normal"),
    }
    result: dict[str, object] = {}
    for key, command in commands.items():
        completed = run(command)
        if completed.returncode != 0:
            raise LegacyPlatformGuardError(
                f"cannot fingerprint protected Git worktree: {path}"
            )
        result[key] = completed.stdout.strip()
    return result


def _protected_path(entry: object, run: RunCommand) -> dict[str, object]:
    if not isinstance(entry, dict):
        raise LegacyPlatformGuardError("protected path entry must be an object")
    raw_path = entry.get("path")
    expected_kind = entry.get("kind")
    hash_content = entry.get("sha256", False)
    git_fingerprint = entry.get("git", False)
    identity = entry.get("identity", "exact")
    if (
        not isinstance(raw_path, str)
        or not Path(raw_path).is_absolute()
        or expected_kind not in {"file", "directory", "socket", "symlink"}
        or not isinstance(hash_content, bool)
        or not isinstance(git_fingerprint, bool)
        or identity not in {"exact", "volatile", "filesystem-uuid"}
    ):
        raise LegacyPlatformGuardError("protected path contract is invalid")
    path = Path(raw_path)
    if any(path == root or root in path.parents for root in NEW_NAMESPACES):
        raise LegacyPlatformGuardError("legacy guard cannot protect the new namespace")
    try:
        details = path.lstat()
    except FileNotFoundError as error:
        raise LegacyPlatformGuardError(f"protected path is missing: {path}") from error
    actual_kind = _kind(details.st_mode)
    if actual_kind != expected_kind:
        raise LegacyPlatformGuardError(f"protected path kind changed: {path}")
    if hash_content and actual_kind != "file":
        raise LegacyPlatformGuardError("SHA-256 is allowed only for regular files")
    if git_fingerprint and actual_kind != "directory":
        raise LegacyPlatformGuardError("Git fingerprint is allowed only for directories")
    if identity == "volatile" and (
        Path("/run") not in path.parents or hash_content or git_fingerprint
    ):
        raise LegacyPlatformGuardError(
            "volatile identity is allowed only for unhashed runtime paths below /run"
        )
    result: dict[str, object] = {
        "path": raw_path,
        "kind": actual_kind,
        "device": details.st_dev,
        "inode": details.st_ino,
        "uid": details.st_uid,
        "gid": details.st_gid,
        "mode": stat.S_IMODE(details.st_mode),
    }
    if actual_kind == "symlink":
        result["target"] = os.readlink(path)
    if hash_content:
        result["sha256"] = _sha256(path)
        result["size"] = details.st_size
    if git_fingerprint:
        result["git"] = _git_fingerprint(path, run)
    if identity == 'filesystem-uuid':
        if not ((actual_kind=='file' and hash_content) or (actual_kind=='directory' and git_fingerprint)):
            raise LegacyPlatformGuardError('filesystem identity requires content or Git fingerprint')
        completed=run(('findmnt','--noheadings','--output','UUID','--target',str(path)))
        uuid=completed.stdout.strip()
        if completed.returncode or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9-]{3,127}',uuid):
            raise LegacyPlatformGuardError('protected filesystem UUID unavailable')
        if path.lstat().st_dev!=details.st_dev:
            raise LegacyPlatformGuardError('protected filesystem changed during capture')
        result['filesystem_uuid']=uuid
    return result


def _unit_contract(entry: object) -> tuple[str, str]:
    if isinstance(entry, str):
        name = entry
        comparison = "exact"
    elif isinstance(entry, dict) and set(entry) == {"name", "comparison"}:
        name = entry.get("name")
        comparison = entry.get("comparison")
    else:
        raise LegacyPlatformGuardError("legacy unit contract is invalid")
    if not isinstance(name, str) or not name or any(character.isspace() for character in name):
        raise LegacyPlatformGuardError("legacy unit name is invalid")
    if comparison not in {"exact", "active-state", "timer-active", "timer-disabled", "transient-optional"}:
        raise LegacyPlatformGuardError("legacy unit comparison is invalid")
    if comparison == "timer-disabled" and name not in {
        "qmt-trade-records-watchdog.timer", "qmt-trade-records.timer", "qmt-daily-pipeline.timer"
    }:
        raise LegacyPlatformGuardError("disabled timer contract is not approved for this unit")
    return name, comparison


def _unit(
    entry: object,
    run: RunCommand,
    *,
    allowed_inactive_units: frozenset[str] = frozenset(),
) -> dict[str, object]:
    name, comparison = _unit_contract(entry)
    properties = (
        "LoadState,ActiveState,SubState,UnitFileState,MainPID,NRestarts,FragmentPath,ExecMainStartTimestampMonotonic"
    )
    if comparison == "active-state":
        properties += ",Result"
    completed = run(("systemctl", "show", name, f"--property={properties}", "--no-pager"))
    if completed.returncode != 0:
        raise LegacyPlatformGuardError(f"cannot inspect legacy unit: {name}")
    values: dict[str, str] = {}
    for line in completed.stdout.splitlines():
        key, separator, value = line.partition("=")
        if separator:
            values[key] = value
    if comparison == "transient-optional":
        # systemd-run --collect removes the unit when the finite job exits.
        # Its absence is normal, but a persistent replacement is not.
        if values.get("LoadState") == "not-found":
            if values.get("ActiveState") != "inactive" or values.get("MainPID") not in {"", "0"}:
                raise LegacyPlatformGuardError(f"transient legacy unit has an invalid absent state: {name}")
        elif values.get("LoadState") != "loaded" or values.get("UnitFileState") != "transient":
            raise LegacyPlatformGuardError(f"legacy transient unit was replaced: {name}")
        return {"name": name, "comparison": comparison}
    if comparison == "timer-disabled":
        # These independent historical jobs remain dormant. This is an exact
        # disabled-state contract, not a wildcard liveness exception or PASS
        # for historical imports. Preserve the timer AND trigger definitions.
        if (values.get("LoadState") != "loaded" or values.get("ActiveState") != "inactive"
                or values.get("SubState") != "dead" or values.get("UnitFileState") != "disabled"
                or values.get("MainPID", "") not in {"", "0"}):
            raise LegacyPlatformGuardError(f"legacy timer must remain disabled: {name}")
        definitions = {}
        for unit in (name, name.removesuffix(".timer") + ".service"):
            result = run(("systemctl", "cat", unit))
            if result.returncode or not result.stdout:
                raise LegacyPlatformGuardError(f"disabled timer definition is missing: {unit}")
            definitions[unit] = hashlib.sha256(result.stdout.encode()).hexdigest()
        return {"name": name, "comparison": comparison,
                **{key: values.get(key, "") for key in (
                    "LoadState", "ActiveState", "SubState", "UnitFileState", "MainPID", "NRestarts", "FragmentPath")},
                "definition_sha256": definitions}
    if name in allowed_inactive_units:
        if (
            values.get("LoadState") != "loaded"
            or values.get("ActiveState") != "inactive"
            or values.get("MainPID") not in {"", "0"}
        ):
            raise LegacyPlatformGuardError(
                f"approved previous source unit is not quiesced: {name}"
            )
        return {
            "name": name,
            "comparison": "approved-inactive-source",
            "LoadState": values.get("LoadState", ""),
            "ActiveState": values.get("ActiveState", ""),
            "SubState": values.get("SubState", ""),
            "MainPID": values.get("MainPID", ""),
            "NRestarts": values.get("NRestarts", ""),
            "FragmentPath": values.get("FragmentPath", ""),
        }
    if values.get("LoadState") != "loaded" or values.get("ActiveState") != "active":
        raise LegacyPlatformGuardError(f"legacy unit is not active: {name}")
    if comparison == "timer-active":
        if values.get("SubState") not in {"waiting", "running", "elapsed"}:
            raise LegacyPlatformGuardError(
                f"legacy timer is not in an active scheduler state: {name}"
            )
        stable_properties = (
            "LoadState",
            "ActiveState",
            "UnitFileState",
            "NRestarts",
            "FragmentPath",
        )
        return {
            "name": name,
            "comparison": comparison,
            **{key: values.get(key, "") for key in stable_properties},
        }
    if comparison == "active-state":
        try:
            main_pid = int(values.get("MainPID", "0"))
        except ValueError as error:
            raise LegacyPlatformGuardError(
                f"legacy active-state unit has an invalid PID: {name}"
            ) from error
        if (
            values.get("SubState") != "running"
            or values.get("Result") != "success"
            or main_pid <= 0
        ):
            raise LegacyPlatformGuardError(
                f"legacy active-state unit is not healthy: {name}"
            )
        stable_properties = (
            "LoadState",
            "ActiveState",
            "SubState",
            "UnitFileState",
            "NRestarts",
            "FragmentPath",
            "Result",
        )
        return {
            "name": name,
            "comparison": comparison,
            **{key: values.get(key, "") for key in stable_properties},
        }
    return {"name": name, **values}


def _listeners(spec: Mapping[str, object], run: RunCommand) -> dict[str, object]:
    ports = spec["tcp_ports"]
    assert isinstance(ports, list)
    normalized_ports: list[int] = []
    for value in ports:
        if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= 65535:
            raise LegacyPlatformGuardError("legacy TCP port is invalid")
        normalized_ports.append(value)
    completed = run(("ss", "-H", "-lntp"))
    if completed.returncode != 0:
        raise LegacyPlatformGuardError("cannot inspect legacy TCP listeners")
    lines = completed.stdout.splitlines()
    result: dict[str, object] = {}
    for port in sorted(set(normalized_ports)):
        matched = sorted(
            _normalize_ss(line) for line in lines if f":{port} " in f"{line} "
        )
        if not matched:
            raise LegacyPlatformGuardError(f"legacy TCP port is not listening: {port}")
        result[str(port)] = matched

    socket_paths = [
        entry["path"]
        for entry in spec["protected_paths"]  # type: ignore[index]
        if isinstance(entry, dict) and entry.get("kind") == "socket"
    ]
    completed = run(("ss", "-H", "-lxnp"))
    if completed.returncode != 0:
        raise LegacyPlatformGuardError("cannot inspect legacy Unix listeners")
    unix_lines = completed.stdout.splitlines()
    for socket_path in socket_paths:
        matched = sorted(_normalize_ss(line) for line in unix_lines if socket_path in line)
        if not matched:
            raise LegacyPlatformGuardError(f"legacy Unix socket is not listening: {socket_path}")
        result[socket_path] = matched
    return result


def _normalize_ss(line: str) -> str:
    """Discard volatile queues/PIDs while retaining listener program identity."""
    fields = line.split()
    if len(fields) < 4:
        raise LegacyPlatformGuardError("socket inventory contains an invalid row")
    if fields[0].startswith("u_") and len(fields) >= 7 and fields[5].isdigit():
        stable = " ".join((fields[0], fields[3], fields[4], "inode=*", *fields[6:]))
    else:
        stable = " ".join((fields[0], *fields[3:]))
    stable = re.sub(r"pid=[0-9]+", "pid=*", stable)
    return re.sub(r"fd=[0-9]+", "fd=*", stable)


def _health(url: object) -> dict[str, object]:
    if not isinstance(url, str) or not url.startswith("http://") or "@" in url:
        raise LegacyPlatformGuardError("legacy health URL must be credential-free HTTP")
    try:
        with urllib.request.urlopen(url, timeout=3) as response:  # noqa: S310
            body = response.read(65_537)
            status = response.status
    except OSError as error:
        raise LegacyPlatformGuardError(f"legacy health check failed: {url}") from error
    if status != 200 or len(body) > 65_536:
        raise LegacyPlatformGuardError(f"legacy health response is invalid: {url}")
    return {"url": url, "status": status}


def capture(
    spec_path: Path,
    *,
    run: RunCommand = _default_run,
    allowed_inactive_units: frozenset[str] = frozenset(),
) -> dict[str, object]:
    spec = _load_spec(spec_path)
    return {
        "version": VERSION,
        "spec_sha256": _sha256(spec_path),
        "captured_at_utc_ns": time.time_ns(),
        "protected_paths": [
            _protected_path(entry, run) for entry in spec["protected_paths"]  # type: ignore[index]
        ],
        "units": [
            _unit(name, run, allowed_inactive_units=allowed_inactive_units)
            for name in spec["units"]  # type: ignore[index]
        ],
        "listeners": _listeners(spec, run),
        "health": [_health(url) for url in spec["health_urls"]],  # type: ignore[index]
    }


def _comparable(
    document: Mapping[str, object],
    *,
    volatile_paths: frozenset[str] = frozenset(),
    filesystem_paths: frozenset[str] = frozenset(),
) -> dict[str, object]:
    comparable = {
        key: document[key]
        for key in ("version", "spec_sha256", "protected_paths", "units", "listeners", "health")
    }
    protected_paths = comparable.get("protected_paths")
    if (volatile_paths or filesystem_paths) and isinstance(protected_paths, list):
        comparable = {
            **comparable,
            "protected_paths": [
                {
                    key: value
                    for key, value in item.items()
                    if not ((item.get('path') in volatile_paths and key in {'device','inode'})
                        or (item.get('path') in filesystem_paths and item.get('filesystem_uuid') and key=='device'))
                }
                if isinstance(item, dict)
                else item
                for item in protected_paths
            ],
        }
    return comparable


def verify(
    spec_path: Path,
    baseline_path: Path,
    *,
    run: RunCommand = _default_run,
    allow_inactive_unit: str | None = None,
    allow_inactive_units: tuple[str, ...] = (),
) -> dict[str, object]:
    _verify_sidecar(baseline_path)
    baseline = json.loads(baseline_path.read_text(encoding="utf-8"))
    spec = _load_spec(spec_path)
    volatile_paths = frozenset(
        str(entry["path"])
        for entry in spec["protected_paths"]  # type: ignore[index]
        if isinstance(entry, dict) and entry.get("identity") == "volatile"
    )
    filesystem_paths=frozenset(str(entry['path']) for entry in spec['protected_paths']
        if isinstance(entry,dict) and entry.get('identity')=='filesystem-uuid')
    allowed = frozenset(
        unit
        for unit in (*allow_inactive_units, allow_inactive_unit)
        if unit
    )
    current = capture(spec_path, run=run, allowed_inactive_units=allowed)
    baseline_comparable = (
        _comparable(baseline, volatile_paths=volatile_paths,filesystem_paths=filesystem_paths)
        if isinstance(baseline, dict)
        else {}
    )
    current_comparable = _comparable(current, volatile_paths=volatile_paths,filesystem_paths=filesystem_paths)
    if allowed:
        baseline_units = baseline_comparable.get("units")
        current_units = current_comparable.get("units")
        if not isinstance(baseline_units, list) or not isinstance(current_units, list):
            raise LegacyPlatformGuardError("legacy unit evidence is invalid")
        baseline_names = {
            item.get("name") for item in baseline_units if isinstance(item, dict)
        }
        if not allowed.issubset(baseline_names):
            raise LegacyPlatformGuardError(
                "approved inactive source group is absent from the legacy baseline"
            )
        baseline_comparable = {
            **baseline_comparable,
            "units": [
                item for item in baseline_units if item.get("name") not in allowed
            ],
        }
        current_comparable = {
            **current_comparable,
            "units": [
                item for item in current_units if item.get("name") not in allowed
            ],
        }
    if not isinstance(baseline, dict) or baseline_comparable != current_comparable:
        raise LegacyPlatformGuardError("retained data platform differs from its baseline")
    return current


def _write_evidence(path: Path, document: Mapping[str, object]) -> None:
    payload = (json.dumps(document, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode()
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        handle.write(payload)
        temporary = Path(handle.name)
    os.replace(temporary, path)
    digest = hashlib.sha256(payload).hexdigest()
    sidecar = path.with_suffix(path.suffix + ".sha256")
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False, mode="w", encoding="ascii") as handle:
        handle.write(f"{digest}  {path.name}\n")
        temporary_sidecar = Path(handle.name)
    os.replace(temporary_sidecar, sidecar)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--spec", type=Path, required=True)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--allow-inactive-unit", action="append", default=[])
    args = parser.parse_args(argv)
    try:
        if args.allow_inactive_unit and args.baseline is None:
            raise LegacyPlatformGuardError(
                "inactive-source exception requires a verified baseline"
            )
        document = (
            verify(
                args.spec,
                args.baseline,
                allow_inactive_units=tuple(args.allow_inactive_unit),
            )
            if args.baseline is not None
            else capture(args.spec)
        )
        _write_evidence(args.output, document)
    except (LegacyPlatformGuardError, OSError, ValueError, json.JSONDecodeError) as error:
        print(f"LEGACY_PLATFORM_GUARD=FAIL reason={error}", file=os.sys.stderr)
        return 1
    print("LEGACY_PLATFORM_GUARD=PASS")
    print(f"mode={'verify' if args.baseline is not None else 'capture'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
