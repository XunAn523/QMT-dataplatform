#!/usr/bin/env python3
"""Static gate for Step 10 resource templates and one-way runtime isolation."""

from __future__ import annotations

import ast
import sys
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
RUNTIME_ROOT = REPOSITORY_ROOT / "realtime" / "runtime"
SYSTEMD_ROOT = RUNTIME_ROOT / "systemd"
ENV_PATH = RUNTIME_ROOT / "env" / "realtime-runtime.env.example"
SOURCE_PATHS = (
    REPOSITORY_ROOT / "shared" / "observability" / "metrics.py",
    RUNTIME_ROOT / "resource_budget.py",
    RUNTIME_ROOT / "health.py",
    RUNTIME_ROOT / "alerts.py",
    RUNTIME_ROOT / "status.py",
)
UNIT_NAMES = (
    "data-platform-realtime.slice.example",
    "data-platform-realtime.target.example",
    "data-platform-realtime-poller.service.example",
    "data-platform-realtime-registry.service.example",
    "data-platform-realtime-raw-cold.service.example",
)
FORBIDDEN_UNIT_DIRECTIVES = frozenset({"Requires", "Requisite", "BindsTo", "PartOf", "OnFailure", "ExecStop", "ExecStopPost"})
FORBIDDEN_IMPORT_ROOTS = frozenset({"qmt", "xtquant", "xtdata", "socket", "asyncio", "threading", "subprocess", "multiprocessing"})
FORBIDDEN_SOURCE_TEXT = ("systemctl", ".stop(", ".restart(", ".kill(", ".subscribe(")


def _parse_unit(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or line.startswith("["):
            continue
        if "=" not in line:
            raise ValueError(f"invalid unit assignment: {line}")
        key, value = line.split("=", maxsplit=1)
        if key in values:
            raise ValueError(f"duplicate unit directive: {key}")
        values[key] = value
    return values


def _import_roots(path: Path) -> set[str]:
    roots: set[str] = set()
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            roots.update(alias.name.split(".", maxsplit=1)[0].lower() for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            roots.add(node.module.split(".", maxsplit=1)[0].lower())
    return roots


def verify_step10_runtime_resources() -> list[str]:
    errors: list[str] = []
    units: dict[str, dict[str, str]] = {}
    for name in UNIT_NAMES:
        path = SYSTEMD_ROOT / name
        if not path.is_file():
            errors.append(f"required unit template missing: {path.relative_to(REPOSITORY_ROOT)}")
            continue
        try:
            unit = _parse_unit(path)
        except ValueError as error:
            errors.append(f"{path.relative_to(REPOSITORY_ROOT)}: {error}")
            continue
        forbidden = sorted(set(unit) & FORBIDDEN_UNIT_DIRECTIVES)
        if forbidden:
            errors.append(f"{path.relative_to(REPOSITORY_ROOT)} has forbidden dependency/control directives: {', '.join(forbidden)}")
        units[name] = unit
    target = units.get("data-platform-realtime.target.example", {})
    expected_wants = {
        "data-platform-realtime-poller.service",
        "data-platform-realtime-registry.service",
        "data-platform-realtime-raw-cold.service",
    }
    if set(target.get("Wants", "").split()) != expected_wants:
        errors.append("realtime target must use exactly one-way Wants edges to the three services")
    for name in UNIT_NAMES:
        if not name.endswith(".service.example"):
            continue
        unit = units.get(name, {})
        required = {"Slice", "CPUQuota", "MemoryMax", "TasksMax", "LimitNOFILE", "IOWeight", "NoNewPrivileges", "ProtectSystem"}
        missing = sorted(required - set(unit))
        if missing:
            errors.append(f"{name} lacks resource or sandbox directives: {', '.join(missing)}")
    if not ENV_PATH.is_file():
        errors.append(f"required environment example missing: {ENV_PATH.relative_to(REPOSITORY_ROOT)}")
    else:
        entries = [line for line in ENV_PATH.read_text(encoding="utf-8").splitlines() if line and not line.startswith("#")]
        keys = [line.split("=", maxsplit=1)[0] for line in entries if "=" in line]
        if len(keys) != len(set(keys)) or len(keys) != 14:
            errors.append("runtime environment example must contain exactly fourteen unique controlled values")
        if "DATA_PLATFORM_RUNTIME_MODE=disabled" not in entries:
            errors.append("runtime environment example must default to disabled mode")
    for path in SOURCE_PATHS:
        if not path.is_file():
            errors.append(f"required source missing: {path.relative_to(REPOSITORY_ROOT)}")
            continue
        roots = _import_roots(path)
        forbidden = sorted(roots & FORBIDDEN_IMPORT_ROOTS)
        if forbidden:
            errors.append(f"{path.relative_to(REPOSITORY_ROOT)} imports forbidden runtime capability: {', '.join(forbidden)}")
        source = path.read_text(encoding="utf-8")
        for token in FORBIDDEN_SOURCE_TEXT:
            if token in source:
                errors.append(f"{path.relative_to(REPOSITORY_ROOT)} contains forbidden owner/process control token: {token}")
    return errors


def main() -> int:
    errors = verify_step10_runtime_resources()
    if errors:
        print("STEP10_RUNTIME_RESOURCES_PRECHECK=FAIL")
        for error in errors:
            print(f"- {error}")
        return 1
    print("STEP10_RUNTIME_RESOURCES_PRECHECK=PASS")
    print(f"checked_python_sources={len(SOURCE_PATHS)} unit_templates={len(UNIT_NAMES)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
