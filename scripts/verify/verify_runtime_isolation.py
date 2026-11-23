#!/usr/bin/env python3
"""Verify that only the owner domain may ever contain QMT SDK imports."""

from __future__ import annotations

import ast
import sys
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
REALTIME_ROOT = REPOSITORY_ROOT / "realtime"
OWNER_ROOT = REALTIME_ROOT / "poller_owner"
FORBIDDEN_OUTSIDE_OWNER = frozenset({"qmt", "xtquant", "xtdata"})
FORBIDDEN_OWNER_GUARD_TOKENS = frozenset(
    {"systemctl", "restart", "stop", "kill", "subscribe", "unsubscribe", "terminate"}
)


def imported_roots(path: Path) -> set[str]:
    roots: set[str] = set()
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            roots.update(alias.name.split(".", maxsplit=1)[0].lower() for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            roots.add(node.module.split(".", maxsplit=1)[0].lower())
    return roots


def verify_runtime_isolation() -> list[str]:
    errors: list[str] = []
    for path in REALTIME_ROOT.rglob("*.py"):
        roots = imported_roots(path)
        if not path.is_relative_to(OWNER_ROOT):
            forbidden = sorted(roots & FORBIDDEN_OUTSIDE_OWNER)
            if forbidden:
                errors.append(
                    f"{path.relative_to(REPOSITORY_ROOT)} imports QMT SDK outside owner: {', '.join(forbidden)}"
                )
    guard_path = OWNER_ROOT / "owner_guard.py"
    guard_source = guard_path.read_text(encoding="utf-8").lower()
    for token in FORBIDDEN_OWNER_GUARD_TOKENS:
        if token in guard_source:
            errors.append(f"{guard_path.relative_to(REPOSITORY_ROOT)} contains forbidden control token: {token}")
    return errors


def main() -> int:
    errors = verify_runtime_isolation()
    if errors:
        print("RUNTIME_ISOLATION_PRECHECK=FAIL")
        for error in errors:
            print(f"- {error}")
        return 1
    print("RUNTIME_ISOLATION_PRECHECK=PASS")
    print("non_owner_qmt_imports=0")
    print("owner_guard_control_actions=0")
    return 0


if __name__ == "__main__":
    sys.exit(main())
