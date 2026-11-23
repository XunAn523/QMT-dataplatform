#!/usr/bin/env python3
"""Static gate: Step 5 lifecycle code remains QMT-, network-, and task-free."""

from __future__ import annotations

import ast
import sys
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SOURCE_PATHS = (
    REPOSITORY_ROOT / "realtime" / "poller_owner" / "lifecycle.py",
    REPOSITORY_ROOT / "realtime" / "runtime" / "systemd" / "notify_port.py",
)
FORBIDDEN_IMPORT_ROOTS = frozenset(
    {
        "qmt",
        "xtquant",
        "xtdata",
        "socket",
        "asyncio",
        "threading",
        "subprocess",
        "multiprocessing",
    }
)
FORBIDDEN_METHODS = frozenset(
    {
        "connect",
        "bind",
        "listen",
        "sendall",
        "recv",
        "sleep",
        "create_task",
        "start",
        "system",
        "popen",
    }
)


class StepFiveQmtFreeVisitor(ast.NodeVisitor):
    def __init__(self, path: Path) -> None:
        self.path = path
        self.errors: list[str] = []

    def error(self, node: ast.AST, message: str) -> None:
        relative_path = self.path.relative_to(REPOSITORY_ROOT)
        self.errors.append(f"{relative_path}:{node.lineno}: {message}")

    def visit_Import(self, node: ast.Import) -> None:
        for alias in node.names:
            root = alias.name.split(".", maxsplit=1)[0].lower()
            if root in FORBIDDEN_IMPORT_ROOTS:
                self.error(node, f"forbidden import: {alias.name}")
        self.generic_visit(node)

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        root = (node.module or "").split(".", maxsplit=1)[0].lower()
        if root in FORBIDDEN_IMPORT_ROOTS:
            self.error(node, f"forbidden import: {node.module}")
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        if isinstance(node.func, ast.Attribute) and node.func.attr in FORBIDDEN_METHODS:
            self.error(node, f"forbidden lifecycle side effect: {node.func.attr}")
        self.generic_visit(node)


def verify_step_five_sources() -> list[str]:
    """Return every static isolation failure without executing owner lifecycle code."""
    errors: list[str] = []
    for path in SOURCE_PATHS:
        if not path.is_file():
            errors.append(f"required source missing: {path.relative_to(REPOSITORY_ROOT)}")
            continue
        visitor = StepFiveQmtFreeVisitor(path)
        visitor.visit(ast.parse(path.read_text(encoding="utf-8"), filename=str(path)))
        errors.extend(visitor.errors)
    return errors


def main() -> int:
    errors = verify_step_five_sources()
    if errors:
        print("STEP05_QMT_FREE_PRECHECK=FAIL")
        for error in errors:
            print(f"- {error}")
        return 1
    print("STEP05_QMT_FREE_PRECHECK=PASS")
    print(f"checked_python_sources={len(SOURCE_PATHS)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
