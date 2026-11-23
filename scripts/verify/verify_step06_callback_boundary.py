#!/usr/bin/env python3
"""Static gate for the Step 6 callback freeze and one-shot publish boundary."""

from __future__ import annotations

import ast
import sys
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SOURCE_PATH = REPOSITORY_ROOT / "realtime" / "fast_ingress" / "python" / "callback_freezer.py"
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
        "logging",
        "json",
    }
)
FORBIDDEN_METHODS = frozenset(
    {
        "open",
        "read",
        "write",
        "connect",
        "bind",
        "listen",
        "send",
        "sendall",
        "recv",
        "sleep",
        "acquire",
        "release",
        "join",
        "create_task",
        "retry",
    }
)


class CallbackBoundaryVisitor(ast.NodeVisitor):
    def __init__(self) -> None:
        self.errors: list[str] = []

    def error(self, node: ast.AST, message: str) -> None:
        self.errors.append(f"{SOURCE_PATH.relative_to(REPOSITORY_ROOT)}:{node.lineno}: {message}")

    def visit_Import(self, node: ast.Import) -> None:
        for alias in node.names:
            if alias.name.split(".", maxsplit=1)[0].lower() in FORBIDDEN_IMPORT_ROOTS:
                self.error(node, f"forbidden import: {alias.name}")
        self.generic_visit(node)

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        root = (node.module or "").split(".", maxsplit=1)[0].lower()
        if root in FORBIDDEN_IMPORT_ROOTS:
            self.error(node, f"forbidden import: {node.module}")
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        if isinstance(node.func, ast.Attribute) and node.func.attr in FORBIDDEN_METHODS:
            self.error(node, f"forbidden callback side effect: {node.func.attr}")
        self.generic_visit(node)


def verify_callback_boundary() -> list[str]:
    """Return static callback-boundary violations without importing its runtime code."""
    if not SOURCE_PATH.is_file():
        return [f"required source missing: {SOURCE_PATH.relative_to(REPOSITORY_ROOT)}"]
    visitor = CallbackBoundaryVisitor()
    visitor.visit(ast.parse(SOURCE_PATH.read_text(encoding="utf-8"), filename=str(SOURCE_PATH)))
    return visitor.errors


def main() -> int:
    errors = verify_callback_boundary()
    if errors:
        print("STEP06_CALLBACK_BOUNDARY_PRECHECK=FAIL")
        for error in errors:
            print(f"- {error}")
        return 1
    print("STEP06_CALLBACK_BOUNDARY_PRECHECK=PASS")
    print("checked_python_sources=1")
    return 0


if __name__ == "__main__":
    sys.exit(main())
