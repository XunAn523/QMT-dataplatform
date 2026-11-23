#!/usr/bin/env python3
"""Static QMT-free gate for the first realtime raw-fact implementation step."""

from __future__ import annotations

import ast
import sys
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SOURCE_PATHS = (
    REPOSITORY_ROOT / "scripts" / "verify" / "verify_raw_contract.py",
    REPOSITORY_ROOT / "scripts" / "verify" / "verify_step01_qmt_free.py",
    REPOSITORY_ROOT / "realtime" / "tests" / "contract" / "test_raw_contract.py",
    REPOSITORY_ROOT / "realtime" / "tests" / "contract" / "test_step01_qmt_free.py",
)
FORBIDDEN_IMPORT_ROOTS = frozenset(
    {
        "qmt",
        "xtquant",
        "xtdata",
        "socket",
        "websockets",
        "requests",
        "httpx",
        "urllib",
        "subprocess",
    }
)
FORBIDDEN_METHODS = frozenset(
    {
        "connect",
        "bind",
        "listen",
        "send",
        "sendall",
        "recv",
        "system",
        "popen",
        "write_bytes",
        "write_text",
        "unlink",
        "rmtree",
    }
)
WRITABLE_OPEN_MODES = frozenset({"w", "a", "x", "+"})


class QmtFreeVisitor(ast.NodeVisitor):
    def __init__(self, path: Path) -> None:
        self.path = path
        self.errors: list[str] = []

    def _error(self, node: ast.AST, message: str) -> None:
        self.errors.append(f"{self.path.relative_to(REPOSITORY_ROOT)}:{node.lineno}: {message}")

    def visit_Import(self, node: ast.Import) -> None:
        for alias in node.names:
            root = alias.name.split(".", maxsplit=1)[0].lower()
            if root in FORBIDDEN_IMPORT_ROOTS:
                self._error(node, f"forbidden import: {alias.name}")
        self.generic_visit(node)

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        root = (node.module or "").split(".", maxsplit=1)[0].lower()
        if root in FORBIDDEN_IMPORT_ROOTS:
            self._error(node, f"forbidden import: {node.module}")
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        if isinstance(node.func, ast.Attribute):
            if node.func.attr in FORBIDDEN_METHODS:
                self._error(node, f"forbidden side-effect method: {node.func.attr}")
            if node.func.attr == "open":
                mode = _literal_open_mode(node)
                if mode is None or any(flag in mode for flag in WRITABLE_OPEN_MODES):
                    self._error(node, "Path.open must use an explicit read-only mode")
        elif isinstance(node.func, ast.Name) and node.func.id == "open":
            mode = _literal_open_mode(node)
            if mode is None or any(flag in mode for flag in WRITABLE_OPEN_MODES):
                self._error(node, "open must use an explicit read-only mode")
        self.generic_visit(node)


def _literal_open_mode(node: ast.Call) -> str | None:
    if len(node.args) >= 1 and isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str):
        return node.args[0].value
    for keyword in node.keywords:
        if keyword.arg == "mode" and isinstance(keyword.value, ast.Constant) and isinstance(keyword.value.value, str):
            return keyword.value.value
    return None


def verify_step_one_sources() -> list[str]:
    errors: list[str] = []
    for path in SOURCE_PATHS:
        if not path.is_file():
            errors.append(f"required source missing: {path.relative_to(REPOSITORY_ROOT)}")
            continue
        visitor = QmtFreeVisitor(path)
        visitor.visit(ast.parse(path.read_text(encoding="utf-8"), filename=str(path)))
        errors.extend(visitor.errors)
    return errors


def main() -> int:
    errors = verify_step_one_sources()
    if errors:
        print("STEP01_QMT_FREE_PRECHECK=FAIL")
        for error in errors:
            print(f"- {error}")
        return 1
    print("STEP01_QMT_FREE_PRECHECK=PASS")
    print(f"checked_python_sources={len(SOURCE_PATHS)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
