#!/usr/bin/env python3
"""Static QMT-free and no-root-scan gate for the second realtime implementation step."""

from __future__ import annotations

import ast
import sys
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
BUILD_SOURCE = REPOSITORY_ROOT / "scripts" / "replay" / "build_raw_replay_manifest.py"
SOURCE_PATHS = (
    REPOSITORY_ROOT / "realtime" / "poller_owner" / "replay_callback_adapter.py",
    BUILD_SOURCE,
    REPOSITORY_ROOT / "scripts" / "replay" / "validate_raw_replay_manifest.py",
    REPOSITORY_ROOT / "scripts" / "verify" / "verify_step02_qmt_free.py",
    REPOSITORY_ROOT / "realtime" / "tests" / "contract" / "test_subscription_parity_manifest.py",
    REPOSITORY_ROOT / "realtime" / "tests" / "contract" / "test_replay_callback_adapter.py",
    REPOSITORY_ROOT / "realtime" / "tests" / "contract" / "test_step02_qmt_free.py",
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
        "os",
        "shutil",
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
        "glob",
        "rglob",
        "iterdir",
        "sleep",
    }
)
WRITABLE_OPEN_FLAGS = frozenset({"w", "a", "+"})


def literal_open_mode(node: ast.Call) -> str | None:
    if node.args and isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str):
        return node.args[0].value
    for keyword in node.keywords:
        if keyword.arg == "mode" and isinstance(keyword.value, ast.Constant) and isinstance(keyword.value.value, str):
            return keyword.value.value
    return None


class StepTwoQmtFreeVisitor(ast.NodeVisitor):
    def __init__(self, path: Path) -> None:
        self.path = path
        self.errors: list[str] = []

    def error(self, node: ast.AST, message: str) -> None:
        self.errors.append(f"{self.path.relative_to(REPOSITORY_ROOT)}:{node.lineno}: {message}")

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
        if isinstance(node.func, ast.Attribute):
            if node.func.attr in FORBIDDEN_METHODS:
                self.error(node, f"forbidden side-effect method: {node.func.attr}")
            if node.func.attr == "open":
                mode = literal_open_mode(node)
                is_manifest_create = self.path == BUILD_SOURCE and mode == "x"
                if mode is None or (any(flag in mode for flag in WRITABLE_OPEN_FLAGS) and not is_manifest_create):
                    self.error(node, "Path.open must be read-only except builder-exclusive create mode")
        elif isinstance(node.func, ast.Name) and node.func.id == "open":
            mode = literal_open_mode(node)
            if mode is None or any(flag in mode for flag in WRITABLE_OPEN_FLAGS) or mode == "x":
                self.error(node, "open must use explicit read-only mode")
        self.generic_visit(node)


def verify_step_two_sources() -> list[str]:
    errors: list[str] = []
    for path in SOURCE_PATHS:
        if not path.is_file():
            errors.append(f"required source missing: {path.relative_to(REPOSITORY_ROOT)}")
            continue
        visitor = StepTwoQmtFreeVisitor(path)
        visitor.visit(ast.parse(path.read_text(encoding="utf-8"), filename=str(path)))
        errors.extend(visitor.errors)
    return errors


def main() -> int:
    errors = verify_step_two_sources()
    if errors:
        print("STEP02_QMT_FREE_PRECHECK=FAIL")
        for error in errors:
            print(f"- {error}")
        return 1
    print("STEP02_QMT_FREE_PRECHECK=PASS")
    print(f"checked_python_sources={len(SOURCE_PATHS)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
