"""Remote Windows inventory only: no xtdata import, connection or download."""
from __future__ import annotations

import argparse
import importlib.metadata
import importlib.util
import json
from pathlib import Path
import platform
import shutil
import socket
import sys


def resolve_data_directory(root: Path, config: dict) -> Path:
    value = config.get("data_dir")
    if value is None:
        return root / "datadir"
    if not isinstance(value, str) or not value.strip():
        raise ValueError("INVALID_DATA_DIRECTORY")
    path = Path(value)
    # Relative paths require a connection probe to establish terminal semantics.
    # Never silently resolve them against this Python process's working directory.
    if not path.is_absolute():
        raise ValueError("RELATIVE_DATA_DIRECTORY_REQUIRES_REVIEW")
    return path.resolve()


def build_report(expected_host: str, terminal: Path, work_root: Path) -> dict:
    actual_host = socket.gethostname()
    if platform.system() != "Windows":
        raise ValueError("WINDOWS_REQUIRED")
    if actual_host.casefold() != expected_host.casefold():
        raise ValueError("HOST_MISMATCH")
    root = terminal.resolve(strict=True)
    workspace = work_root.resolve(strict=True)
    if not root.is_dir() or not workspace.is_dir():
        raise ValueError("DIRECTORY_REQUIRED")
    config_path = root / "config" / "xtquantconfig.json"
    config = json.loads(config_path.read_text(encoding="utf-8-sig"))
    port = config.get("port")
    if isinstance(port, bool):
        raise ValueError("INVALID_PORT")
    port = int(port)
    if not 1 <= port <= 65535:
        raise ValueError("INVALID_PORT")
    data_dir = resolve_data_directory(root, config)
    packages = {}
    for name in ("xtquant", "pandas", "paramiko"):
        spec = importlib.util.find_spec(name)
        try:
            version = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            version = None
        packages[name] = {"discoverable": spec is not None, "version": version}
    checks = {
        "python_supported": sys.version_info >= (3, 11),
        "data_directory_exists": data_dir.is_dir(),
        "packages_discoverable": all(v["discoverable"] for v in packages.values()),
    }
    return {
        "status": "INVENTORY_READY" if all(checks.values()) else "INVENTORY_INCOMPLETE",
        "hostname": actual_host,
        "python": {"executable": sys.executable, "version": platform.python_version()},
        "terminal_root": str(root),
        "terminal_port": port,
        "configured_data_directory": str(data_dir),
        "work_root": str(workspace),
        "free_bytes": shutil.disk_usage(workspace).free,
        "packages": packages,
        "checks": checks,
        "terminal_connected": False,
        "market_data_downloaded": False,
        "limitations": [
            "Package discovery does not prove imports or binary compatibility.",
            "Terminal login, actual connected directory and history permissions not tested.",
            "SFTP authentication, write permissions and capacity sizing not tested.",
        ],
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected-host", required=True)
    parser.add_argument("--terminal", type=Path, required=True)
    parser.add_argument("--work-root", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        report = build_report(args.expected_host, args.terminal, args.work_root)
    except Exception as exc:
        # Config files can contain secrets: do not print raw config or exceptions.
        codes = {
            "WINDOWS_REQUIRED", "HOST_MISMATCH", "DIRECTORY_REQUIRED",
            "INVALID_PORT", "INVALID_DATA_DIRECTORY",
            "RELATIVE_DATA_DIRECTORY_REQUIRES_REVIEW",
        }
        report = {"status": "INVENTORY_FAILED", "error_type": type(exc).__name__,
                  "error_code": str(exc) if str(exc) in codes else "CHECK_PATHS_AND_CONFIG"}
    print(json.dumps(report, ensure_ascii=True, indent=2))
    return 0 if report["status"] == "INVENTORY_READY" else 1


if __name__ == "__main__":
    raise SystemExit(main())
