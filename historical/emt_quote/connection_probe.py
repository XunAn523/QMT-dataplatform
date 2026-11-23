"""One-shot, read-only EMT Quote connection probe for Python 3.10."""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from .config import QuoteConnectionSettings


def load_dotenv(path: Path) -> None:
    """Load simple KEY=VALUE entries without printing their values."""

    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if "=" not in stripped:
            raise ValueError(f"invalid .env entry in {path.name}")
        name, value = stripped.split("=", 1)
        if name and name not in os.environ:
            os.environ[name] = value


def run_probe(settings: QuoteConnectionSettings) -> str:
    """Create one Quote session, report its SDK version, then log out."""

    try:
        from vnemtquote import EMTQuoteApi
    except ImportError as exc:
        raise RuntimeError("vnemtquote is unavailable; use historical/emt_quote/.venv Python 3.10") from exc

    class ProbeApi(EMTQuoteApi):
        def onDisconnected(self, _reason):  # noqa: N802 - SDK callback name
            pass

    api = ProbeApi()
    log_dir = Path(sys.prefix) / "emt_quote_logs"
    log_dir.mkdir(exist_ok=True)
    api.createPythonQuoteApi(settings.client_id, str(log_dir), 1, 0)
    api.setHeartBeatInterval(5)
    version = str(api.getApiVersion())
    login_result = api.login(
        settings.host,
        settings.port,
        settings.username,
        settings.password,
        1,
        "127.0.0.1",
    )
    if login_result != 0:
        raise RuntimeError(f"EMT Quote login failed with code {login_result}")
    try:
        return version
    finally:
        api.logout()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run one read-only EMT Quote login probe.")
    parser.add_argument("--env-file", type=Path, default=Path(__file__).with_name(".env"))
    args = parser.parse_args(argv)
    try:
        load_dotenv(args.env_file)
        version = run_probe(QuoteConnectionSettings.from_env())
    except (RuntimeError, ValueError) as exc:
        print(f"EMT Quote probe refused: {exc}")
        return 2
    print(f"EMT Quote probe connected; SDK version: {version}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
