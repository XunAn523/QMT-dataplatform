"""Run one internal K-line API worker."""
from __future__ import annotations

import ipaddress
import logging
import os
from pathlib import Path

import uvicorn

from .clickhouse import ClickHouseConfig
from .service import create_app


def validate_host(value: str) -> str:
    address = ipaddress.IPv4Address(value)
    allowed = ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "127.0.0.0/8")
    if not any(address in ipaddress.IPv4Network(network) for network in allowed):
        raise ValueError("QMT_KLINE_API_HOST must be an explicit private IPv4 or loopback address")
    return str(address)


def _password(environ: dict[str, str]) -> str:
    if environ.get("CLICKHOUSE_PASSWORD"):
        return environ["CLICKHOUSE_PASSWORD"]
    directory = environ.get("CREDENTIALS_DIRECTORY")
    if directory:
        path = Path(directory) / "clickhouse_password"
        if path.is_file():
            return path.read_text(encoding="utf-8").rstrip("\r\n")
    raise ValueError("ClickHouse password credential is required")


def config_from_environment(environ: dict[str, str]) -> ClickHouseConfig:
    required = ("CLICKHOUSE_URL", "CLICKHOUSE_DATABASE", "CLICKHOUSE_USER")
    missing = [name for name in required if not environ.get(name)]
    if missing:
        raise ValueError("missing required environment variables: " + ", ".join(missing))
    return ClickHouseConfig(environ["CLICKHOUSE_URL"], environ["CLICKHOUSE_DATABASE"],
                            environ["CLICKHOUSE_USER"], _password(environ))


def configure_logging() -> None:
    logging.basicConfig(level=logging.INFO)
    # httpx logs the complete ClickHouse URL at INFO, including typed query
    # parameters such as requested symbol and date range. Keep API logs at the
    # route/status boundary instead.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)


def main() -> None:
    host = validate_host(os.environ.get("QMT_KLINE_API_HOST", "127.0.0.1"))
    port = int(os.environ.get("QMT_KLINE_API_PORT", "8087"))
    if not 1 <= port <= 65535:
        raise ValueError("invalid QMT_KLINE_API_PORT")
    configure_logging()
    uvicorn.run(create_app(config_from_environment(dict(os.environ))), host=host, port=port,
                workers=1, access_log=False, proxy_headers=False)


if __name__ == "__main__":
    main()
