"""Small read-only ClickHouse HTTP client for the K-line API."""
from __future__ import annotations

import json
import re
from dataclasses import dataclass
from decimal import Decimal
from typing import Mapping
from urllib.parse import urlsplit

import httpx


class ClickHouseError(RuntimeError):
    pass


@dataclass(frozen=True)
class ClickHouseConfig:
    url: str
    database: str
    username: str
    password: str
    connect_timeout: float = 3.0
    read_timeout: float = 8.0

    def __post_init__(self) -> None:
        endpoint = urlsplit(self.url)
        if (endpoint.scheme not in {"http", "https"} or not endpoint.hostname
                or endpoint.username is not None or endpoint.password is not None
                or endpoint.query or endpoint.fragment or endpoint.path not in {"", "/"}):
            raise ValueError("CLICKHOUSE_URL must be an HTTP(S) origin without credentials")
        if endpoint.scheme == "http" and endpoint.hostname not in {"127.0.0.1", "localhost", "::1"}:
            raise ValueError("plain HTTP ClickHouse must use a loopback address")
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", self.database):
            raise ValueError("CLICKHOUSE_DATABASE is not a safe identifier")

    @property
    def endpoint(self) -> str:
        return self.url.rstrip("/") + "/"


def _parameter(value: object) -> str:
    if isinstance(value, list):
        if not all(isinstance(item, str) for item in value):
            raise TypeError("array parameters must contain strings")
        return "[{}]".format(",".join(
            "'{}'".format(item.replace("\\", "\\\\").replace("'", "\\'"))
            for item in value
        ))
    return str(value)


class ClickHouseClient:
    """Every request is forced into ClickHouse readonly mode."""

    def __init__(self, config: ClickHouseConfig, client: httpx.Client | None = None):
        self.config = config
        self._owns_client = client is None
        self.client = client or httpx.Client(
            auth=(config.username, config.password),
            timeout=httpx.Timeout(config.read_timeout, connect=config.connect_timeout),
        )

    def query(self, statement: str, params: Mapping[str, object]) -> list[dict[str, object]]:
        request_params = {
            "query": statement,
            "readonly": "1",
            "max_execution_time": str(int(self.config.read_timeout)),
            "max_result_rows": "1002",
            "result_overflow_mode": "throw",
            **{"param_" + name: _parameter(value) for name, value in params.items()},
        }
        try:
            response = self.client.post(self.config.endpoint, params=request_params)
        except httpx.TransportError as exc:
            raise ClickHouseError("ClickHouse transport failed") from exc
        if response.status_code != 200:
            raise ClickHouseError("ClickHouse query failed")
        try:
            return [
                json.loads(line, parse_float=Decimal)
                for line in response.text.splitlines() if line
            ]
        except (TypeError, ValueError) as exc:
            raise ClickHouseError("ClickHouse returned invalid JSONEachRow") from exc

    def close(self) -> None:
        if self._owns_client:
            self.client.close()
