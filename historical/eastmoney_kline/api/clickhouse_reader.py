"""Fixed, parameterized ClickHouse reader for historical K-lines."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from datetime import datetime
from typing import Literal
from zoneinfo import ZoneInfo

import httpx

from historical.eastmoney_kline.domain.kline_write_contract import INSERT_COLUMNS, qualified_table_name

Period = Literal["1m", "5m", "15m", "30m", "60m", "1d", "1w", "1M"]
Adjustment = Literal["none", "qfq", "hfq"]
_SHANGHAI = ZoneInfo("Asia/Shanghai")


class ClickHouseQueryError(RuntimeError):
    """A fixed ClickHouse query could not be opened."""


class ClickHouseKlineReader:
    def __init__(
        self,
        base_url: str,
        *,
        username: str,
        password: str,
        timeout_seconds: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        parsed = httpx.URL(base_url)
        if parsed.scheme not in {"http", "https"} or not parsed.host:
            raise ValueError("ClickHouse URL must be http(s)")
        self._base_url = base_url.rstrip("/") + "/"
        self._username = username
        self._password = password
        self._timeout = timeout_seconds
        self._transport = transport

    @classmethod
    def from_env(cls) -> ClickHouseKlineReader:
        return cls(
            os.getenv("DATA_PLATFORM_CLICKHOUSE_URL", "http://127.0.0.1:18123"),
            username=os.getenv("DATA_PLATFORM_CLICKHOUSE_USER", "default"),
            password=os.getenv("DATA_PLATFORM_CLICKHOUSE_PASSWORD", ""),
        )

    async def open_rows(
        self,
        *,
        source: Literal["eastmoney"],
        symbol: str,
        start: datetime,
        end: datetime,
        period: Period,
        adjustment: Adjustment,
    ) -> AsyncIterator[bytes]:
        table = qualified_table_name(period, adjustment) + "_current"
        columns = ", ".join(INSERT_COLUMNS)
        query = (
            f"SELECT {columns} FROM {table} "
            "WHERE source = {source:String} "
            "AND symbol = {symbol:String} "
            "AND bar_start >= {start:DateTime64(3, 'Asia/Shanghai')} "
            "AND bar_start < {end:DateTime64(3, 'Asia/Shanghai')} "
            "ORDER BY bar_start FORMAT JSONEachRow"
        )
        params = {
            "query": query,
            "param_source": source,
            "param_symbol": symbol,
            "param_start": _clickhouse_datetime(start),
            "param_end": _clickhouse_datetime(end),
        }
        client = httpx.AsyncClient(
            auth=(self._username, self._password),
            timeout=self._timeout,
            transport=self._transport,
        )
        request = client.build_request("POST", self._base_url, params=params)
        try:
            response = await client.send(request, stream=True)
        except httpx.TransportError as exc:
            await client.aclose()
            raise ClickHouseQueryError(f"ClickHouse transport failed: {exc}") from exc
        if response.status_code != 200:
            detail = (await response.aread()).decode("utf-8", errors="replace").strip()[:300]
            await response.aclose()
            await client.aclose()
            raise ClickHouseQueryError(
                f"ClickHouse returned HTTP {response.status_code}: {detail or '<empty response>'}"
            )

        async def chunks() -> AsyncIterator[bytes]:
            try:
                async for chunk in response.aiter_bytes():
                    yield chunk
            finally:
                await response.aclose()
                await client.aclose()

        return chunks()


def _clickhouse_datetime(value: datetime) -> str:
    local = value.astimezone(_SHANGHAI)
    return local.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
