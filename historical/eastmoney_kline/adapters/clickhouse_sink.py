"""Restricted ClickHouse HTTP writer for standard K-line rows."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Mapping, Sequence
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

import httpx

from historical.eastmoney_kline.domain.kline_write_contract import INSERT_COLUMNS, qualified_table_name, validate_write_row

_SHANGHAI = ZoneInfo("Asia/Shanghai")


class ClickHouseWriteError(RuntimeError):
    """The ClickHouse HTTP endpoint rejected or failed a fixed operation."""


@dataclass(frozen=True)
class InsertResult:
    table: str
    row_count: int


class ClickHouseHttpSink:
    """Write validated rows without exposing arbitrary SQL or table names."""

    def __init__(
        self,
        base_url: str,
        *,
        username: str = "default",
        password: str = "",
        timeout_seconds: float = 30.0,
        client: httpx.Client | None = None,
    ) -> None:
        parsed = urlsplit(base_url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("base_url must be an http(s) URL")
        if parsed.query or parsed.fragment:
            raise ValueError("base_url must not contain a query or fragment")

        self._base_url = base_url.rstrip("/") + "/"
        self._owns_client = client is None
        self._client = client or httpx.Client(
            auth=(username, password),
            timeout=timeout_seconds,
        )

    def insert_rows(self, rows: Sequence[Mapping[str, object]]) -> InsertResult:
        if not rows:
            raise ValueError("rows must not be empty")

        tables = {validate_write_row(row) for row in rows}
        if len(tables) != 1:
            raise ValueError("one insert batch must target exactly one physical table")
        table = tables.pop()
        columns = ", ".join(INSERT_COLUMNS)
        query = f"INSERT INTO {table} ({columns}) FORMAT JSONEachRow"
        body = "\n".join(_serialize_row(row) for row in rows) + "\n"

        self._post(query=query, content=body.encode("utf-8"), content_type="application/x-ndjson")
        return InsertResult(table=table, row_count=len(rows))

    def current_row_count(
        self,
        *,
        period: str,
        adjustment: str,
        symbol: str,
        trade_date: date,
    ) -> int:
        table = qualified_table_name(period, adjustment) + "_current"
        query = (
            f"SELECT count() FROM {table} "
            "WHERE symbol = {symbol:String} AND trade_date = {trade_date:Date} "
            "FORMAT TabSeparatedRaw"
        )
        response = self._post(
            query=query,
            params={"param_symbol": symbol, "param_trade_date": trade_date.isoformat()},
        )
        try:
            return int(response.text.strip())
        except ValueError as exc:
            raise ClickHouseWriteError("ClickHouse returned a non-integer row count") from exc

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> ClickHouseHttpSink:
        return self

    def __exit__(self, *_exc_info: object) -> None:
        self.close()

    def _post(
        self,
        *,
        query: str,
        params: Mapping[str, str] | None = None,
        content: bytes | None = None,
        content_type: str | None = None,
    ) -> httpx.Response:
        request_params = {"query": query, **(params or {})}
        headers = {"Content-Type": content_type} if content_type else None
        try:
            response = self._client.post(
                self._base_url,
                params=request_params,
                content=content,
                headers=headers,
            )
        except httpx.TransportError as exc:
            raise ClickHouseWriteError(f"ClickHouse transport failed: {exc}") from exc
        if response.status_code != 200:
            detail = response.text.strip().replace("\n", " ")[:300]
            raise ClickHouseWriteError(
                f"ClickHouse returned HTTP {response.status_code}: {detail or '<empty response>'}"
            )
        return response


def _serialize_row(row: Mapping[str, object]) -> str:
    payload = {name: _json_value(name, row[name]) for name in INSERT_COLUMNS}
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


def _json_value(name: str, value: object) -> object:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        zone = _SHANGHAI if name == "bar_start" else timezone.utc
        localized = value.astimezone(zone).replace(tzinfo=None)
        return localized.isoformat(sep=" ", timespec="milliseconds")
    if isinstance(value, date):
        return value.isoformat()
    return value
