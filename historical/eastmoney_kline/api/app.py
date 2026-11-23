"""FastAPI entry point for historical K-line queries."""

from __future__ import annotations

import re
from collections.abc import AsyncIterator
from datetime import datetime
from typing import Literal, Protocol

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import StreamingResponse

from .clickhouse_reader import Adjustment, ClickHouseKlineReader, ClickHouseQueryError, Period

_SYMBOL_RE = re.compile(r"^[0-9]{6}\.(SH|SZ|BJ)$")


class KlineReader(Protocol):
    async def open_rows(
        self,
        *,
        source: Literal["eastmoney"],
        symbol: str,
        start: datetime,
        end: datetime,
        period: Period,
        adjustment: Adjustment,
    ) -> AsyncIterator[bytes]: ...


def create_app(reader: KlineReader | None = None) -> FastAPI:
    active_reader = reader or ClickHouseKlineReader.from_env()
    application = FastAPI(title="Data Platform Historical API", version="1.0.0")

    @application.get("/api/v1/historical/klines")
    async def historical_klines(
        source: Literal["eastmoney"],
        symbol: str = Query(pattern=r"^[0-9]{6}\.(SH|SZ|BJ)$"),
        start: datetime = Query(),
        end: datetime = Query(),
        period: Period = Query(),
        adjustment: Adjustment = Query(),
    ) -> StreamingResponse:
        if not _SYMBOL_RE.fullmatch(symbol):
            raise HTTPException(status_code=422, detail="invalid symbol")
        if start.tzinfo is None or end.tzinfo is None:
            raise HTTPException(status_code=422, detail="start and end must include timezone")
        if end <= start:
            raise HTTPException(status_code=422, detail="end must be after start")
        try:
            rows = await active_reader.open_rows(
                source=source,
                symbol=symbol,
                start=start,
                end=end,
                period=period,
                adjustment=adjustment,
            )
        except ClickHouseQueryError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc
        return StreamingResponse(rows, media_type="application/x-ndjson")

    return application


app = create_app()
