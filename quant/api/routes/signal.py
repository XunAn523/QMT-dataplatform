"""信号 API 端点。

GET /api/v1/signal/list      — 信号名称列表
GET /api/v1/signal/values    — 信号值查询
"""

from datetime import date
from typing import Optional

from fastapi import APIRouter, Query
import polars as pl

from quant.api.deps import get_client

router = APIRouter(prefix="/api/v1/signal", tags=["signal"])


@router.get("/list")
def list_signals():
    """信号名称列表。

    GET /api/v1/signal/list

    返回: [{signal_name, count, first_date, last_date}]
    """
    client = get_client()
    try:
        df = client.get_signals()
        if df.is_empty():
            return {"status": "ok", "data": [], "count": 0}

        groups = df.group_by("signal_name").agg([
            pl.col("date").min().alias("first_date"),
            pl.col("date").max().alias("last_date"),
            pl.len().alias("count"),
        ]).sort("signal_name")

        return {
            "status": "ok",
            "data": [{"signal_name": r["signal_name"],
                       "count": r["count"],
                       "first_date": str(r["first_date"]),
                       "last_date": str(r["last_date"])} for r in groups.to_dicts()],
            "count": len(groups),
        }
    except Exception as e:
        return {"status": "error", "message": str(e)}


@router.get("/values")
def get_signal_values(
    signal_name: str = Query(..., description="策略名称"),
    start: Optional[str] = Query(None, description="起始日期 YYYY-MM-DD"),
    end: Optional[str] = Query(None, description="结束日期 YYYY-MM-DD"),
    symbols: Optional[str] = Query(None, description="逗号分隔的股票代码"),
):
    """信号值查询。

    GET /api/v1/signal/values?signal_name=沪深300多因子&start=2026-06-01&end=2026-06-05

    返回: [{date, symbol, signal_name, signal_value, weight, direction}]
    """
    client = get_client()
    start_date = date.fromisoformat(start) if start else None
    end_date = date.fromisoformat(end) if end else None
    syms = [s.strip() for s in symbols.split(",")] if symbols else None

    try:
        df = client.get_signals(
            signal_name=signal_name.strip(),
            start_date=start_date,
            end_date=end_date,
            symbols=syms,
        )
        if df.is_empty():
            return {"status": "ok", "data": [], "count": 0}

        records = df.to_dicts()
        return {"status": "ok", "data": records, "count": len(records)}
    except Exception as e:
        return {"status": "error", "message": str(e)}
