"""实时行情路由 — L1/L2 HTTP 查询 + WebSocket 推送。"""

import logging
import time
from fastapi import APIRouter, Query

from quant.api.quote_latest_hub import quote_latest_hub
from quant.shared.market_data import normalize_selected_quote

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/quote", tags=["quote"])


def _selected_batch(rd, symbols: list[str]) -> list[dict]:
    """Read bounded current selected state; ``rd`` remains for API compatibility."""

    now_ms = int(time.time() * 1_000)
    return [
        normalize_selected_quote(
            quote_latest_hub.selected(symbol),
            symbol,
            now_ms=now_ms,
        )
        for symbol in symbols
    ]


@router.get("/realtime")
def get_realtime_quote(symbol: str = Query(...)):
    """Canonical selected quote. HTTP 200 does not imply quote freshness."""
    return _selected_batch(None, [symbol.strip()])[0]


@router.get("/realtime/batch")
def get_realtime_batch(symbols: str = Query(..., description="comma separated")):
    """Canonical per-symbol selected quotes; missing symbols fail closed."""
    syms = list(dict.fromkeys(item.strip() for item in symbols.split(",") if item.strip()))
    data = _selected_batch(None, syms)
    return {"count": len(data), "data": data}


@router.get("/realtime/health")
def get_realtime_health(symbols: str = Query(..., description="comma separated")):
    """Per-symbol selected capability, separate from HTTP/process health."""
    syms = list(dict.fromkeys(item.strip() for item in symbols.split(",") if item.strip()))
    data = _selected_batch(None, syms)
    stale_symbols = [row["symbol"] for row in data if row.get("stale")]
    return {
        "server_ts": int(time.time() * 1_000),
        "process_ready": True,
        "ready_symbols": len(data) - len(stale_symbols),
        "degraded_symbols": stale_symbols,
        "data": [
            {
                "symbol": row["symbol"],
                "selected_source": row.get("selected_source"),
                "source_state": row.get("source_state"),
                "source_age_ms": row.get("source_age_ms"),
                "stale": row.get("stale"),
                "fallback_reason": row.get("fallback_reason"),
            }
            for row in data
        ],
    }


def _coerce_epoch_ms(value):
    if value in (None, ""):
        return None
    try:
        n = float(value)
        if n > 1e16:
            return int(n / 1_000_000)
        if n > 1e13:
            return int(n / 1_000)
        if n > 1e11:
            return int(n)
        if n > 1e9:
            return int(n * 1000)
    except (TypeError, ValueError):
        return None
    return None


def _extract_snapshot_ts_ms(orderbook: dict) -> int | None:
    for key in ("source_ts", "source_timestamp", "timestamp", "time", "datetime", "event_time"):
        ts = _coerce_epoch_ms(orderbook.get(key))
        if ts:
            return ts
    return None


@router.get("/l2/health")
def get_l2_health(symbols: str = Query(..., description="逗号分隔")):
    """L2 latest-frame IPC and current-state health check."""
    now_ms = int(time.time() * 1000)
    data = []
    for s in [item.strip() for item in symbols.split(",") if item.strip()]:
        event = quote_latest_hub.raw_l2(s)
        orderbook = event.get("payload") if isinstance(event, dict) else None
        snapshot_ts = _extract_snapshot_ts_ms(orderbook) if isinstance(orderbook, dict) else None
        data.append({
            "symbol": s,
            "has_orderbook": bool(orderbook),
            "snapshot_ts": snapshot_ts,
            "snapshot_age_ms": now_ms - snapshot_ts if snapshot_ts else None,
            "producer_epoch": event.get("producer_epoch") if isinstance(event, dict) else None,
            "native_callback_seq": event.get("native_callback_seq") if isinstance(event, dict) else None,
        })
    return {
        "server_ts": now_ms,
        "count": len(data),
        "transport": quote_latest_hub.health_snapshot(),
        "data": data,
    }


@router.get("/status")
def get_status(symbols: str = Query(...)):
    """Current selected-quote status from LatestFrame IPC."""
    syms = [s.strip() for s in symbols.split(",") if s.strip()]
    selected = _selected_batch(None, syms)
    return {"data": [
        {
            "symbol": row["symbol"],
            "name_cn": "",
            "status": "active" if not row.get("stale") else "no_fresh_quote",
            "selected_source": row.get("selected_source"),
            "source_state": row.get("source_state"),
            "stale": row.get("stale"),
        }
        for row in selected
    ]}


@router.get("/limits")
def get_limits(symbols: str = Query(...)):
    """涨跌停价格。"""
    syms = [s.strip() for s in symbols.split(",")]
    data = []
    for s in syms:
        q = quote_latest_hub.l1(s)
        if q:
            data.append({"symbol": s, "up_limit": q.get("up_limit"), "down_limit": q.get("down_limit")})
        else:
            data.append({"symbol": s, "error": "no data"})
    return {"data": data}


@router.get("/l2/trade")
def get_l2_trade(symbol: str = Query(...), count: int = Query(100, ge=1, le=500)):
    """L2逐笔成交只保存在cold，不在Linux热链路积累历史。"""
    return {"symbol": symbol, "count": 0, "data": [], "error": "cold_only"}


@router.get("/l2/order")
def get_l2_order(symbol: str = Query(...), count: int = Query(100, ge=1, le=500)):
    """L2逐笔委托只保存在cold，不在Linux热链路积累历史。"""
    return {"symbol": symbol, "count": 0, "data": [], "error": "cold_only"}
