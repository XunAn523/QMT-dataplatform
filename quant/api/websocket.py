"""WebSocket 实时数据推送。"""

import asyncio
import json
import logging
import os
import time
from urllib.parse import parse_qs

from fastapi import WebSocket, WebSocketDisconnect

from quant.api.deps import get_client, get_redis
from quant.api.quote_latest_hub import quote_latest_hub
from quant.api.qmt_l2_event_hub import (
    L2EventSubscriptionOverflow,
    qmt_l2_event_hub,
)
from quant.api.watchdog import data_api_health
from quant.shared.market_data import normalize_selected_quote
from quant.shared.market_data.quote_selection import coerce_epoch_ms

logger = logging.getLogger(__name__)


async def ws_dashboard(websocket: WebSocket):
    """K线快照推送（每 5 秒）。"""
    await websocket.accept()
    client = get_client()
    symbols = ["000001.SZ", "000300.SH"]
    try:
        while True:
            bars = {}
            for s in symbols:
                bar = client.get_latest_bar(s, "1d")
                if bar:
                    bars[s] = bar
            await websocket.send_text(json.dumps(bars, default=str))
            await asyncio.sleep(5)
    except WebSocketDisconnect:
        pass
    finally:
        client.close()


def _now_ms() -> int:
    return int(time.time() * 1000)


def _snapshot_message(data: dict, *, partial: bool = False) -> dict:
    return {
        "type": "quote_snapshot",
        "partial": partial,
        "server_ts": _now_ms(),
        "data": data,
    }


def _observe_selected_quote(quote: dict) -> None:
    data_api_health.observe_quote(
        symbol=quote.get("symbol"),
        selected_source=quote.get("selected_source"),
        source_state=quote.get("source_state"),
        source_ts_ms=quote.get("source_ts_ms"),
        delivery_ts_ms=_now_ms(),
        stale=bool(quote.get("stale")),
    )














_STRICT_L2_SOURCE_POLICY = "l2_strict"


def _strict_l2_stale_after_ms() -> int:
    try:
        configured = int(os.getenv("QMT_WS_STRICT_L2_STALE_AFTER_MS", "6000"))
    except (TypeError, ValueError):
        configured = 6_000
    return max(1_000, configured)


def _strict_l2_level_count(payload: dict) -> int:
    lengths = []
    for key in ("bidPrice", "askPrice", "bid_price", "ask_price", "bids", "asks"):
        levels = payload.get(key)
        if isinstance(levels, (list, tuple)):
            lengths.append(len(levels))
    return min(10, max(lengths, default=0))


def _strict_l2_levels(payload: dict, side: str) -> list[dict]:
    normalized = payload.get(f"{side}s")
    if isinstance(normalized, (list, tuple)):
        return [dict(row) for row in normalized[:10] if isinstance(row, dict)]
    prices = payload.get(f"{side}Price", payload.get(f"{side}_price", []))
    volumes = payload.get(f"{side}Vol", payload.get(f"{side}_vol", []))
    if not isinstance(prices, (list, tuple)) or not isinstance(volumes, (list, tuple)):
        return []
    levels = []
    for price, volume in zip(prices[:10], volumes[:10]):
        try:
            price_value = float(price)
            volume_value = float(volume)
        except (TypeError, ValueError):
            continue
        if price_value > 0 and volume_value >= 0:
            levels.append({"price": price_value, "volume": volume_value})
    return levels


def _strict_l2_entry(
    symbol: str,
    payload: dict | None,
    *,
    event: dict | None = None,
    unavailable_reason: str = "l2_missing",
    now_ms: int | None = None,
) -> dict:
    """Build a raw L2-only entry without consulting any L1 source."""
    level_count = (
        _strict_l2_level_count(payload) if isinstance(payload, dict) else 0
    )
    if not isinstance(payload, dict) or level_count <= 0:
        reason = unavailable_reason if payload is None else "l2_invalid"
        return {
            "symbol": symbol,
            "event_type": "orderbook",
            "source_policy": _STRICT_L2_SOURCE_POLICY,
            "selected_source": "NONE",
            "source_state": "L2_UNAVAILABLE",
            "l2_status": "L2_UNAVAILABLE",
            "level_count": 0,
            "source": "",
            "source_ts": None,
            "source_ts_ms": None,
            "source_age_ms": None,
            "last_price": None,
            "bids": [],
            "asks": [],
            "orderbook": None,
            "error": reason,
        }

    event = event or {}
    source_ts = event.get("source_ts")
    if source_ts in (None, ""):
        for key in (
            "source_ts_ms",
            "source_ts",
            "source_timestamp",
            "timestamp",
            "time",
            "datetime",
            "event_time",
        ):
            source_ts = payload.get(key)
            if source_ts not in (None, ""):
                break
    source_ts_ms = coerce_epoch_ms(source_ts)
    current_ms = int(now_ms or _now_ms())
    source_age_ms = (
        max(0, current_ms - source_ts_ms) if source_ts_ms is not None else None
    )
    if source_ts_ms is None or source_age_ms > _strict_l2_stale_after_ms():
        return {
            "symbol": symbol,
            "event_type": "orderbook",
            "source_policy": _STRICT_L2_SOURCE_POLICY,
            "selected_source": "NONE",
            "source_state": "L2_UNAVAILABLE",
            "l2_status": "L2_UNAVAILABLE",
            "level_count": 0,
            "source": str(event.get("source") or "qmt_l2_snapshot"),
            "source_ts": source_ts,
            "source_ts_ms": source_ts_ms,
            "source_age_ms": source_age_ms,
            "last_price": None,
            "bids": [],
            "asks": [],
            "orderbook": None,
            "error": "l2_stale" if source_ts_ms is not None else "l2_invalid",
        }
    try:
        last_price = float(payload.get("lastPrice", payload.get("last_price")))
    except (TypeError, ValueError):
        last_price = None
    return {
        "symbol": symbol,
        "event_type": "orderbook",
        "source_policy": _STRICT_L2_SOURCE_POLICY,
        "selected_source": "L2",
        "source_state": "L2_DIRECT",
        "l2_status": "AVAILABLE",
        "level_count": level_count,
        "source": str(event.get("source") or "qmt_l2_snapshot"),
        "source_ts": source_ts,
        "source_ts_ms": source_ts_ms,
        "source_age_ms": source_age_ms,
        "last_price": last_price if last_price and last_price > 0 else None,
        "bids": _strict_l2_levels(payload, "bid"),
        "asks": _strict_l2_levels(payload, "ask"),
        "orderbook": payload,
        "error": None,
    }
























def _quote_redis_command_timeout_seconds() -> float:
    try:
        configured = float(os.getenv("QUOTE_REDIS_COMMAND_TIMEOUT_SECONDS", "0.5"))
    except (TypeError, ValueError):
        configured = 0.5
    return max(0.1, configured)






































def _requested_quote_symbols(websocket: WebSocket) -> list[str]:
    qs = websocket.url.query if hasattr(websocket.url, "query") else ""
    params = parse_qs(qs) if qs else {}
    symbols = params.get("symbols", ["000001.SZ,688981.SH"])[0]
    return list(dict.fromkeys(item.strip() for item in symbols.split(",") if item.strip()))


async def _send_quote_message(websocket: WebSocket, message: dict) -> None:
    try:
        timeout = max(0.1, float(os.getenv("M1_WS_SEND_TIMEOUT_SECONDS", "2")))
    except (TypeError, ValueError):
        timeout = 2.0
    await asyncio.wait_for(
        websocket.send_text(json.dumps(message, ensure_ascii=False, default=str)),
        timeout=timeout,
    )






_POLLER_L2_WS_CONTRACT = "qmt_l2_ws.v1"


def _poller_l2_common(event: dict) -> dict:
    return {
        "contract_version": _POLLER_L2_WS_CONTRACT,
        "period": event.get("period"),
        "source": "qmt_l2_subscribe",
        "symbol": event.get("symbol"),
        "producer_epoch": event.get("producer_epoch"),
        "native_callback_seq": event.get("native_callback_seq"),
        "period_callback_seq": event.get("period_callback_seq"),
        "symbol_period_seq": event.get("symbol_period_seq"),
        "callback_id": event.get("callback_id"),
        "event_id": event.get("event_id"),
        "qmt_callback_received_ts_ns": event.get("qmt_callback_received_ts_ns"),
        "source_ts_first_ms": event.get("source_ts_first_ms"),
        "source_ts_last_ms": event.get("source_ts_last_ms"),
        "record_count": event.get("record_count"),
        "server_received_ts_ns": event.get("server_received_ts_ns"),
    }


def _poller_l2_quote_entry(symbol: str, event: dict | None) -> dict:
    records = event.get("records") if isinstance(event, dict) else None
    payload = records[-1] if isinstance(records, list) and records else None
    source_event = dict(event or {})
    source_event["source_ts"] = source_event.get("source_ts_last_ms")
    source_ts_ms = coerce_epoch_ms(source_event.get("source_ts"))
    entry = _strict_l2_entry(
        symbol,
        payload if isinstance(payload, dict) else None,
        event=source_event,
        unavailable_reason="poller_l2quote_missing",
        # This endpoint is the raw Poller contract.  A quote that arrived from
        # QMT remains the latest complete L2 bootstrap outside trading hours;
        # expose its actual age/stale flag instead of erasing its ten levels.
        now_ms=source_ts_ms,
    )
    if entry.get("selected_source") == "L2" and source_ts_ms is not None:
        source_age_ms = max(0, _now_ms() - source_ts_ms)
        entry["source_age_ms"] = source_age_ms
        entry["stale"] = source_age_ms > _strict_l2_stale_after_ms()
    if isinstance(event, dict):
        entry.update(_poller_l2_common(event))
        entry["records"] = records
    return entry


def _poller_l2_quote_message(
    data: dict[str, dict],
    *,
    event: dict | None = None,
    partial: bool,
) -> dict:
    message = {
        "contract_version": _POLLER_L2_WS_CONTRACT,
        "type": "l2_snapshot",
        "period": "l2quote",
        "source": "qmt_l2_subscribe",
        "strict_l2": True,
        "partial": partial,
        "server_ts": _now_ms(),
        "server_send_ts_ns": time.time_ns(),
        "data": data,
    }
    if event is not None:
        message.update(_poller_l2_common(event))
    message.update(data)
    return message


def _poller_l2_batch_message(event: dict) -> dict:
    period = str(event.get("period") or "")
    message = {
        **_poller_l2_common(event),
        "type": (
            "l2_order_batch" if period == "l2order" else "l2_transaction_batch"
        ),
        "records": list(event.get("records") or []),
        "server_ts": _now_ms(),
        "server_send_ts_ns": time.time_ns(),
    }
    return message


async def _ws_poller_l2_period(
    websocket: WebSocket,
    *,
    period: str,
    bootstrap_quote: bool,
) -> None:
    await websocket.accept()
    data_api_health.quote_connected()
    symbols = _requested_quote_symbols(websocket)
    subscription = qmt_l2_event_hub.subscribe(symbols, period)
    degraded = False
    quote_cursors: dict[str, tuple[str, int]] = {}
    try:
        if bootstrap_quote:
            initial_events = {
                symbol: qmt_l2_event_hub.latest_quote(symbol)
                for symbol in symbols
            }
            initial = {
                symbol: _poller_l2_quote_entry(
                    symbol,
                    initial_events[symbol],
                )
                for symbol in symbols
            }
            for symbol, event in initial_events.items():
                if isinstance(event, dict):
                    quote_cursors[symbol] = (
                        str(event.get("producer_epoch") or ""),
                        int(event.get("symbol_period_seq") or 0),
                    )
            await _send_quote_message(
                websocket,
                _poller_l2_quote_message(initial, partial=False),
            )
        else:
            await _send_quote_message(
                websocket,
                {
                    "contract_version": _POLLER_L2_WS_CONTRACT,
                    "type": "subscribed",
                    "period": period,
                    "source": "qmt_l2_subscribe",
                    "symbols": symbols,
                    "history_replay": False,
                    "server_ts": _now_ms(),
                    "server_ts_ns": time.time_ns(),
                },
            )
        while True:
            try:
                event = await asyncio.wait_for(subscription.get(), timeout=2.0)
            except asyncio.TimeoutError:
                await _send_quote_message(
                    websocket,
                    {
                        "contract_version": _POLLER_L2_WS_CONTRACT,
                        "type": "heartbeat",
                        "period": period,
                        "source": "qmt_l2_subscribe",
                        "server_ts": _now_ms(),
                        "server_ts_ns": time.time_ns(),
                    },
                )
                continue
            except L2EventSubscriptionOverflow as exc:
                degraded = True
                await _send_quote_message(
                    websocket,
                    {
                        "contract_version": _POLLER_L2_WS_CONTRACT,
                        "type": "transport_degraded",
                        "period": period,
                        "reason": "slow_consumer_overflow",
                        "detail": str(exc),
                        "server_ts_ns": time.time_ns(),
                    },
                )
                close = getattr(websocket, "close", None)
                if callable(close):
                    await close(code=1013, reason="slow QMT L2 consumer")
                return
            if period == "l2quote":
                symbol = str(event.get("symbol") or "")
                cursor = (
                    str(event.get("producer_epoch") or ""),
                    int(event.get("symbol_period_seq") or 0),
                )
                previous = quote_cursors.get(symbol)
                if (
                    previous is not None
                    and cursor[0] == previous[0]
                    and cursor[1] <= previous[1]
                ):
                    continue
                quote_cursors[symbol] = cursor
                entry = _poller_l2_quote_entry(symbol, event)
                await _send_quote_message(
                    websocket,
                    _poller_l2_quote_message(
                        {symbol: entry},
                        event=event,
                        partial=True,
                    ),
                )
            else:
                await _send_quote_message(
                    websocket,
                    _poller_l2_batch_message(event),
                )
    except (WebSocketDisconnect, asyncio.TimeoutError):
        pass
    except Exception:
        degraded = True
        logger.warning("Poller %s WebSocket failed", period, exc_info=True)
    finally:
        qmt_l2_event_hub.unsubscribe(subscription)
        data_api_health.quote_disconnected(degraded=degraded)


async def ws_poller_l2_quote(websocket: WebSocket):
    await _ws_poller_l2_period(
        websocket,
        period="l2quote",
        bootstrap_quote=True,
    )


async def ws_poller_l2_order(websocket: WebSocket):
    await _ws_poller_l2_period(
        websocket,
        period="l2order",
        bootstrap_quote=False,
    )


async def ws_poller_l2_transaction(websocket: WebSocket):
    await _ws_poller_l2_period(
        websocket,
        period="l2transaction",
        bootstrap_quote=False,
    )


async def _ws_quote_selected(websocket: WebSocket):
    """Push current canonical selected frames from the in-process latest hub."""

    await websocket.accept()
    data_api_health.quote_connected()
    symbols = _requested_quote_symbols(websocket)
    subscription = quote_latest_hub.subscribe(symbols, "selected")
    try:
        now_ms = _now_ms()
        initial = {
            symbol: normalize_selected_quote(
                quote_latest_hub.selected(symbol),
                symbol,
                now_ms=now_ms,
            )
            for symbol in symbols
        }
        for quote in initial.values():
            _observe_selected_quote(quote)
        await _send_quote_message(websocket, _snapshot_message(initial))
        while True:
            try:
                symbol, selected = await asyncio.wait_for(subscription.get(), timeout=2.0)
            except asyncio.TimeoutError:
                await _send_quote_message(
                    websocket,
                    {"type": "heartbeat", "server_ts": _now_ms()},
                )
                continue
            quote = normalize_selected_quote(selected, symbol, now_ms=_now_ms())
            _observe_selected_quote(quote)
            await _send_quote_message(
                websocket,
                _snapshot_message({symbol: quote}, partial=True),
            )
    except (WebSocketDisconnect, asyncio.TimeoutError):
        pass
    except Exception:
        logger.warning("selected latest-frame WebSocket failed closed", exc_info=True)
    finally:
        quote_latest_hub.unsubscribe(subscription)
        data_api_health.quote_disconnected(degraded=False)


async def ws_quote(websocket: WebSocket):
    """Push canonical selected frames from the current LatestFrame hub."""
    await _ws_quote_selected(websocket)






# ── M9 观察池（与 QMT Poller 配置一致） ──
_WATCHLIST = [
    "688981.SH", "688449.SH", "688798.SH", "688469.SH", "688536.SH",
    "688396.SH", "688126.SH", "002747.SZ", "605358.SH",
]


async def ws_intraday(websocket: WebSocket):
    """M9 盘中 AI 分析实时推送（每 3 秒轮询 Redis）。"""
    await websocket.accept()

    qs = websocket.url.query if hasattr(websocket.url, "query") else ""
    params = parse_qs(qs) if qs else {}
    symbols_str = params.get("symbols", [",".join(_WATCHLIST)])[0]
    syms = [s.strip() for s in symbols_str.split(",")] if symbols_str else _WATCHLIST

    rd = get_redis()
    last_ts: dict[str, str] = {}  # symbol → 上次推送的 timestamp
    try:
        while True:
            changed = {}
            for s in syms:
                raw = rd.get(f"m9:latest:{s}")
                if not raw:
                    continue
                try:
                    data = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                ts = data.get("timestamp", "")
                if ts and ts != last_ts.get(s):
                    changed[s] = data
                    last_ts[s] = ts

            if changed:
                await websocket.send_text(json.dumps({
                    "type": "intraday_analysis",
                    "count": len(changed),
                    "stocks": changed,
                }, ensure_ascii=False))

            await asyncio.sleep(3)
    except WebSocketDisconnect:
        pass




async def ws_factor(websocket: WebSocket):
    """因子值实时推送（每 2 秒）。

    支持本地测试（source=mock）和生产模式（source=db）：
      ws://host:26001/ws/factor?factor_names=momentum_20d,volatility_20d&source=mock

    推送格式：
      {"type":"factor_update","data":[{"factor_name":"...","timestamp":"...","values":{...}}]}
    """
    import time as _time
    from datetime import date as _date

    await websocket.accept()

    qs = websocket.url.query if hasattr(websocket.url, "query") else ""
    params = parse_qs(qs) if qs else {}
    factor_names_str = params.get("factor_names", ["momentum_20d"])[0]
    factor_names = [n.strip() for n in factor_names_str.split(",")]
    source = params.get("source", ["db"])[0]

    if source == "mock":
        from quant.factor_platform.testing import MockDataClient
        client = MockDataClient(n_symbols=50)
    else:
        from quant.factor_platform.m1_http import M1HttpClient
        client = M1HttpClient()

    try:
        while True:
            cycle_start = _time.perf_counter()
            today = _date.today()
            factor_data: list[dict] = []

            for fn in factor_names:
                df = client.get_factors(date_val=today, factor_names=[fn])
                if df.is_empty():
                    continue
                values: dict[str, float] = {}
                for row in df.iter_rows(named=True):
                    sym = row["symbol"]
                    fv = row["factor_value"]
                    if fv is not None:
                        values[sym] = round(float(fv), 6)
                if values:
                    factor_data.append({
                        "factor_name": fn,
                        "timestamp": today.isoformat(),
                        "values": values,
                    })

            if factor_data:
                await websocket.send_text(json.dumps({
                    "type": "factor_update",
                    "data": factor_data,
                }, default=str))

            elapsed = _time.perf_counter() - cycle_start
            if elapsed > 0.5:
                import logging
                logging.getLogger(__name__).warning(
                    "ws_factor 推送延迟 %.0fms (阈值 500ms)", elapsed * 1000
                )
            await asyncio.sleep(2)
    except WebSocketDisconnect:
        pass
    finally:
        client.close()
