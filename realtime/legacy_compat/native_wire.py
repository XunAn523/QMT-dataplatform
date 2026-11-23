"""Pure wire builders copied verbatim from the retained legacy implementation.

No API, Redis, database or fitted-worker imports are allowed here.
"""
import os
import time
from quant.shared.market_data.quote_selection import coerce_epoch_ms

_STRICT_L2_SOURCE_POLICY = "l2_strict"
_POLLER_L2_WS_CONTRACT = "qmt_l2_ws.v1"

def _now_ms() -> int:
    return int(time.time() * 1000)

def _snapshot_message(data: dict, *, partial: bool = False) -> dict:
    return {
        "type": "quote_snapshot",
        "partial": partial,
        "server_ts": _now_ms(),
        "data": data,
    }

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

