"""Pure projections from stable realtime envelopes to the legacy WS contracts."""

from __future__ import annotations

import base64
import json
from time import time_ns
from typing import Any, Mapping


CONTRACT_VERSION = "qmt_l2_ws.v1"
SOURCE_NAME = "qmt_l2_subscribe"


def quote_snapshot(
    snapshots: Mapping[str, Mapping[str, Any]], *, partial: bool
) -> dict[str, Any]:
    now_ns = time_ns()
    return {
        "type": "quote_snapshot",
        "partial": partial,
        "server_ts": now_ns // 1_000_000,
        "data": {
            symbol: _quote_entry(symbol, payload, now_ns)
            for symbol, payload in snapshots.items()
        },
    }


def l2_snapshot(
    snapshots: Mapping[str, Mapping[str, Any]], *, partial: bool
) -> dict[str, Any]:
    now_ns = time_ns()
    return {
        "contract_version": CONTRACT_VERSION,
        "type": "l2_snapshot",
        "period": "l2quote",
        "source": SOURCE_NAME,
        "strict_l2": True,
        "partial": partial,
        "server_ts": now_ns // 1_000_000,
        "server_send_ts_ns": now_ns,
        "data": {
            symbol: _strict_l2_entry(symbol, payload, now_ns)
            for symbol, payload in snapshots.items()
        },
    }


def subscribed(period: str, symbols: tuple[str, ...]) -> dict[str, Any]:
    now_ns = time_ns()
    return {
        "contract_version": CONTRACT_VERSION,
        "type": "subscribed",
        "period": period,
        "source": SOURCE_NAME,
        "symbols": list(symbols),
        "server_ts": now_ns // 1_000_000,
        "server_send_ts_ns": now_ns,
    }


def raw_batch(message: Mapping[str, Any], *, period: str) -> dict[str, Any] | None:
    payload = message.get("payload")
    if not isinstance(payload, Mapping) or payload.get("feed_kind") != _period_feed(period):
        return None
    raw_text = payload.get("raw_payload_base64")
    if not isinstance(raw_text, str):
        return None
    try:
        document = json.loads(base64.b64decode(raw_text, validate=True).decode("utf-8"))
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(document, Mapping):
        return None
    vendor = document.get("vendor_payload")
    records = list(vendor) if isinstance(vendor, list) else [vendor]
    records = [dict(item) for item in records if isinstance(item, Mapping)]
    metadata = payload.get("metadata")
    metadata = metadata if isinstance(metadata, Mapping) else {}
    received_ns = _integer(payload.get("received_at_utc_ns"), time_ns())
    callback_received_ns = _integer(
        metadata.get("qmt_callback_received_ts_ns"), received_ns
    )
    server_received_ns = _integer(metadata.get("server_received_ts_ns"), received_ns)
    source_sequence = _integer(payload.get("source_sequence"), 0)
    feed_sequence = _integer(payload.get("feed_sequence"), 0)
    event_time_ns = _integer(document.get("event_time_ns"), received_ns)
    event_time_ms = event_time_ns // 1_000_000
    source_ts_first_ms = _integer(metadata.get("source_ts_first_ms"), event_time_ms)
    source_ts_last_ms = _integer(metadata.get("source_ts_last_ms"), event_time_ms)
    now_ns = time_ns()
    symbol = str(payload.get("symbol", ""))
    return {
        "contract_version": CONTRACT_VERSION,
        "type": {
            "l2order": "l2_order_batch",
            "l2transaction": "l2_transaction_batch",
        }[period],
        "period": period,
        "source": SOURCE_NAME,
        "symbol": symbol,
        "producer_epoch": str(payload.get("source_session_id", "")),
        "native_callback_seq": source_sequence,
        "period_callback_seq": feed_sequence,
        "symbol_period_seq": feed_sequence,
        "callback_id": str(metadata.get("callback_id", message.get("event_id", ""))),
        "event_id": str(message.get("event_id", "")),
        "qmt_callback_received_ts_ns": callback_received_ns,
        "source_ts_first_ms": source_ts_first_ms,
        "source_ts_last_ms": source_ts_last_ms,
        "record_count": len(records),
        "server_received_ts_ns": server_received_ns,
        "server_ts": now_ns // 1_000_000,
        "server_send_ts_ns": now_ns,
        "records": records,
    }


def _period_feed(period: str) -> str:
    return {"l2order": "l2_order", "l2transaction": "l2_transaction"}[period]


def _quote_entry(symbol: str, payload: Mapping[str, Any], now_ns: int) -> dict[str, Any]:
    ready = payload.get("quality_state") == "READY"
    received_ns = _integer(payload.get("received_at_utc_ns"), 0)
    bids = _legacy_levels(payload.get("bids"))
    asks = _legacy_levels(payload.get("asks"))
    return {
        "symbol": symbol,
        "selected_source": "L2" if ready else None,
        "source_state": "L2_DIRECT" if ready else str(payload.get("quality_state", "WARMING")),
        "level_count": int(payload.get("depth", max(len(bids), len(asks)))),
        "source_ts_ms": received_ns // 1_000_000,
        "source_age_ms": max(0, (now_ns - received_ns) // 1_000_000),
        "stale": not ready,
        "last_price": _last_price(payload, bids, asks),
        "bids": bids,
        "asks": asks,
    }


def _strict_l2_entry(symbol: str, payload: Mapping[str, Any], now_ns: int) -> dict[str, Any]:
    quote = _quote_entry(symbol, payload, now_ns)
    ready = payload.get("quality_state") == "READY"
    return {
        "symbol": symbol,
        "event_type": "orderbook",
        "source_policy": "l2_strict",
        "selected_source": quote["selected_source"],
        "source_state": quote["source_state"],
        "l2_status": "AVAILABLE" if ready else str(payload.get("quality_state", "WARMING")),
        "level_count": quote["level_count"],
        "source": SOURCE_NAME,
        "source_ts": quote["source_ts_ms"],
        "source_ts_ms": quote["source_ts_ms"],
        "source_age_ms": quote["source_age_ms"],
        "last_price": quote["last_price"],
        "bids": quote["bids"],
        "asks": quote["asks"],
        "orderbook": {"lastPrice": quote["last_price"]},
        "error": None if ready else str(payload.get("quality_reason", "l2_not_ready")),
    }


def _legacy_levels(value: object) -> list[dict[str, float]]:
    if not isinstance(value, list):
        return []
    rendered: list[dict[str, float]] = []
    for item in value:
        if isinstance(item, Mapping) and "price" in item and "quantity" in item:
            rendered.append({"price": float(item["price"]), "volume": float(item["quantity"])})
    return rendered


def _last_price(
    payload: Mapping[str, Any],
    bids: list[dict[str, float]],
    asks: list[dict[str, float]],
) -> float | None:
    value = payload.get("last_price")
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    if bids and asks:
        return (bids[0]["price"] + asks[0]["price"]) / 2
    if bids:
        return bids[0]["price"]
    if asks:
        return asks[0]["price"]
    return None


def _integer(value: object, default: int) -> int:
    return value if isinstance(value, int) and not isinstance(value, bool) else default


__all__ = ["l2_snapshot", "quote_snapshot", "raw_batch", "subscribed"]
