"""L1-only quote DTO; the caller supplies an actual SDK callback timestamp.

This pure projection does not subscribe, buffer, schedule, or serve a socket.
It deliberately does not interpret a missing source timestamp as receipt time.
"""
from __future__ import annotations

from copy import deepcopy
from collections.abc import Mapping
from typing import Any

from quant.shared.market_data.quote_selection import extract_source_ts_ms


def _levels(record: Mapping[str, Any], prices: str, volumes: str) -> list[dict[str, Any]]:
    px, qty = record.get(prices), record.get(volumes)
    if not isinstance(px, (list, tuple)) or not isinstance(qty, (list, tuple)):
        return []
    # Preserve vendor values and ordering; do not infer units or invent levels.
    return [{"price": deepcopy(p), "volume": deepcopy(v)} for p, v in zip(px[:10], qty[:10])]


def project_l1_quote(*, symbol: str, record: Mapping[str, Any], producer_epoch: str,
                     event_seq: int, sdk_callback_received_ns: int | None) -> dict[str, Any]:
    if not isinstance(symbol, str) or not symbol or not isinstance(record, Mapping):
        raise ValueError("symbol and L1 record are required")
    if not isinstance(producer_epoch, str) or not producer_epoch:
        raise ValueError("producer epoch is required")
    if isinstance(event_seq, bool) or not isinstance(event_seq, int) or event_seq < 0:
        raise ValueError("event sequence must be non-negative")
    if (sdk_callback_received_ns is not None and
        (isinstance(sdk_callback_received_ns, bool) or
         not isinstance(sdk_callback_received_ns, int) or sdk_callback_received_ns <= 0)):
        raise ValueError("SDK callback timestamp must be positive or unknown")
    try:
        source_ms = extract_source_ts_ms(record)
    except (ValueError, OverflowError, OSError):
        source_ms = None
    bids, asks = _levels(record, "bidPrice", "bidVol"), _levels(record, "askPrice", "askVol")
    return {
        "contract_version": "selected_quote.v1", "schema_version": 2,
        "symbol": symbol, "selected_source": "L1", "source_state": "L1_DIRECT",
        "fallback_reason": None, "market_phase": None,
        "source_ts_ms": source_ms, "source_ts_ns": str(source_ms * 1_000_000) if source_ms is not None else None,
        "source_age_ms": None,
        "receipt_ts_ms": sdk_callback_received_ns // 1_000_000 if sdk_callback_received_ns is not None else None,
        "sdk_callback_received_ts_ns": str(sdk_callback_received_ns) if sdk_callback_received_ns is not None else None,
        "producer_epoch": producer_epoch, "event_seq": event_seq, "selection_seq": event_seq,
        "level_count": max(len(bids), len(asks)), "freshness_ttl_ms": None,
        "selected_source_fresh": None, "last_price": deepcopy(record.get("lastPrice")),
        "price_source_ts_ms": source_ms, "price_fresh": None, "bids": bids, "asks": asks,
        "book_source_ts_ms": source_ms, "book_fresh": None, "last_valid_quote": None,
        "l2_status": None, "l1_status": None, "stale": None,
        "vendor_payload": deepcopy(dict(record)),
    }


def unavailable_l1_quote(symbol: str) -> dict[str, Any]:
    """Describe absence without using an L2 fact or inventing event identity."""
    value = project_l1_quote(symbol=symbol, record={}, producer_epoch="unavailable",
                             event_seq=0, sdk_callback_received_ns=None)
    value.update(selected_source=None, source_state="UNAVAILABLE", producer_epoch=None,
                 event_seq=None, selection_seq=None, vendor_payload=None)
    return value
