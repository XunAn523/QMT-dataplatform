"""Standalone trusted-intranet consumer smoke test for the current realtime API."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import ssl
import struct
import time
import urllib.parse
import urllib.request
from collections import Counter
from pathlib import Path
from typing import Any

from websockets.asyncio.client import connect
from realtime.consumer.acceptance_evidence import AcceptanceEvidence


RAW_PREFIX = struct.Struct(">4sBI")
CONTROL_EVENTS = {
    "control.subscribed",
    "control.heartbeat",
    "control.rejected",
    "control.resync_required",
    "control.subscription_ended",
}


def _tls_context(ca_path: Path | None) -> ssl.SSLContext:
    context = ssl.create_default_context(cafile=None if ca_path is None else str(ca_path))
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    return context


def _decode_raw(frame: bytes) -> dict[str, Any]:
    if len(frame) < RAW_PREFIX.size:
        raise ValueError("raw binary frame is truncated")
    magic, version, header_size = RAW_PREFIX.unpack(frame[: RAW_PREFIX.size])
    if magic != b"DPRW" or version != 1 or not 0 < header_size <= 65_536:
        raise ValueError("raw binary prefix is invalid")
    payload_offset = RAW_PREFIX.size + header_size
    if payload_offset > len(frame):
        raise ValueError("raw binary header is truncated")
    header = json.loads(frame[RAW_PREFIX.size:payload_offset])
    raw_payload = frame[payload_offset:]
    payload = header.get("payload") if isinstance(header, dict) else None
    if (
        not isinstance(payload, dict)
        or header.get("binary_contract") != "realtime_raw_ws_binary.v1"
        or header.get("event_type") != "raw.frame"
        or header.get("stream") != "raw"
        or payload.get("raw_payload_length") != len(raw_payload)
        or payload.get("payload_hash_sha256")
        != hashlib.sha256(raw_payload).hexdigest()
    ):
        raise ValueError("raw binary envelope or payload hash is invalid")
    return header


def _subscription(stream: str, symbols: list[str]) -> dict[str, object]:
    request: dict[str, object] = {
        "op": "subscribe",
        "request_id": f"consumer-acceptance-{time.time_ns()}",
        "source_id": "qmt",
        "stream": stream,
        "symbols": symbols,
    }
    if stream == "raw":
        request.update(
            feeds=["l1_tick", "l2_quote", "l2_order", "l2_transaction"],
            encoding="binary",
        )
    elif stream == "l2-book":
        request["depth"] = 10
    else:
        request["periods"] = ["1m", "5m", "15m", "30m", "60m"]
    return request


def _validate_event(stream: str, event: dict[str, Any]) -> None:
    event_type = event.get("event_type")
    if event_type in CONTROL_EVENTS:
        if event_type in {"control.rejected", "control.resync_required"}:
            raise RuntimeError(f"server control failure: {event_type}")
        return
    payload = event.get("payload")
    if not isinstance(payload, dict):
        raise ValueError("data event payload is not an object")
    if stream == "l2-book":
        if event_type != "l2.book":
            raise ValueError("unexpected L2 event type")
        bids, asks = payload.get("bids"), payload.get("asks")
        if not isinstance(bids, list) or not isinstance(asks, list):
            raise ValueError("L2 book sides are missing")
        if len(bids) != 10 or len(asks) != 10:
            raise ValueError("L2 book does not contain two complete ten-level sides")
        bid_prices = [float(item["price"]) for item in bids if float(item["price"]) > 0]
        ask_prices = [float(item["price"]) for item in asks if float(item["price"]) > 0]
        if bid_prices != sorted(bid_prices, reverse=True) or ask_prices != sorted(ask_prices):
            raise ValueError("L2 price levels are not sorted")
        if (
            bid_prices and ask_prices and bid_prices[0] >= ask_prices[0]
            and (payload.get("quality_state") == "READY" or payload.get("quality") == "COMPLETE")
        ):
            raise ValueError("crossed or locked L2 book is incorrectly marked complete")
    elif stream == "bars":
        if event_type == "bar.quarantined":
            if not isinstance(payload.get("reason"), str) or not payload["reason"]:
                raise ValueError("bar quarantine reason is missing")
            return
        if event_type not in {"bar.update", "bar.revision", "bar.final", "bar.gap"}:
            raise ValueError("unexpected bar event type")
        if payload.get("bar_label_ns") != payload.get("bar_end_ns"):
            raise ValueError("bar end label contract is invalid")
        if payload.get("period") not in {"1m", "5m", "15m", "30m", "60m"}:
            raise ValueError("bar period is invalid")


async def _run_ws(args: argparse.Namespace, context: ssl.SSLContext) -> dict[str, object]:
    url = f"{args.ws_base.rstrip('/')}/ws/{args.mode}"
    counts: Counter[str] = Counter()
    quarantine_reasons: Counter[str] = Counter()
    data_count = 0
    subscribed = False
    started = time.monotonic()
    evidence = AcceptanceEvidence(started_ns=time.time_ns())
    async with connect(
        url,
        ssl=context if url.startswith("wss://") else None,
        open_timeout=5,
        close_timeout=3,
        ping_interval=20,
        ping_timeout=20,
        max_size=2 * 1024 * 1024,
        max_queue=64,
    ) as websocket:
        await websocket.send(json.dumps(_subscription(args.mode, args.symbols)))
        while time.monotonic() - started < args.seconds:
            remaining = args.seconds - (time.monotonic() - started)
            try:
                wire = await asyncio.wait_for(
                    websocket.recv(), timeout=min(5.0, max(0.1, remaining))
                )
            except asyncio.TimeoutError:
                continue
            if isinstance(wire, bytes):
                if args.mode != "raw":
                    raise ValueError("binary frame arrived on a non-raw stream")
                event = _decode_raw(wire)
            else:
                event = json.loads(wire)
                if not isinstance(event, dict):
                    raise ValueError("WebSocket text frame is not an object")
            event_type = str(event.get("event_type", "<missing>"))
            category = evidence.observe(event, observed_ns=time.time_ns())
            counts[event_type] += 1
            if event_type == "control.subscribed":
                subscribed = True
                if event.get("stream") != args.mode:
                    raise ValueError("subscription acknowledgement stream mismatch")
            elif event_type not in CONTROL_EVENTS:
                _validate_event(args.mode, event)
                if event_type == "bar.quarantined":
                    quarantine_reasons[str(event["payload"]["reason"])] += 1
                if category == "live":
                    data_count += 1
            else:
                _validate_event(args.mode, event)
    if not subscribed:
        raise RuntimeError("control.subscribed was not received")
    if args.require_data and data_count == 0:
        raise RuntimeError("no market data arrived inside the acceptance window")
    return {
        "result": "PASS" if data_count and evidence.complete else "UNVERIFIED",
        "connectivity_result": "PASS",
        "mode": args.mode,
        "url": url,
        "symbols": args.symbols,
        "duration_seconds": args.seconds,
        "data_count": data_count,
        "event_counts": dict(sorted(counts.items())),
        "bar_quarantine_reasons": dict(sorted(quarantine_reasons.items())),
        "evidence": evidence.report(time.time_ns()),
    }


def _run_cold(args: argparse.Namespace, context: ssl.SSLContext) -> dict[str, object]:
    if args.mode == "raw-locate":
        path = "/api/v1/realtime/raw/locate"
        query = {"event_id": args.event_id}
        item_key = None
    elif args.mode == "raw-replay":
        path = "/api/v1/realtime/raw/replay"
        query: dict[str, object] = {
            "after_cursor": args.after_cursor,
            "limit": args.limit,
            "symbols": ",".join(args.symbols),
            "feeds": "l1_tick,l2_quote,l2_order,l2_transaction",
        }
        item_key = "events"
    else:
        path = "/api/v1/realtime/bars/history"
        query = {
            "after_label_ns": args.after_label_ns,
            "limit": args.limit,
            "symbols": ",".join(args.symbols),
            "periods": "1m,5m,15m,30m,60m",
        }
        item_key = "bars"
    url = f"{args.http_base.rstrip('/')}{path}?{urllib.parse.urlencode(query)}"
    request = urllib.request.Request(url, method="GET")
    with urllib.request.urlopen(request, timeout=30, context=context) as response:
        document = json.loads(response.read(16 * 1024 * 1024))
    if args.mode == "raw-locate":
        if document.get("event_id") != args.event_id or not isinstance(document.get("cursor"), int):
            raise ValueError("raw locate response contract is invalid")
        return {
            "result": "PASS", "mode": args.mode, "url_path": path,
            "event_id": args.event_id, "cursor": document["cursor"],
        }
    items = document.get(item_key)
    if not isinstance(items, list) or not isinstance(document.get("has_more"), bool):
        raise ValueError("cold page response contract is invalid")
    if args.mode == "bars-history":
        for event in items:
            if event.get("bar_label_ns") != event.get("bar_end_ns"):
                raise ValueError("cold bar end label contract is invalid")
    return {
        "result": "PASS",
        "acceptance_scope": "single_page_contract_only",
        "recovery_integrity": "UNVERIFIED",
        "recovery_status": document.get("recovery_status", "UNVERIFIED"),
        "as_of_cursor": document.get("as_of_cursor"),
        "snapshot_age_seconds": document.get("snapshot_age_seconds"),
        "full_day_coverage_verified": document.get("full_day_coverage_verified", False),
        "mode": args.mode,
        "url_path": path,
        "item_count": len(items),
        "has_more": document["has_more"],
        "next_cursor": document.get("next_cursor", document.get("next_label_ns")),
    }


async def _main(args: argparse.Namespace) -> int:
    context = _tls_context(args.ca)
    if args.mode in {"raw", "l2-book", "bars"}:
        report = await _run_ws(args, context)
    else:
        report = await asyncio.to_thread(_run_cold, args, context)
    print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "mode", choices=("raw", "l2-book", "bars", "raw-locate", "raw-replay", "bars-history")
    )
    parser.add_argument("--ws-base", default="ws://192.168.251.1:26001")
    parser.add_argument("--http-base", default="http://192.168.251.1:26001")
    parser.add_argument("--ca", type=Path)
    parser.add_argument("--symbols", default="600000.SH,000001.SZ")
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--limit", type=int, default=1000)
    parser.add_argument("--after-cursor", type=int, default=0)
    parser.add_argument("--event-id")
    parser.add_argument("--after-label-ns", type=int, default=0)
    parser.add_argument("--require-data", action="store_true")
    args = parser.parse_args()
    args.symbols = list(
        dict.fromkeys(value.strip().upper() for value in args.symbols.split(",") if value.strip())
    )
    if not args.symbols or len(args.symbols) > 100:
        parser.error("--symbols must contain 1..100 unique values")
    if not 5 <= args.seconds <= 3600:
        parser.error("--seconds must be within 5..3600")
    if not 1 <= args.limit <= 10_000:
        parser.error("--limit must be within 1..10000")
    if args.mode == "raw-locate" and (not args.event_id or len(args.event_id) > 256):
        parser.error("raw-locate requires --event-id (1..256 characters)")
    if args.mode == "raw-replay" and args.after_cursor <= 0:
        parser.error("raw-replay requires an approved positive near-tail --after-cursor; full-day scan forbidden")
    if args.mode == "bars-history" and args.after_label_ns <= 0:
        parser.error("bars-history requires an approved positive near-tail --after-label-ns")
    return asyncio.run(_main(args))


if __name__ == "__main__":
    raise SystemExit(main())
