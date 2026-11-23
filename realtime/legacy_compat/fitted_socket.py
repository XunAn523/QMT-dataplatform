"""Compatibility WebSocket contract for the legacy fitted Unix socket."""

from __future__ import annotations

import asyncio
import hashlib
import json
from dataclasses import dataclass, field
from time import time
from typing import Any, Mapping

from fastapi import FastAPI, WebSocket, WebSocketDisconnect

from realtime.streaming import FeedKind, RealtimeService, StreamKind, SubscriptionRequest


WS_CONTRACT = "m1_l2_fitted_ws.v1"
SNAPSHOT_CONTRACT = "m1_l2_fitted_tick.v1"


@dataclass(frozen=True)
class FittedSocketConfig:
    auth_token: str
    allowed_symbols: tuple[str, ...]
    maximum_symbols: int = 100
    maximum_full_symbols: int = 20
    heartbeat_seconds: float = 2.0
    send_timeout_seconds: float = 2.0

    def __post_init__(self) -> None:
        if not self.auth_token or not self.allowed_symbols:
            raise ValueError("fitted socket token and symbol allow-list are required")
        if self.maximum_symbols <= 0 or self.maximum_full_symbols <= 0:
            raise ValueError("fitted socket quotas must be positive")


@dataclass
class _State:
    fit_seq: int = 0
    book_version: int = 0
    book: Mapping[str, Any] | None = None
    latest_order: Mapping[str, Any] | None = None
    latest_trade: Mapping[str, Any] | None = None
    generation: str = "0"
    quality: Mapping[str, Any] = field(default_factory=dict)


def create_fitted_socket_app(
    service: RealtimeService, *, config: FittedSocketConfig
) -> FastAPI:
    app = FastAPI(title="M1 L2 Fitted Snapshot WS", version="1.0.0")

    @app.get("/healthz")
    async def healthz() -> dict[str, object]:
        return {
            "status": "running",
            "module": "m1_l2_fitted_snapshot",
            "ws_contract": WS_CONTRACT,
            "enabled": True,
        }

    @app.websocket("/ws/m1/l2/fitted-tick")
    async def fitted_tick(websocket: WebSocket) -> None:
        await websocket.accept()
        subscriptions = []
        try:
            try:
                hello = await asyncio.wait_for(websocket.receive_json(), timeout=5.0)
                symbols, mode, resume = _parse_hello(hello, config)
            except (ValueError, asyncio.TimeoutError) as error:
                await websocket.send_json(
                    {"type": "ERROR", "contract_version": WS_CONTRACT, "reason": str(error)}
                )
                await websocket.close(code=1008, reason="invalid protocol")
                return

            if str(hello.get("auth_token") or "") != config.auth_token:
                await websocket.send_json(
                    {"type": "ERROR", "reason": "unauthorized", "contract_version": WS_CONTRACT}
                )
                await websocket.close(code=4401, reason="unauthorized")
                return

            states = {symbol: _State(fit_seq=resume.get(_market_key(symbol), 0)) for symbol in symbols}
            l2 = service.subscribe(
                SubscriptionRequest("qmt", StreamKind.L2_BOOK, symbols, depth=10)
            )
            order = service.subscribe(
                SubscriptionRequest("qmt", StreamKind.RAW, symbols, feeds=(FeedKind.L2_ORDER,))
            )
            trade = service.subscribe(
                SubscriptionRequest("qmt", StreamKind.RAW, symbols, feeds=(FeedKind.L2_TRANSACTION,))
            )
            subscriptions.extend((l2, order, trade))
            await _send(
                websocket,
                {
                    "type": "WELCOME",
                    "contract_version": WS_CONTRACT,
                    "session_id": hashlib.sha256(f"{id(websocket)}:{time()}".encode()).hexdigest()[:32],
                    "granted_symbols": list(symbols),
                    "granted_mode": mode,
                    "encoding": "json",
                    "resume_status": "accepted",
                    "limits": {"history_per_symbol": 0},
                    "server_time_ms": int(time() * 1_000),
                },
                config,
            )
            for _event_type, payload in service.fitter.current_events(
                source_id="qmt", symbols=symbols
            ):
                snapshot = _apply(states, payload, "l2quote")
                await _send(websocket, {"type": "SNAPSHOT", "snapshot": snapshot}, config)

            while True:
                completed_messages = await _next_subscription_messages(
                    (
                        (l2, "l2quote"),
                        (order, "l2order"),
                        (trade, "l2transaction"),
                    ),
                    timeout_seconds=config.heartbeat_seconds,
                )
                for message, period in completed_messages:
                    if message is None:
                        await _send(
                            websocket,
                            {
                                "type": "HEARTBEAT",
                                "contract_version": WS_CONTRACT,
                                "server_time_ms": int(time() * 1_000),
                            },
                            config,
                        )
                        continue
                    payload = message.get("payload")
                    if not isinstance(payload, Mapping):
                        continue
                    if (
                        period == "l2quote"
                        and payload.get("trigger_feed") not in {None, "l2_quote"}
                    ):
                        continue
                    snapshot = _apply(states, payload, period)
                    market_key = str(snapshot["market_key"])
                    base = int(snapshot["fit_seq"]) - 1
                    response_type = "FULL_TICK" if mode == "full" else "DELTA"
                    response: dict[str, object] = {
                        "type": response_type,
                        "snapshot": snapshot,
                    }
                    if response_type == "DELTA":
                        response.update({"market_key": market_key, "base_fit_seq": base})
                    await _send(websocket, response, config)
        except (WebSocketDisconnect, TimeoutError):
            return
        finally:
            for subscription in subscriptions:
                service.unsubscribe(subscription.subscription_id)

    return app


async def _next_subscription_messages(
    subscriptions: tuple[tuple[Any, str], ...], *, timeout_seconds: float
) -> tuple[tuple[Mapping[str, Any] | None, str], ...]:
    """Return every subscription result that completed in the same event-loop turn."""

    tasks = {
        asyncio.create_task(item.next_message_async(timeout_seconds)): period
        for item, period in subscriptions
    }
    done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    for task in pending:
        task.cancel()
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)
    return tuple((task.result(), tasks[task]) for task in done)


def _parse_hello(
    value: object, config: FittedSocketConfig
) -> tuple[tuple[str, ...], str, dict[str, int]]:
    if not isinstance(value, Mapping) or str(value.get("type") or "HELLO") != "HELLO":
        raise ValueError("first message must be HELLO")
    if value.get("contract_version") != WS_CONTRACT:
        raise ValueError("unsupported WebSocket contract")
    if not str(value.get("consumer_id") or "").strip():
        raise ValueError("consumer_id is required")
    raw_symbols = value.get("symbols")
    if not isinstance(raw_symbols, list):
        raise ValueError("symbols must be a list")
    symbols = tuple(dict.fromkeys(str(item).strip() for item in raw_symbols if str(item).strip()))
    if not symbols or len(symbols) > config.maximum_symbols:
        raise ValueError("requested symbol count is not permitted")
    if not set(symbols).issubset(config.allowed_symbols):
        raise ValueError("symbol not authorized")
    mode = str(value.get("mode") or "delta").lower()
    if mode not in {"delta", "full"}:
        raise ValueError("mode must be delta or full")
    if mode == "full" and len(symbols) > config.maximum_full_symbols:
        raise ValueError("full mode symbol count exceeds quota")
    if str(value.get("encoding") or "json").lower() != "json":
        raise ValueError("only json encoding is implemented")
    raw_resume = value.get("resume_token") or {}
    if not isinstance(raw_resume, Mapping):
        raise ValueError("resume_token must be an object")
    try:
        resume = {str(key): int(item) for key, item in raw_resume.items()}
    except (TypeError, ValueError) as error:
        raise ValueError("resume_token values must be integers") from error
    return symbols, mode, resume


def _apply(
    states: dict[str, _State], payload: Mapping[str, Any], period: str
) -> dict[str, Any]:
    symbol = str(payload.get("symbol") or "")
    if symbol not in states:
        raise ValueError("event symbol is outside the fitted subscription")
    state = states[symbol]
    state.fit_seq += 1
    state.generation = str(payload.get("source_generation") or state.generation)
    if period == "l2quote":
        state.book_version += 1
        state.book = {
            "book_image_id": f"{state.generation}:{symbol}:{state.book_version}",
            "book_version": state.book_version,
            "source_event_time_ms": int(payload.get("event_time_ns") or 0) // 1_000_000,
            "bids": _levels(payload.get("bids")),
            "asks": _levels(payload.get("asks")),
            "lineage": {
                "sequence_start": payload.get("lineage_sequence_start"),
                "sequence_end": payload.get("lineage_sequence_end"),
            },
        }
        state.quality = {
            "fit_status": payload.get("quality_state", "WARMING"),
            "data_status": "READY" if payload.get("quality_state") == "READY" else "DEGRADED",
            "gap_lanes": [] if payload.get("quality_state") == "READY" else ["l2quote"],
            "cross_lane_skew_ms": None,
            "persistence_degraded": False,
            "reset": payload.get("quality_state") != "READY",
        }
    else:
        records = _raw_records(payload)
        if period == "l2order":
            state.latest_order = records[-1] if records else None
        else:
            state.latest_trade = records[-1] if records else None
    wire: dict[str, Any] = {
        "contract_version": SNAPSHOT_CONTRACT,
        "market_key": _market_key(symbol),
        "source_generation": state.generation,
        "fit_seq": state.fit_seq,
        "definition_version": "m1_l2_fit_definition.v1",
        "trigger": {"period": period},
        "book": state.book,
        "latest_order": state.latest_order,
        "latest_trade": state.latest_trade,
        "flow_since_book": {},
        "watermarks": {},
        "quality": dict(state.quality),
    }
    wire["snapshot_id"] = hashlib.sha256(
        json.dumps(wire, sort_keys=True, separators=(",", ":"), default=str).encode()
    ).hexdigest()
    return wire


def _levels(value: object) -> list[dict[str, float | int]]:
    if not isinstance(value, list):
        return []
    return [
        {"level": index, "price": float(item["price"]), "volume": float(item["quantity"])}
        for index, item in enumerate(value, 1)
        if isinstance(item, Mapping) and "price" in item and "quantity" in item
    ]


def _raw_records(payload: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    import base64

    try:
        document = json.loads(base64.b64decode(str(payload["raw_payload_base64"]), validate=True))
    except (KeyError, ValueError, TypeError, json.JSONDecodeError):
        return []
    vendor = document.get("vendor_payload") if isinstance(document, Mapping) else None
    if isinstance(vendor, list):
        return [item for item in vendor if isinstance(item, Mapping)]
    return [vendor] if isinstance(vendor, Mapping) else []


def _market_key(symbol: str) -> str:
    return f"qmt:{symbol.rsplit('.', 1)[-1]}:default:{symbol}"


async def _send(
    websocket: WebSocket, message: Mapping[str, Any], config: FittedSocketConfig
) -> None:
    await asyncio.wait_for(websocket.send_json(dict(message)), config.send_timeout_seconds)


__all__ = ["FittedSocketConfig", "WS_CONTRACT", "create_fitted_socket_app"]
