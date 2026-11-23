"""Stable legacy facade for an in-place replacement on the original port."""

from __future__ import annotations

import asyncio
import os
from dataclasses import dataclass
from time import time_ns
from typing import Any
from urllib.parse import urlparse

import httpx
import websockets
from fastapi import FastAPI, Request, Response, WebSocket, WebSocketDisconnect

from realtime.legacy_compat.projector import l2_snapshot, quote_snapshot, raw_batch, subscribed
from realtime.poller_owner.runtime_mode import RuntimeMode
from realtime.streaming.contracts import FeedKind, StreamKind, SubscriptionRequest
from realtime.streaming.service import RealtimeService


HTTP_ROUTES: tuple[tuple[str, str], ...] = (
    ("GET", "/health"), ("GET", "/live"), ("GET", "/ready"),
    ("GET", "/health/details"), ("GET", "/lab"), ("GET", "/lab/{_:path}"),
    ("GET", "/api/v1/ai/health"), ("POST", "/api/v1/ai/ask"),
    ("POST", "/api/v1/ai/analyze"), ("POST", "/api/v1/ai/sentiment"),
    ("POST", "/api/v1/ai/nlp/announcement"), ("GET", "/api/v1/ai/intraday/latest"),
    ("GET", "/api/v1/data/bars"), ("GET", "/api/v1/data/symbols"),
    ("GET", "/api/v1/data/calendar"), ("GET", "/api/v1/data/bars/latest"),
    ("POST", "/api/v1/admin/ingest"), ("GET", "/api/v1/admin/verify"),
    ("GET", "/api/v1/data/fundamentals"), ("GET", "/api/v1/data/divid"),
    ("GET", "/api/v1/data/northbound"), ("GET", "/api/v1/data/margin"),
    ("GET", "/api/v1/data/dragon_tiger"), ("GET", "/api/v1/data/block_trade"),
    ("GET", "/api/v1/data/insider_trade"), ("GET", "/api/v1/data/industry"),
    ("GET", "/api/v1/data/performance_forecast"), ("GET", "/api/v1/data/dividend_plan"),
    ("GET", "/api/v1/data/ipo"), ("GET", "/api/v1/data/tick_bars"),
    ("GET", "/api/v1/factor/list"), ("GET", "/api/v1/factor/categories"),
    ("GET", "/api/v1/factor/latest"), ("GET", "/api/v1/factors"),
    ("GET", "/api/v1/factors/{name}"), ("PUT", "/api/v1/factors/{name}"),
    ("GET", "/api/v1/factors/{name}/ic"), ("GET", "/api/v1/factor/values"),
    ("GET", "/api/v1/factors/{name}/correlation"), ("POST", "/api/v1/factors/select"),
    ("POST", "/api/v1/factors/compute"), ("GET", "/api/v1/quote/realtime"),
    ("GET", "/api/v1/quote/realtime/batch"), ("GET", "/api/v1/quote/realtime/health"),
    ("GET", "/api/v1/quote/l2/health"), ("GET", "/api/v1/quote/status"),
    ("GET", "/api/v1/quote/limits"), ("GET", "/api/v1/quote/l2/trade"),
    ("GET", "/api/v1/quote/l2/order"), ("GET", "/api/v1/signal/list"),
    ("GET", "/api/v1/signal/values"),
)

_HOP_BY_HOP = frozenset(
    {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te", "trailer", "transfer-encoding", "upgrade", "host"}
)
_DEFAULT_SYMBOLS = ("000001.SZ", "688981.SH")


@dataclass(frozen=True)
class LegacyCompatibilityConfig:
    """Only a loopback sidecar may retain non-realtime legacy behavior."""

    backend_http_url: str = "http://127.0.0.1:26011"
    backend_ws_url: str = "ws://127.0.0.1:26011"
    request_timeout_seconds: float = 15.0
    send_timeout_seconds: float = 2.0
    heartbeat_seconds: float = 2.0
    maximum_request_bytes: int = 8 * 1024 * 1024

    def __post_init__(self) -> None:
        for name, value, schemes in (
            ("backend_http_url", self.backend_http_url, {"http"}),
            ("backend_ws_url", self.backend_ws_url, {"ws"}),
        ):
            parsed = urlparse(value)
            if parsed.scheme not in schemes or parsed.hostname not in {"127.0.0.1", "::1", "localhost"}:
                raise ValueError(f"{name} must target a loopback listener")
            if parsed.port == 26001:
                raise ValueError(f"{name} cannot point back to the stable public port")
        if self.request_timeout_seconds <= 0 or self.send_timeout_seconds <= 0:
            raise ValueError("legacy timeouts must be positive")
        if self.heartbeat_seconds <= 0 or self.maximum_request_bytes <= 0:
            raise ValueError("legacy limits must be positive")


def create_legacy_candidate_app(
    service: RealtimeService,
    *,
    config: LegacyCompatibilityConfig | None = None,
    runtime_mode: RuntimeMode = RuntimeMode.REPLAY,
    native_only: bool = False,
    **gateway_options: Any,
) -> FastAPI:
    """Build one candidate that exposes both stable new and old contracts."""
    from realtime.ws_gateway.app import create_app

    if native_only:
        app = FastAPI()
        @app.get("/healthz")
        async def health():
            return {"status": "ready", **gateway_options.get("health_metadata", {}), **service.hub.snapshot()}
        _install_native_l2_routes(app, service=service, config=config or LegacyCompatibilityConfig())
        selected_path = os.environ.get("DATA_PLATFORM_ORIGINAL_WS_ROUTE")
        if selected_path:
            if selected_path not in {"/ws/quote", "/ws/poller/l2/quote", "/ws/poller/l2/order", "/ws/poller/l2/transaction"}:
                raise ValueError("invalid isolated original WS route")
            app.router.routes[:] = [route for route in app.router.routes
                                    if not route.path.startswith("/ws/") or route.path == selected_path]
    else:
        app = create_app(service, runtime_mode=runtime_mode, **gateway_options)
        install_legacy_compatibility(app, service=service, config=config or LegacyCompatibilityConfig())
    return app


def install_legacy_compatibility(
    app: FastAPI, *, service: RealtimeService, config: LegacyCompatibilityConfig
) -> None:
    """Install exactly 51 HTTP and seven WS legacy routes on an existing app."""

    async def proxy_http(request: Request) -> Response:
        body = await request.body()
        if len(body) > config.maximum_request_bytes:
            return Response(status_code=413)
        headers = {key: value for key, value in request.headers.items() if key.lower() not in _HOP_BY_HOP}
        target = config.backend_http_url.rstrip("/") + request.url.path
        async with httpx.AsyncClient(timeout=config.request_timeout_seconds) as client:
            try:
                upstream = await client.request(
                    request.method,
                    target,
                    params=request.query_params.multi_items(),
                    headers=headers,
                    content=body,
                )
            except httpx.HTTPError:
                return Response(
                    content=b'{"detail":"legacy backend unavailable"}',
                    status_code=503,
                    media_type="application/json",
                )
        response_headers = {
            key: value for key, value in upstream.headers.items() if key.lower() not in _HOP_BY_HOP
        }
        return Response(content=upstream.content, status_code=upstream.status_code, headers=response_headers)

    for index, (method, path) in enumerate(HTTP_ROUTES):
        app.add_api_route(path, proxy_http, methods=[method], name=f"legacy_http_{index}")

    _install_native_l2_routes(app, service=service, config=config)
    for path in ("/ws/dashboard", "/ws/intraday", "/ws/factor"):
        _install_ws_proxy(app, path=path, config=config)


def _symbols(websocket: WebSocket) -> tuple[str, ...]:
    from urllib.parse import parse_qs
    # Old contract selects the first repeated query parameter; parse_qs drops
    # blank values. An explicit comma-only list means no symbols, not defaults.
    params = parse_qs(websocket.url.query)
    raw = params.get("symbols", [",".join(_DEFAULT_SYMBOLS)])[0]
    return tuple(dict.fromkeys(item.strip() for item in raw.split(",") if item.strip()))


def _current_l2(service: RealtimeService, symbols: tuple[str, ...]) -> dict[str, dict[str, Any]]:
    current: dict[str, dict[str, Any]] = {}
    for payload in service.hub.current_payloads(
        source_id="qmt", stream=StreamKind.L2_BOOK, symbols=symbols
    ):
        symbol = payload.get("symbol")
        if isinstance(symbol, str):
            current[symbol] = payload
    for _event_type, payload in service.fitter.current_events(source_id="qmt", symbols=symbols):
        symbol = payload.get("symbol")
        if isinstance(symbol, str) and symbol not in current:
            current[symbol] = dict(payload)
    return current


def _install_native_l2_routes(
    app: FastAPI, *, service: RealtimeService, config: LegacyCompatibilityConfig
) -> None:
    from realtime.legacy_compat.native_hub import NativePollerHub
    from realtime.legacy_compat.native_wire import (
        _snapshot_message, _poller_l2_quote_entry, _poller_l2_quote_message,
        _poller_l2_batch_message,
    )
    from realtime.legacy_compat.quote_selection import normalize_selected_quote
    from realtime.legacy_compat.l1_quote_projection import unavailable_l1_quote

    if not isinstance(service.hub, NativePollerHub):
        # Candidate/replay apps must install routes before feeding source facts.
        # Production constructs this hub before starting its source subscriber.
        if service.hub.snapshot()["active_ws_connections"]:
            raise RuntimeError("native hub must be installed before consumers connect")
        hub = NativePollerHub()
        original_publish = service.hub.publish
        def publish_both(**event):
            hub.publish(**event)
            original_publish(**event)
        service.hub.publish = publish_both
    else:
        hub = service.hub

    def control(kind, period, symbols=()):
        now = time_ns()
        if period is None:
            return {"type": kind, "server_ts": now // 1_000_000}
        result = {"contract_version": "qmt_l2_ws.v1", "type": kind,
                  "period": period, "source": "qmt_l2_subscribe",
                  "server_ts": now // 1_000_000, "server_ts_ns": now}
        if kind == "subscribed":
            result.update(symbols=list(symbols), history_replay=False)
        return result

    async def run_l1_latest(websocket):
        """Candidate only: a cursor per symbol over the shared current-value cache."""
        await websocket.accept()
        if not hub.acquire_l1_connection():
            await websocket.close(code=1013, reason="L1 connection limit exceeded")
            return
        try:
            symbols = _symbols(websocket)
            if len(symbols) > hub.maximum_symbols:
                await websocket.close(code=1008, reason="symbol limit exceeded")
                hub.release_l1_connection()
                return
            receive_task = asyncio.create_task(websocket.receive())
        except BaseException:
            hub.release_l1_connection()
            raise
        cursors = {}
        try:
            current = None
            while current is None:
                if receive_task.done():
                    incoming = receive_task.result()
                    if incoming.get("type") != "websocket.disconnect":
                        await websocket.close(code=1008, reason="subscriptions are set by URL")
                    return
                current = hub.try_current(symbols)
                if current is None:
                    await asyncio.sleep(.01)
            initial = {}
            for symbol in symbols:
                value = current.get(symbol, {}).get("selected") or unavailable_l1_quote(symbol)
                initial[symbol] = value
                cursors[symbol] = (value.get("producer_epoch"), value.get("event_seq"))
            await _send(websocket, _snapshot_message(initial), config)
            last_send = asyncio.get_running_loop().time()
            while True:
                await asyncio.sleep(min(.05, config.heartbeat_seconds))
                if receive_task.done():
                    incoming = receive_task.result()
                    if incoming.get("type") == "websocket.disconnect":
                        return
                    await websocket.close(code=1008, reason="subscriptions are set by URL")
                    return
                current = hub.try_current(symbols)
                if current is not None:
                    changes = {}
                    for symbol in symbols:
                        value = current.get(symbol, {}).get("selected")
                        if value is None:
                            continue
                        cursor = (value.get("producer_epoch"), value.get("event_seq"))
                        if cursor != cursors[symbol]:
                            changes[symbol] = value
                    if changes:
                        await _send(websocket, _snapshot_message(changes, partial=True), config)
                        for symbol, value in changes.items():
                            cursors[symbol] = (value.get("producer_epoch"), value.get("event_seq"))
                        last_send = asyncio.get_running_loop().time()
                now = asyncio.get_running_loop().time()
                if now - last_send >= config.heartbeat_seconds:
                    await _send(websocket, control("heartbeat", None), config)
                    last_send = now
        except (WebSocketDisconnect, TimeoutError):
            return
        finally:
            receive_task.cancel()
            hub.release_l1_connection()

    async def run(websocket, period):
        if period is None and hub.l1_only_quote:
            await run_l1_latest(websocket)
            return
        await websocket.accept()
        symbols = _symbols(websocket)
        feeds = {
            None: ((FeedKind.L1_TICK,) if hub.l1_only_quote else (FeedKind.L1_TICK, FeedKind.L2_QUOTE)),
            "l2quote": (FeedKind.L2_QUOTE,),
            "l2order": (FeedKind.L2_ORDER,),
            "l2transaction": (FeedKind.L2_TRANSACTION,),
        }[period]
        subscription = hub.subscribe(SubscriptionRequest(
            source_id="qmt", stream=StreamKind.RAW, symbols=symbols,
            feeds=feeds, encoding="binary",
        )) if symbols else None
        try:
            current = hub.current(symbols)
            quote_cursors = {symbol: (str(event.get("producer_epoch") or ""),
                                      int(event.get("symbol_period_seq") or 0))
                             for symbol, values in current.items()
                             if isinstance(event := values.get("l2_quote"), dict)}
            if period is None:
                initial = _snapshot_message({
                    symbol: (current.get(symbol, {}).get("selected") or unavailable_l1_quote(symbol))
                    if hub.l1_only_quote else normalize_selected_quote(current.get(symbol, {}).get("selected"), symbol)
                    for symbol in symbols
                })
            elif period == "l2quote":
                initial = _poller_l2_quote_message({
                    symbol: _poller_l2_quote_entry(symbol, current.get(symbol, {}).get("l2_quote"))
                    for symbol in symbols
                }, partial=False)
            else:
                initial = control("subscribed", period, symbols)
            await _send(websocket, initial, config)
            sent_since_yield = 0
            while True:
                # Fast socket sends may not suspend. Bound each consumer's turn
                # without allocating another Task for every business frame.
                if sent_since_yield >= 64:
                    await asyncio.sleep(0)
                    sent_since_yield = 0
                if subscription is None:
                    await asyncio.sleep(config.heartbeat_seconds)
                    message = None
                else:
                    message = await subscription.next_message_async(config.heartbeat_seconds)
                if message is None:
                    await _send(websocket, control("heartbeat", period), config)
                    continue
                if message["event_type"] in {"control.resync_required", "legacy.degraded"}:
                    await _send(websocket, {
                        "contract_version": "qmt_l2_ws.v1", "type": "transport_degraded",
                        "period": period, "reason": "slow_consumer_overflow"
                        if message["event_type"] == "control.resync_required" else "source_gap",
                        "detail": str(message["payload"].get("reason", "")),
                        "server_ts_ns": time_ns(),
                    }, config)
                    await websocket.close(code=1013, reason="QMT L2 stream incomplete")
                    return
                payload = message["payload"]
                event = payload["event"]
                symbol = event["symbol"]
                if period is None:
                    frame = _snapshot_message({
                        symbol: (payload["selected"] or unavailable_l1_quote(symbol))
                        if hub.l1_only_quote else normalize_selected_quote(payload["selected"], symbol)
                    }, partial=True)
                elif period == "l2quote":
                    cursor = (str(event.get("producer_epoch") or ""), int(event.get("symbol_period_seq") or 0))
                    previous = quote_cursors.get(symbol)
                    if previous is not None and cursor[0] == previous[0] and cursor[1] <= previous[1]:
                        continue
                    quote_cursors[symbol] = cursor
                    frame = _poller_l2_quote_message({
                        symbol: _poller_l2_quote_entry(symbol, event)
                    }, event=event, partial=True)
                else:
                    frame = _poller_l2_batch_message(event)
                await _send(websocket, frame, config)
                sent_since_yield += 1
        except (WebSocketDisconnect, TimeoutError):
            return
        finally:
            if subscription is not None:
                hub.unsubscribe(subscription.subscription_id)

    @app.websocket("/ws/quote")
    async def quote(websocket: WebSocket) -> None:
        await run(websocket, None)

    @app.websocket("/ws/poller/l2/quote")
    async def l2_quote(websocket: WebSocket) -> None:
        await run(websocket, "l2quote")

    @app.websocket("/ws/poller/l2/order")
    async def l2_order(websocket: WebSocket) -> None:
        await run(websocket, "l2order")

    @app.websocket("/ws/poller/l2/transaction")
    async def l2_transaction(websocket: WebSocket) -> None:
        await run(websocket, "l2transaction")


async def _send(websocket: WebSocket, message: dict[str, Any], config: LegacyCompatibilityConfig) -> None:
    try:
        async with asyncio.timeout(config.send_timeout_seconds):
            await websocket.send_json(message)
    except TimeoutError:
        await websocket.close(code=4408, reason="legacy consumer send timeout")
        raise


def _install_ws_proxy(app: FastAPI, *, path: str, config: LegacyCompatibilityConfig) -> None:
    @app.websocket(path)
    async def proxy(websocket: WebSocket) -> None:
        suffix = f"?{websocket.url.query}" if websocket.url.query else ""
        target = config.backend_ws_url.rstrip("/") + path + suffix
        try:
            async with websockets.connect(target, open_timeout=config.request_timeout_seconds) as upstream:
                await websocket.accept()

                async def client_to_upstream() -> None:
                    while True:
                        message = await websocket.receive()
                        if message.get("text") is not None:
                            await upstream.send(message["text"])
                        elif message.get("bytes") is not None:
                            await upstream.send(message["bytes"])

                async def upstream_to_client() -> None:
                    async for message in upstream:
                        if isinstance(message, str):
                            await websocket.send_text(message)
                        else:
                            await websocket.send_bytes(message)

                tasks = {asyncio.create_task(client_to_upstream()), asyncio.create_task(upstream_to_client())}
                done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for task in pending:
                    task.cancel()
                for task in done:
                    task.result()
        except (OSError, TimeoutError, WebSocketDisconnect, websockets.WebSocketException):
            try:
                await websocket.close(code=1013, reason="legacy backend unavailable")
            except RuntimeError:
                pass


__all__ = [
    "HTTP_ROUTES",
    "LegacyCompatibilityConfig",
    "create_legacy_candidate_app",
    "install_legacy_compatibility",
]
