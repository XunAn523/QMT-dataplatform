"""Current-release owner for the complete legacy Data API surface.

The business routers are the frozen legacy implementation vendored under
``quant``.  The three non-L2 WebSockets are re-hosted here without starting
the legacy Unix-socket receivers, so this app can be validated beside the
running legacy release and cannot steal its sockets.
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import time
from contextlib import asynccontextmanager
from datetime import date
from pathlib import Path
from typing import Any, AsyncIterator
from urllib.parse import parse_qs

import httpx
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse

from quant.api.deps import get_client, get_redis
from quant.api.routes import ai, data, factor, quote, signal
from realtime.legacy_compat.subscription_scope import (
    SubscriptionScopeError,
    load_verified_subscription_scope,
)


LEGACY_NON_L2_WS_PATHS = ("/ws/dashboard", "/ws/intraday", "/ws/factor")
NATIVE_REALTIME_WS_PATHS = (
    "/ws/quote",
    "/ws/poller/l2/quote",
    "/ws/poller/l2/order",
    "/ws/poller/l2/transaction",
)
_WATCHLIST = (
    "688981.SH",
    "688449.SH",
    "688798.SH",
    "688469.SH",
    "688536.SH",
    "688396.SH",
    "688126.SH",
    "002747.SZ",
    "605358.SH",
)


@asynccontextmanager
async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
    # Opt-in HTTP cache, separate per replica; never start native WS/SDK owners.
    from realtime.legacy_compat.http_latest import http_latest_receiver
    async with http_latest_receiver():
        yield


def create_full_legacy_app() -> FastAPI:
    app = FastAPI(
        title="Data Platform Legacy Compatibility API",
        version="1.0.0",
        lifespan=_lifespan,
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.include_router(data.router)
    app.include_router(data.admin_router)
    app.include_router(quote.router)
    app.include_router(factor.router)
    app.include_router(signal.router)
    app.include_router(ai.router)

    @app.get("/health")
    async def health() -> dict[str, Any]:
        snapshot = await _runtime_snapshot()
        snapshot["readiness_status"] = snapshot["status"]
        snapshot["status"] = "ok"
        return snapshot

    @app.get("/live")
    async def live() -> dict[str, str]:
        return {"status": "live"}

    @app.get("/ready")
    async def ready() -> JSONResponse:
        snapshot = await _runtime_snapshot()
        return JSONResponse(snapshot, status_code=200 if snapshot["ready"] else 503)

    @app.get("/health/details")
    async def health_details() -> dict[str, Any]:
        return await _runtime_snapshot()

    @app.get("/api/v1/realtime/subscriptions")
    async def current_subscriptions() -> JSONResponse:
        headers = {"Cache-Control": "no-store"}
        try:
            credentials_directory = Path(os.environ["CREDENTIALS_DIRECTORY"])
            manifest_path = credentials_directory / "subscription-manifest"
            expected_sha256 = os.environ[
                "DATA_PLATFORM_PUBLIC_SUBSCRIPTION_MANIFEST_SHA256"
            ]
            metrics_text = await _fetch_source_metrics()
            scope = await asyncio.to_thread(
                load_verified_subscription_scope,
                manifest_path,
                expected_sha256,
                metrics_text,
            )
        except (KeyError, OSError, httpx.HTTPError, SubscriptionScopeError):
            return JSONResponse(
                {"detail": "current production subscription scope is unavailable"},
                status_code=503,
                headers=headers,
            )
        headers["X-Subscription-Manifest-Sha256"] = scope.manifest_sha256
        headers["X-Subscription-Verification"] = "active"
        return JSONResponse(scope.public_document(), headers=headers)

    @app.get("/lab")
    async def factor_lab() -> HTMLResponse:
        return HTMLResponse(_factor_lab_html())

    @app.get("/lab/{_:path}")
    async def factor_lab_static(_: str) -> dict[str, str]:
        return {"status": "ok"}

    app.websocket("/ws/dashboard")(_ws_dashboard)
    app.websocket("/ws/intraday")(_ws_intraday)
    app.websocket("/ws/factor")(_ws_factor)
    return app


async def _fetch_source_metrics() -> str:
    async with httpx.AsyncClient(timeout=0.75) as client:
        response = await client.get("http://127.0.0.1:9108/metrics")
    response.raise_for_status()
    return response.text


async def _runtime_snapshot() -> dict[str, Any]:
    realtime_ready = False
    source_ready = False
    detail: str | None = None
    try:
        async with httpx.AsyncClient(timeout=0.75) as client:
            primary, replica, metrics = await asyncio.gather(
                client.get("http://127.0.0.1:28765/healthz"),
                client.get("http://127.0.0.1:28766/healthz"),
                client.get("http://127.0.0.1:9108/metrics"),
                return_exceptions=True,
            )
        realtime_ready = any(
            isinstance(response, httpx.Response) and response.status_code == 200
            for response in (primary, replica)
        )
        if isinstance(metrics, httpx.Response) and metrics.status_code == 200:
            source_ready = _source_metrics_ready(metrics.text)
    except (httpx.HTTPError, OSError) as error:
        detail = type(error).__name__
    ready = realtime_ready and source_ready
    return {
        "ready": ready,
        "process_ready": True,
        "data_ready": ready,
        "realtime_ready": ready,
        "status": "ready" if ready else "not_ready",
        "realtime_reason": None if ready else (detail or "realtime dependency unavailable"),
        "qmt_realtime": {
            "components": {"gateway": realtime_ready, "source": source_ready}
        },
    }


def _source_metrics_ready(metrics_text: str) -> bool:
    """Never mistake retained subscription counters for a live SDK owner."""
    identity = '{role="qmt-source",replica="owner"}'
    required = {
        "role_up",
        "telemetry_age_seconds",
        "active_subscription_count",
        "sdk_subscription_handle_count",
    }
    values: dict[str, float] = {}
    for line in metrics_text.splitlines():
        if not line.startswith("data_platform_realtime_"):
            continue
        name, separator, value = line.partition(identity + " ")
        if not separator:
            continue
        metric = name.removeprefix("data_platform_realtime_")
        if metric not in required or metric in values:
            continue
        try:
            number = float(value)
        except ValueError:
            continue
        if math.isfinite(number):
            values[metric] = number
    return (
        len(values) == len(required)
        and values["role_up"] == 1
        and 0 <= values["telemetry_age_seconds"] <= 15
        and values["active_subscription_count"] > 0
        and values["sdk_subscription_handle_count"] > 0
    )


def _factor_lab_html() -> str:
    return """<!doctype html><html lang=\"zh-CN\"><head><meta charset=\"utf-8\"><title>因子实验室</title></head><body><main><h1>因子实验室</h1><p>API 已迁移到当前数据中台；交互客户端继续使用原有 /api/v1/factor 与 /api/v1/factors 接口。</p></main></body></html>"""


async def _ws_dashboard(websocket: WebSocket) -> None:
    await websocket.accept()
    client = await asyncio.to_thread(get_client)
    symbols = ("000001.SZ", "000300.SH")
    try:
        while True:
            bars = await asyncio.to_thread(
                lambda: {
                    symbol: value
                    for symbol in symbols
                    if (value := client.get_latest_bar(symbol, "1d"))
                }
            )
            await websocket.send_text(json.dumps(bars, default=str, ensure_ascii=False))
            await asyncio.sleep(5)
    except WebSocketDisconnect:
        pass
    finally:
        await asyncio.to_thread(client.close)


def _query_values(websocket: WebSocket, name: str, default: str) -> tuple[str, ...]:
    query = websocket.url.query if hasattr(websocket.url, "query") else ""
    raw = parse_qs(query).get(name, [default])[0]
    return tuple(dict.fromkeys(item.strip() for item in raw.split(",") if item.strip()))


async def _ws_intraday(websocket: WebSocket) -> None:
    await websocket.accept()
    symbols = _query_values(websocket, "symbols", ",".join(_WATCHLIST))
    redis_client = await asyncio.to_thread(get_redis, 1.0)
    last_timestamp: dict[str, str] = {}
    try:
        while True:
            raw_values = await asyncio.to_thread(
                redis_client.mget, [f"m9:latest:{symbol}" for symbol in symbols]
            )
            changed: dict[str, Any] = {}
            for symbol, raw in zip(symbols, raw_values):
                if not raw:
                    continue
                try:
                    value = json.loads(raw)
                except (TypeError, json.JSONDecodeError):
                    continue
                timestamp = str(value.get("timestamp") or "")
                if timestamp and timestamp != last_timestamp.get(symbol):
                    changed[symbol] = value
                    last_timestamp[symbol] = timestamp
            if changed:
                await websocket.send_json(
                    {"type": "intraday_analysis", "count": len(changed), "stocks": changed}
                )
            await asyncio.sleep(3)
    except WebSocketDisconnect:
        pass
    finally:
        await asyncio.to_thread(redis_client.close)


def _factor_cycle(client: Any, factor_names: tuple[str, ...]) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    today = date.today()
    for factor_name in factor_names:
        frame = client.get_factors(date_val=today, factor_names=[factor_name])
        if frame.is_empty():
            continue
        values = {
            str(row["symbol"]): round(float(row["factor_value"]), 6)
            for row in frame.iter_rows(named=True)
            if row.get("factor_value") is not None
        }
        if values:
            result.append(
                {
                    "factor_name": factor_name,
                    "timestamp": today.isoformat(),
                    "values": values,
                }
            )
    return result


async def _ws_factor(websocket: WebSocket) -> None:
    await websocket.accept()
    names = _query_values(websocket, "factor_names", "momentum_20d")
    query = websocket.url.query if hasattr(websocket.url, "query") else ""
    source = parse_qs(query).get("source", ["db"])[0]
    if source == "mock":
        from quant.factor_platform.testing import MockDataClient

        client = await asyncio.to_thread(MockDataClient, 50)
    else:
        from quant.factor_platform.m1_http import M1HttpClient

        client = await asyncio.to_thread(M1HttpClient)
    try:
        while True:
            started = time.perf_counter()
            factor_data = await asyncio.to_thread(_factor_cycle, client, names)
            if factor_data:
                await websocket.send_json({"type": "factor_update", "data": factor_data})
            await asyncio.sleep(max(0.0, 2.0 - (time.perf_counter() - started)))
    except WebSocketDisconnect:
        pass
    finally:
        await asyncio.to_thread(client.close)


app = create_full_legacy_app()


__all__ = [
    "LEGACY_NON_L2_WS_PATHS",
    "NATIVE_REALTIME_WS_PATHS",
    "app",
    "create_full_legacy_app",
]
