"""Protocol-preserving ASGI application behind the bounded native edge."""

import asyncio
import json
from contextlib import asynccontextmanager

from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.responses import Response

from realtime.fit_archive.records import canonical
from realtime.gateway_layout import L1_RAW_PATH
from realtime.legacy_compat.full_app import create_full_legacy_app
from realtime.split_runtime.gateway import create_app
from realtime.split_runtime.gateway_service import restore_bars
from realtime.ws_gateway.security import _StaticBearerIdentityProvider


def application(runtime, bearer):
    if not isinstance(bearer, str) or not 16 <= len(bearer) <= 256 or not bearer.isascii():
        raise ValueError("explicit standalone bearer with 16–256 ASCII characters required")
    identity = _StaticBearerIdentityProvider(bearer, allow_raw=True)
    legacy = create_full_legacy_app()

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        runtime.__enter__()
        try:
            async with legacy.router.lifespan_context(legacy):
                yield
        finally:
            runtime.__exit__(None, None, None)

    cfg = runtime.cfg
    app = create_app(pool=runtime.pool, l1_symbols=cfg["l1_symbols"], l2_symbols=cfg["l2_symbols"],
                     identity_provider=identity, max_connections=cfg["max_connections"], clock=runtime.clock,
                     restore=lambda *args, **kwargs: restore_bars(cfg, runtime.backend, *args,
                                                                    **kwargs, clock=runtime.clock),
                     lifespan=lifespan, update_subscriptions=True)
    raw_alias = next(r.endpoint for r in app.routes if r.path == "/ws/quote")
    app.add_api_websocket_route(L1_RAW_PATH, raw_alias)
    limit = asyncio.Semaphore(2)
    stocks = frozenset(cfg["l2_symbols"])

    def authorize(authorization):
        if identity.authenticate(authorization, None) is None:
            raise HTTPException(401, "bearer authorization required")

    async def history(authorization, operation):
        authorize(authorization)
        if limit.locked():
            raise HTTPException(429, "history concurrency limit")
        await limit.acquire()

        def execute():
            target, store = runtime.history_connection()
            try:
                return operation(store)
            finally:
                target.close()

        task = asyncio.create_task(asyncio.to_thread(execute))
        task.add_done_callback(lambda future: (limit.release(), None if future.cancelled() else future.exception()))
        try:
            return await asyncio.shield(task)
        except ValueError as exc:
            raise HTTPException(422, "invalid archive request") from exc
        except Exception as exc:
            raise HTTPException(503, "archive query could not verify the requested snapshot") from exc

    @app.get("/api/v1/realtime/status")
    async def status(authorization: str | None = Header(default=None)):
        authorize(authorization)
        return runtime.metrics()

    @app.post("/api/v1/realtime/l2/history/snapshots")
    async def snapshot(symbol: str | None = None, day: str | None = None,
                       authorization: str | None = Header(default=None)):
        authorize(authorization)
        if symbol is not None and symbol not in stocks:
            raise HTTPException(422, "symbol is outside the archive scope")
        if day is not None:
            from datetime import date
            try:
                if date.fromisoformat(day).isoformat() != day:
                    raise ValueError()
            except ValueError as exc:
                raise HTTPException(422, "canonical trading date required") from exc
        return await history(authorization, lambda store: store.snapshot(
            profile=runtime.profile, symbol=symbol, day=day, lease_seconds=120))

    @app.get("/api/v1/realtime/l2/history/snapshots/{token}")
    async def page(token: str, table: str = "book_outputs", after: str | None = None,
                   limit: int = Query(100, ge=1, le=500), export: bool = False,
                   authorization: str | None = Header(default=None)):
        authorize(authorization)
        if len(token) != 32 or any(c not in "0123456789abcdef" for c in token):
            raise HTTPException(422, "invalid snapshot identity")
        try:
            cursor = json.loads(after) if after is not None and len(after) <= 512 else None
            if after is not None and cursor is None:
                raise ValueError()
        except ValueError as exc:
            raise HTTPException(422, "invalid cursor") from exc
        result = await history(authorization, lambda store: store.page(token, table=table, after=cursor, limit=limit))
        if export:
            body = b"".join(canonical(row) + b"\n" for row in result["rows"])
            headers = {} if result["after"] is None else {"X-QMT-Next-Cursor": canonical(result["after"]).decode()}
        else:
            body, headers = canonical(result), {}
        if len(body) > 4 * 1024 * 1024:
            raise HTTPException(413, "reduce archive page limit")
        return Response(body, headers=headers, media_type="application/x-ndjson" if export else "application/json")

    @app.delete("/api/v1/realtime/l2/history/snapshots/{token}")
    async def release(token: str, authorization: str | None = Header(default=None)):
        await history(authorization, lambda store: store.release(token))
        return Response(status_code=204)

    # Main realtime routes take precedence, then the existing compatibility and
    # research routers resolve their own request/authentication contracts.
    app.mount("/", legacy)
    return app
