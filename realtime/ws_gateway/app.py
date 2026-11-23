"""FastAPI WebSocket gateway with fixed paths and source-bound subscriptions."""

from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from collections import deque
from time import monotonic, perf_counter_ns, time_ns
from typing import Any, Callable, Mapping

from fastapi import FastAPI, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse

from realtime.providers.callback_adapter import ProviderAdapterError
from realtime.consumer.raw_binary import encode_raw_binary_frame
from realtime.providers.ws_test_source import (
    WsTestSourceError,
    WsTestSourceRegistry,
    test_source_rejection,
)
from realtime.poller_owner.runtime_mode import (
    RuntimeMode,
    StartRequest,
    validate_start_request,
)
from realtime.streaming.contracts import (
    FeedKind,
    RealtimeContractError,
    StreamKind,
    SubscriptionRequest,
)
from realtime.streaming.service import RealtimeService
from realtime.ws_gateway.security import (
    ConnectionLimiter,
    GatewayAuditRecord,
    GatewayAuditSink,
    GatewayPrincipal,
    GatewaySecurityError,
    InMemoryGatewayAuditSink,
    PublicWsSecurityPolicy,
    sanitized_reason,
)
from realtime.ws_gateway.token_renewal import (
    MtlsTokenRenewalService,
    TokenRenewalError,
)


_STAGE7_SLOW_CONSUMER_HEADER = "x-stage7-slow-consumer-delay-ms"
_STAGE7_SLOW_CONSUMER_CAPACITY = 32


def _finish_background_wait(task: asyncio.Task[Any]) -> None:
    """Retrieve disconnect errors even when ASGI cancellation wins the race."""
    if not task.cancelled():
        task.exception()


async def _bounded_send_json(
    websocket: WebSocket,
    message: object,
    security_policy: PublicWsSecurityPolicy | None,
) -> None:
    timeout = 10.0 if security_policy is None else security_policy.send_timeout_seconds
    rendered = json.dumps(
        message,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
    )
    async with asyncio.timeout(timeout):
        await websocket.send_text(rendered)


async def _bounded_send_encoded(
    websocket: WebSocket,
    message: str | bytes,
    security_policy: PublicWsSecurityPolicy | None,
    before_send: Callable[[int], None] | None = None,
) -> None:
    timeout = 10.0 if security_policy is None else security_policy.send_timeout_seconds
    if before_send is not None:
        before_send(perf_counter_ns())
    send = (
        websocket.send_bytes(message)
        if isinstance(message, bytes)
        else websocket.send_text(message)
    )
    async with asyncio.timeout(timeout):
        await send


async def _close_for_resync(websocket: WebSocket, policy: PublicWsSecurityPolicy | None) -> None:
    timeout = 10.0 if policy is None else policy.send_timeout_seconds
    async with asyncio.timeout(timeout):
        await websocket.close(code=1013, reason="stream resync required")


def _encode_outbound(
    message: Mapping[str, Any], request: SubscriptionRequest
) -> str | bytes:
    if (
        request.stream is StreamKind.RAW
        and request.encoding == "binary"
        and message.get("event_type") == "raw.frame"
    ):
        return encode_raw_binary_frame(message)
    public_message = {
        key: value for key, value in message.items() if not key.startswith("_")
    }
    return json.dumps(
        public_message,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
    )


def _stage7_send_delay_seconds(
    *, runtime_mode: RuntimeMode, client_host: str | None, header_value: str | None
) -> float:
    """Return a bounded replay-only delay used to prove consumer isolation.

    This hook is deliberately unavailable in production and from non-loopback
    peers.  It delays only the connection coroutine; upstream publication and
    every other consumer continue independently.
    """
    if (
        runtime_mode is not RuntimeMode.REPLAY
        or client_host not in {"127.0.0.1", "::1"}
        or header_value is None
    ):
        return 0.0
    try:
        delay_ms = int(header_value)
    except ValueError:
        return 0.0
    if not 1 <= delay_ms <= 1_000:
        return 0.0
    return delay_ms / 1_000


def _stage7_subscription_capacity(*, current: int, send_delay: float) -> int:
    """Make the replay-only slow-consumer fault deterministic across hosts."""
    return min(current, _STAGE7_SLOW_CONSUMER_CAPACITY) if send_delay else current


def _as_text_tuple(value: object, field_name: str) -> tuple[str, ...]:
    if not isinstance(value, list) or not value or any(not isinstance(item, str) for item in value):
        raise RealtimeContractError(f"{field_name} must be a non-empty list of text")
    return tuple(value)


def parse_subscribe(message: object, expected_stream: StreamKind) -> SubscriptionRequest:
    """Accept only the stable client subscription fields for one fixed path."""
    if not isinstance(message, dict) or message.get("op") != "subscribe":
        raise RealtimeContractError("first WebSocket message must be subscribe")
    if message.get("stream") != expected_stream.value:
        raise RealtimeContractError("stream does not match WebSocket path")
    source_id = message.get("source_id")
    if not isinstance(source_id, str):
        raise RealtimeContractError("source_id must be text")
    symbols = _as_text_tuple(message.get("symbols"), "symbols")
    allowed = {
        "op",
        "request_id",
        "source_id",
        "stream",
        "symbols",
        "feeds",
        "depth",
        "periods",
        "resume_from",
        "encoding",
    }
    unexpected = set(message) - allowed
    if unexpected:
        raise RealtimeContractError(f"unsupported subscription fields: {', '.join(sorted(unexpected))}")
    resume_from = message.get("resume_from")
    if resume_from is not None and (not isinstance(resume_from, str) or not resume_from.strip()):
        raise RealtimeContractError("resume_from must be non-empty text")
    request_id = message.get("request_id")
    if request_id is not None and (
        not isinstance(request_id, str) or not request_id.strip() or len(request_id) > 128
    ):
        raise RealtimeContractError("request_id must be 1..128 characters")
    if expected_stream is StreamKind.RAW:
        if "depth" in message or "periods" in message:
            raise RealtimeContractError("raw subscription accepts only feeds")
        feeds_value = _as_text_tuple(message.get("feeds"), "feeds")
        try:
            feeds = tuple(FeedKind(feed) for feed in feeds_value)
        except ValueError as error:
            raise RealtimeContractError("feeds contains unsupported feed_kind") from error
        encoding = message.get("encoding", "json")
        if encoding not in {"json", "binary"}:
            raise RealtimeContractError("raw encoding must be json or binary")
        return SubscriptionRequest(
            source_id=source_id,
            stream=expected_stream,
            symbols=symbols,
            feeds=feeds,
            resume_from=resume_from,
            encoding=encoding,
            request_id=request_id,
        )
    if "encoding" in message:
        raise RealtimeContractError("only raw subscription accepts encoding")
    if expected_stream is StreamKind.L2_BOOK:
        if "feeds" in message or "periods" in message:
            raise RealtimeContractError("l2-book subscription accepts only depth")
        depth = message.get("depth")
        if depth != 10:
            raise RealtimeContractError("l2-book depth must equal 10")
        return SubscriptionRequest(
            source_id=source_id,
            stream=expected_stream,
            symbols=symbols,
            depth=depth,
            resume_from=resume_from,
            request_id=request_id,
        )
    if "feeds" in message or "depth" in message:
        raise RealtimeContractError("bars subscription accepts only periods")
    periods = _as_text_tuple(message.get("periods"), "periods")
    return SubscriptionRequest(
        source_id=source_id,
        stream=expected_stream,
        symbols=symbols,
        periods=periods,
        resume_from=resume_from,
        request_id=request_id,
    )


def create_app(
    service: RealtimeService,
    *,
    test_source_registry: WsTestSourceRegistry | None = None,
    runtime_mode: RuntimeMode = RuntimeMode.DISABLED,
    owner_guard_passed: bool = False,
    security_policy: PublicWsSecurityPolicy | None = None,
    audit_sink: GatewayAuditSink | None = None,
    metrics_provider: Callable[[], str] | None = None,
    health_metadata: Mapping[str, str] | None = None,
    token_renewal_service: MtlsTokenRenewalService | None = None,
    stream_route: str | None = None,
    book_send_observer: Callable[[Mapping[str, Any], int], None] | None = None,
) -> FastAPI:
    """Create the gateway; the caller owns all source adapters and processing workers."""
    validate_start_request(
        StartRequest(
            mode=runtime_mode,
            requests_test_source_ws=test_source_registry is not None,
            requests_production_listener=runtime_mode is RuntimeMode.PRODUCTION,
            owner_guard_passed=owner_guard_passed,
        )
    )
    if runtime_mode is RuntimeMode.PRODUCTION:
        if security_policy is None:
            raise GatewaySecurityError("production public WS requires a security policy")
        if not security_policy.tls_terminated:
            raise GatewaySecurityError("production public WS requires declared TLS termination")
    normalized_health = dict(health_metadata or {})
    if any(
        key not in {"deployment_color", "release_commit", "replica"}
        or not isinstance(value, str)
        or not value
        or len(value) > 128
        for key, value in normalized_health.items()
    ):
        raise GatewaySecurityError("gateway health metadata is invalid")
    app = FastAPI(title="Data Platform Realtime WebSocket")
    app.state.book_observer_errors = 0
    audits = audit_sink or InMemoryGatewayAuditSink()
    limiter = ConnectionLimiter(
        security_policy.max_connections if security_policy is not None else 1_000_000
    )

    if token_renewal_service is not None:
        @app.post("/auth/token/refresh", include_in_schema=False)
        async def refresh_access_token(request: Request) -> Response:
            subject = request.headers.get("x-client-cert-subject")
            try:
                renewed = await asyncio.to_thread(token_renewal_service.issue, subject)
            except TokenRenewalError:
                audits.record(
                    GatewayAuditRecord(
                        action="token_refresh",
                        source_id=None,
                        stream="auth",
                        occurred_at_utc_ns=time_ns(),
                        outcome="rejected",
                        reason="unauthorized",
                    )
                )
                return JSONResponse(
                    {"error": "token renewal denied"},
                    status_code=403,
                    headers={"Cache-Control": "no-store", "Pragma": "no-cache"},
                )
            audits.record(
                GatewayAuditRecord(
                    action="token_refresh",
                    source_id=None,
                    stream="auth",
                    occurred_at_utc_ns=time_ns(),
                    outcome="accepted",
                    principal_id=subject[3:] if subject and subject.startswith("CN=") else None,
                )
            )
            return JSONResponse(
                {
                    "access_token": renewed.access_token,
                    "token_type": "Bearer",
                    "expires_in": renewed.expires_in_seconds,
                    "expires_at": renewed.expires_at_epoch,
                },
                headers={"Cache-Control": "no-store", "Pragma": "no-cache"},
            )

    def audit(
        *,
        action: str,
        stream: StreamKind,
        source_id: str | None,
        outcome: str,
        reason: str | None = None,
        principal_id: str | None = None,
    ) -> None:
        audits.record(
            GatewayAuditRecord(
                action=action,
                source_id=source_id,
                stream=stream.value,
                occurred_at_utc_ns=time_ns(),
                outcome=outcome,
                reason=reason,
                principal_id=principal_id,
            )
        )

    def add_stream(path: str, expected_stream: StreamKind) -> None:
        @app.websocket(path)
        async def serve(websocket: WebSocket) -> None:
            await websocket.accept()
            client_host = None if websocket.client is None else websocket.client.host
            stage7_send_delay = _stage7_send_delay_seconds(
                runtime_mode=runtime_mode,
                client_host=client_host,
                header_value=websocket.headers.get(_STAGE7_SLOW_CONSUMER_HEADER),
            )
            subscription_id: str | None = None
            receive_task: asyncio.Task[Any] | None = None
            connection_acquired = False
            request: SubscriptionRequest | None = None
            principal: GatewayPrincipal | None = None
            try:
                if security_policy is not None:
                    principal = security_policy.authenticate(
                        websocket.headers.get("authorization"),
                        websocket.headers.get("x-client-cert-subject"),
                    )
                if security_policy is not None and principal is None:
                    audit(
                        action="connect",
                        stream=expected_stream,
                        source_id=None,
                        outcome="rejected",
                        reason="unauthorized",
                    )
                    await _bounded_send_json(
                        websocket,
                        {
                            "event_type": "control.rejected",
                            "event_id": "rejected",
                            "subscription_id": None,
                            "source_id": None,
                            "stream": expected_stream.value,
                            "published_at_utc_ns": time_ns(),
                            "payload": {"reason": "public WS unauthorized"},
                        },
                        security_policy,
                    )
                    await websocket.close(code=4403)
                    return
                if not limiter.acquire():
                    audit(
                        action="connect",
                        stream=expected_stream,
                        source_id=None,
                        outcome="rejected",
                        reason="connection_quota_exceeded",
                    )
                    await websocket.close(code=4429)
                    return
                connection_acquired = True
                subscribe_timeout = (
                    10.0
                    if security_policy is None
                    else security_policy.subscribe_timeout_seconds
                )
                try:
                    first_message = await asyncio.wait_for(
                        websocket.receive_json(), timeout=subscribe_timeout
                    )
                except TimeoutError:
                    await _bounded_send_json(
                        websocket,
                        {
                            "event_type": "control.rejected",
                            "event_id": "rejected",
                            "subscription_id": None,
                            "source_id": None,
                            "stream": expected_stream.value,
                            "published_at_utc_ns": time_ns(),
                            "payload": {"reason": "subscribe_timeout"},
                        },
                        security_policy,
                    )
                    await websocket.close(code=4408, reason="subscribe timeout")
                    return
                request = parse_subscribe(first_message, expected_stream)
                if security_policy is not None:
                    security_policy.validate_request(request, principal)
                    if request.resume_from is not None:
                        assert principal is not None
                        request = replace(
                            request,
                            resume_from=security_policy.verify_resume_token(
                                request.resume_from,
                                principal=principal,
                                source_id=request.source_id,
                                stream=request.stream,
                            ),
                        )
                subscription = service.subscribe(request)
                subscription.capacity = _stage7_subscription_capacity(
                    current=subscription.capacity,
                    send_delay=stage7_send_delay,
                )
                subscription_id = subscription.subscription_id
                subscribed_message = service.hub.subscribed_message(subscription, time_ns())
                await _bounded_send_json(websocket, subscribed_message, security_policy)
                audit(
                    action="subscribe",
                    stream=expected_stream,
                    source_id=request.source_id,
                    outcome="accepted",
                    principal_id=None if principal is None else principal.principal_id,
                )
                receive_task = asyncio.create_task(websocket.receive_json())
                last_heartbeat = monotonic()
                byte_window: deque[tuple[float, int]] = deque()
                byte_window_total = 0
                sent_since_yield = 0
                while True:
                    if sent_since_yield >= 64:
                        await asyncio.sleep(0)
                        sent_since_yield = 0
                    # Drain an already available message directly. Waiting on
                    # two newly scheduled Tasks per frame dominates fast sends.
                    event = None if receive_task.done() else subscription.try_next_message()
                    if event is None and not receive_task.done():
                        next_event_task = asyncio.create_task(subscription.next_message_async(0.25))
                        try:
                            await asyncio.wait(
                                {receive_task, next_event_task},
                                return_when=asyncio.FIRST_COMPLETED,
                            )
                            if not receive_task.done():
                                event = next_event_task.result()
                        finally:
                            if not next_event_task.done():
                                next_event_task.cancel()
                            next_event_task.add_done_callback(_finish_background_wait)
                    if receive_task.done():
                        message = receive_task.result()
                        if not isinstance(message, dict) or message.get("op") != "unsubscribe":
                            await _bounded_send_json(
                                websocket,
                                {
                                    "event_type": "control.rejected",
                                    "event_id": f"{subscription_id}:rejected",
                                    "subscription_id": subscription_id,
                                    "source_id": request.source_id,
                                    "stream": request.stream.value,
                                    "published_at_utc_ns": time_ns(),
                                    "payload": {"reason": "connection accepts only unsubscribe after subscribe"},
                                },
                                security_policy,
                            )
                            receive_task = asyncio.create_task(websocket.receive_json())
                            continue
                        await _bounded_send_json(
                            websocket,
                            {
                                "event_type": "control.subscription_ended",
                                "event_id": f"{subscription_id}:ended",
                                "subscription_id": subscription_id,
                                "source_id": request.source_id,
                                "stream": request.stream.value,
                                "published_at_utc_ns": time_ns(),
                                "payload": {"reason": "consumer_unsubscribe"},
                            },
                            security_policy,
                        )
                        return
                    if event is not None:
                        if stage7_send_delay:
                            await asyncio.sleep(stage7_send_delay)
                        if (
                            security_policy is not None
                            and security_policy.resume_secret is not None
                            and isinstance(
                                event.get("payload", {}).get("source_generation"),
                                int,
                            )
                        ):
                            assert principal is not None
                            event = dict(event)
                            event["resume_token"] = security_policy.issue_resume_token(
                                principal=principal,
                                source_id=request.source_id,
                                stream=request.stream,
                                event_id=str(event["event_id"]),
                                source_generation=event.get("payload", {}).get(
                                    "source_generation"
                                ),
                            )
                        rendered = _encode_outbound(event, request)
                        if security_policy is not None:
                            encoded_size = len(
                                rendered
                                if isinstance(rendered, bytes)
                                else rendered.encode("utf-8")
                            )
                            now = monotonic()
                            while byte_window and now - byte_window[0][0] >= 1.0:
                                _, expired_size = byte_window.popleft()
                                byte_window_total -= expired_size
                            if encoded_size > security_policy.max_message_bytes:
                                await _bounded_send_json(
                                    websocket,
                                    {
                                        "event_type": "control.resync_required",
                                        "event_id": f"{subscription_id}:resync",
                                        "subscription_id": subscription_id,
                                        "source_id": request.source_id,
                                        "stream": request.stream.value,
                                        "published_at_utc_ns": time_ns(),
                                        "payload": {"reason": "output_message_too_large"},
                                    },
                                    security_policy,
                                )
                                await _close_for_resync(websocket, security_policy)
                                return
                            if (
                                byte_window_total + encoded_size
                                > security_policy.max_bytes_per_second
                            ):
                                await _bounded_send_json(
                                    websocket,
                                    {
                                        "event_type": "control.resync_required",
                                        "event_id": f"{subscription_id}:resync",
                                        "subscription_id": subscription_id,
                                        "source_id": request.source_id,
                                        "stream": request.stream.value,
                                        "published_at_utc_ns": time_ns(),
                                        "payload": {"reason": "output_rate_quota_exceeded"},
                                    },
                                    security_policy,
                                )
                                await _close_for_resync(websocket, security_policy)
                                return
                            byte_window.append((now, encoded_size))
                            byte_window_total += encoded_size
                        before_send = None
                        if (book_send_observer is not None and request.stream is StreamKind.L2_BOOK
                                and event.get("event_type") == "l2.book"):
                            def before_send(timestamp):
                                try:
                                    book_send_observer(event, timestamp)
                                except Exception:
                                    # Timing failures must not break market delivery.
                                    app.state.book_observer_errors += 1
                        await _bounded_send_encoded(websocket, rendered, security_policy, before_send)
                        sent_since_yield += 1
                        if event.get("event_type") == "control.resync_required" and subscription.needs_resync:
                            # A terminal queue overflow no longer accepts data.
                            # Do not leave a heartbeat-only connection looking live.
                            await _close_for_resync(websocket, security_policy)
                            return
                        last_heartbeat = monotonic()
                    elif security_policy is not None and (
                        monotonic() - last_heartbeat >= security_policy.heartbeat_interval_seconds
                    ):
                        await _bounded_send_json(
                            websocket,
                            {
                                "event_type": "control.heartbeat",
                                "event_id": f"{subscription_id}:heartbeat",
                                "subscription_id": subscription_id,
                                "source_id": request.source_id,
                                "stream": request.stream.value,
                                "published_at_utc_ns": time_ns(),
                                "payload": {},
                            },
                            security_policy,
                        )
                        last_heartbeat = monotonic()
            except (GatewaySecurityError, RealtimeContractError) as error:
                reason = sanitized_reason(error)
                audit(
                    action="subscribe",
                    stream=expected_stream,
                    source_id=None if request is None else request.source_id,
                    outcome="rejected",
                    reason=reason,
                    principal_id=None if principal is None else principal.principal_id,
                )
                await _bounded_send_json(
                    websocket,
                    {
                        "event_type": "control.rejected",
                        "event_id": "rejected",
                        "subscription_id": None,
                        "source_id": None,
                        "stream": expected_stream.value,
                        "published_at_utc_ns": time_ns(),
                        "payload": {"reason": reason},
                    },
                    security_policy,
                )
            except WebSocketDisconnect:
                pass
            finally:
                if receive_task is not None and not receive_task.done():
                    receive_task.cancel()
                if receive_task is not None:
                    receive_task.add_done_callback(_finish_background_wait)
                if subscription_id is not None:
                    service.unsubscribe(subscription_id)
                    audit(
                        action="disconnect",
                        stream=expected_stream,
                        source_id=None if request is None else request.source_id,
                        outcome="closed",
                        principal_id=None if principal is None else principal.principal_id,
                    )
                if connection_acquired:
                    limiter.release()

    routes = {"/ws/raw": StreamKind.RAW, "/ws/l2-book": StreamKind.L2_BOOK,
              "/ws/bars": StreamKind.BARS}
    if stream_route is not None and stream_route not in routes:
        raise ValueError("unsupported isolated stream route")
    for path, stream in routes.items():
        if stream_route is None or path == stream_route:
            add_stream(path, stream)

    if metrics_provider is not None:
        @app.get("/healthz")
        async def healthz() -> dict[str, str]:
            return {"status": "ready", **normalized_health}

        @app.get("/metrics")
        async def metrics() -> Response:
            return Response(metrics_provider(), media_type="text/plain; version=0.0.4")

    if test_source_registry is not None:
        @app.websocket("/internal/test/ws-source/{source_id}")
        async def serve_test_source(websocket: WebSocket, source_id: str) -> None:
            """Replace an SDK callback transport only in an explicitly built test app."""
            await websocket.accept()
            if not test_source_registry.authorized(websocket.headers.get("x-test-source-token")):
                await websocket.send_json(test_source_rejection(source_id, "test source unauthorized"))
                await websocket.close(code=4403)
                return
            try:
                try:
                    ready = test_source_registry.source_ready_message(source_id)
                except WsTestSourceError as error:
                    await websocket.send_json(test_source_rejection(source_id, str(error)))
                    await websocket.close(code=4404)
                    return
                await websocket.send_json(ready)
                while True:
                    message = await websocket.receive_json()
                    try:
                        accepted = test_source_registry.accept_message(source_id, message)
                    except (ProviderAdapterError, RealtimeContractError, WsTestSourceError) as error:
                        await websocket.send_json(test_source_rejection(source_id, str(error)))
                        continue
                    await websocket.send_json(accepted)
            except WebSocketDisconnect:
                pass

    return app
