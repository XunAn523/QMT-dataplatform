"""Runtime health state for the M1 Data API and quote WebSocket service."""

from __future__ import annotations

import asyncio
import os
import threading
import time
from typing import Any

from quant.shared.market_data.quote_selection import coerce_epoch_ms
from quant.shared.watchdog import WatchdogHeartbeatPublisher, WatchdogReporter


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


class DataApiHealthState:
    def __init__(
        self,
        *,
        loop_failure_samples: int | None = None,
        loop_recovery_seconds: float | None = None,
        redis_failure_samples: int | None = None,
        redis_recovery_seconds: float | None = None,
        pubsub_failure_seconds: float | None = None,
        pubsub_recovery_seconds: float | None = None,
        monotonic=time.monotonic,
    ) -> None:
        self._lock = threading.Lock()
        self.started_at = time.time()
        self.event_loop_lag_seconds = 0.0
        self.last_event_loop_sample_at = 0.0
        self.redis_ok = False
        self.last_redis_success_at = 0.0
        self.last_redis_error = "not probed"
        self.quote_connections = 0
        self.pubsub_degraded_connections = 0
        self.last_quote_delivery_at = 0.0
        self.last_quote_source_ts: Any = None
        self.last_quote_sequence: Any = None
        self.quote_progress_by_symbol: dict[str, dict[str, Any]] = {}
        self._monitor_task: asyncio.Task | None = None
        self._reporter: WatchdogReporter | None = None
        self._publisher: WatchdogHeartbeatPublisher | None = None
        self._stop = asyncio.Event()
        self._monotonic = monotonic
        self._loop_failure_samples = max(
            1,
            int(
                loop_failure_samples
                if loop_failure_samples is not None
                else _env_int("M1_API_LOOP_FAILURE_SAMPLES", 3)
            ),
        )
        self._loop_recovery_seconds = max(
            0.0,
            float(
                loop_recovery_seconds
                if loop_recovery_seconds is not None
                else _env_float("M1_API_LOOP_RECOVERY_SECONDS", 60.0)
            ),
        )
        self._redis_failure_samples = max(
            1,
            int(
                redis_failure_samples
                if redis_failure_samples is not None
                else _env_int("M1_API_REDIS_FAILURE_SAMPLES", 3)
            ),
        )
        self._redis_recovery_seconds = max(
            0.0,
            float(
                redis_recovery_seconds
                if redis_recovery_seconds is not None
                else _env_float("M1_API_REDIS_RECOVERY_SECONDS", 60.0)
            ),
        )
        self._pubsub_failure_seconds = max(
            0.0,
            float(
                pubsub_failure_seconds
                if pubsub_failure_seconds is not None
                else _env_float("M1_WS_PUBSUB_FAILURE_SECONDS", 60.0)
            ),
        )
        self._pubsub_recovery_seconds = max(
            0.0,
            float(
                pubsub_recovery_seconds
                if pubsub_recovery_seconds is not None
                else _env_float("M1_WS_PUBSUB_RECOVERY_SECONDS", 60.0)
            ),
        )
        self._loop_bad_samples = 0
        self._loop_incident_active = False
        self._loop_healthy_since: float | None = None
        self._redis_bad_samples = 0
        self._redis_incident_active = False
        self._redis_healthy_since: float | None = None
        self._pubsub_degraded_since: float | None = None
        self._pubsub_incident_active = False
        self._pubsub_healthy_since: float | None = None

    async def start(self) -> None:
        if self._monitor_task and not self._monitor_task.done():
            return
        self._stop = asyncio.Event()
        self._reporter = WatchdogReporter(component_id="m1.data_api")
        self._publisher = WatchdogHeartbeatPublisher(self._reporter, self.snapshot)
        self._publisher.start()
        self._monitor_task = asyncio.create_task(
            self._monitor(), name="m1-data-api-health-monitor"
        )

    async def stop(self) -> None:
        self._stop.set()
        if self._monitor_task:
            self._monitor_task.cancel()
            try:
                await self._monitor_task
            except asyncio.CancelledError:
                pass
        if self._publisher:
            self._publisher.stop()
        self._monitor_task = None
        self._publisher = None
        self._reporter = None

    async def _monitor(self) -> None:
        from quant.api.deps import get_redis

        interval = 1.0
        expected = asyncio.get_running_loop().time() + interval
        redis_probe_due = 0.0
        while not self._stop.is_set():
            await asyncio.sleep(interval)
            loop_now = asyncio.get_running_loop().time()
            wall_now = time.time()
            with self._lock:
                self.event_loop_lag_seconds = max(0.0, loop_now - expected)
                self.last_event_loop_sample_at = wall_now
            expected = loop_now + interval
            self._evaluate_event_loop(loop_now)
            self._evaluate_pubsub(loop_now)
            if loop_now < redis_probe_due:
                continue
            redis_probe_due = loop_now + 5.0
            try:
                rd = get_redis()
                await asyncio.wait_for(asyncio.to_thread(rd.ping), timeout=2.0)
                with self._lock:
                    self.redis_ok = True
                    self.last_redis_success_at = wall_now
                    self.last_redis_error = ""
                self._evaluate_redis(True, loop_now)
            except Exception as exc:
                with self._lock:
                    self.redis_ok = False
                    self.last_redis_error = type(exc).__name__
                self._evaluate_redis(False, loop_now, error_type=type(exc).__name__)

    def _transition(self, event_code: str, firing: bool, **kwargs) -> bool:
        reporter = self._reporter
        if reporter is None:
            return False
        try:
            return reporter.transition(
                event_code,
                firing,
                wecom_route="data",
                **kwargs,
            ) is not None
        except Exception:
            return False

    def _evaluate_event_loop(self, now: float | None = None) -> None:
        now = self._monotonic() if now is None else float(now)
        with self._lock:
            lag = float(self.event_loop_lag_seconds)
        if lag > 2.0:
            self._loop_bad_samples += 1
            self._loop_healthy_since = None
        else:
            self._loop_bad_samples = 0

        if self._loop_bad_samples >= self._loop_failure_samples:
            self._loop_incident_active = True
        if self._loop_incident_active:
            if lag > 2.0:
                self._transition(
                    "m1.ws.event_loop_lag",
                    True,
                    severity="critical",
                    summary="M1 WebSocket 事件循环持续阻塞",
                    scope={"service": "m1.data_api"},
                    evidence={
                        "lag_seconds": round(lag, 6),
                        "consecutive_samples": self._loop_bad_samples,
                    },
                    impact="REST/WS 连接可能仍在但业务消息无法及时处理。",
                )
                return
            if lag >= 0.5:
                self._loop_healthy_since = None
                return
            if self._loop_healthy_since is None:
                self._loop_healthy_since = now
            stable = now - self._loop_healthy_since
            if stable >= self._loop_recovery_seconds and self._transition(
                "m1.ws.event_loop_lag",
                False,
                severity="critical",
                summary="M1 WebSocket 事件循环延迟已稳定恢复",
                scope={"service": "m1.data_api"},
                evidence={"lag_seconds": round(lag, 6), "stable_seconds": round(stable, 3)},
            ):
                self._loop_incident_active = False
                self._loop_healthy_since = None

    def _evaluate_redis(
        self,
        healthy: bool,
        now: float | None = None,
        *,
        error_type: str = "",
    ) -> None:
        now = self._monotonic() if now is None else float(now)
        if healthy:
            self._redis_bad_samples = 0
        else:
            self._redis_bad_samples += 1
            self._redis_healthy_since = None
        if self._redis_bad_samples >= self._redis_failure_samples:
            self._redis_incident_active = True
        if not self._redis_incident_active:
            return
        if not healthy:
            self._transition(
                "m1.api.redis_unavailable",
                True,
                severity="critical",
                summary="M1 Data API Redis 连续探测失败",
                scope={"dependency": "redis"},
                evidence={
                    "consecutive_failures": self._redis_bad_samples,
                    "error_type": error_type or "unknown",
                },
                impact="行情 REST/WS 无法取得或推进实时数据。",
            )
            return
        if self._redis_healthy_since is None:
            self._redis_healthy_since = now
        stable = now - self._redis_healthy_since
        if stable >= self._redis_recovery_seconds and self._transition(
            "m1.api.redis_unavailable",
            False,
            severity="critical",
            summary="M1 Data API Redis 探测已稳定恢复",
            scope={"dependency": "redis"},
            evidence={"stable_seconds": round(stable, 3)},
        ):
            self._redis_incident_active = False
            self._redis_healthy_since = None

    def _evaluate_pubsub(self, now: float | None = None) -> None:
        now = self._monotonic() if now is None else float(now)
        with self._lock:
            degraded = int(self.pubsub_degraded_connections)
            connections = int(self.quote_connections)
        if degraded > 0:
            if self._pubsub_degraded_since is None:
                self._pubsub_degraded_since = now
            self._pubsub_healthy_since = None
            degraded_for = now - self._pubsub_degraded_since
            if degraded_for >= self._pubsub_failure_seconds:
                self._pubsub_incident_active = True
                self._transition(
                    "m1.ws.pubsub_degraded",
                    True,
                    severity="warning",
                    summary="M1 WS Redis PubSub 持续降级为快照轮询",
                    scope={"endpoint": "/ws/quote"},
                    evidence={
                        "degraded_connections": degraded,
                        "quote_connections": connections,
                        "degraded_seconds": round(degraded_for, 3),
                    },
                    impact="实时行情仍可用，但延迟和 Redis 读取负载可能上升。",
                )
            return
        self._pubsub_degraded_since = None
        if not self._pubsub_incident_active:
            return
        if self._pubsub_healthy_since is None:
            self._pubsub_healthy_since = now
        stable = now - self._pubsub_healthy_since
        if stable >= self._pubsub_recovery_seconds and self._transition(
            "m1.ws.pubsub_degraded",
            False,
            severity="warning",
            summary="M1 WS Redis PubSub 已稳定恢复",
            scope={"endpoint": "/ws/quote"},
            evidence={"stable_seconds": round(stable, 3)},
        ):
            self._pubsub_incident_active = False
            self._pubsub_healthy_since = None

    def quote_connected(self) -> None:
        with self._lock:
            self.quote_connections += 1

    def quote_disconnected(self, *, degraded: bool = False) -> None:
        with self._lock:
            self.quote_connections = max(0, self.quote_connections - 1)
            if degraded:
                self.pubsub_degraded_connections = max(
                    0, self.pubsub_degraded_connections - 1
                )

    def set_pubsub_degraded(self, degraded: bool) -> None:
        with self._lock:
            if degraded:
                self.pubsub_degraded_connections += 1
            else:
                self.pubsub_degraded_connections = max(
                    0, self.pubsub_degraded_connections - 1
                )

    def observe_quote(
        self,
        *,
        symbol: Any = None,
        event_type: str = "orderbook",
        selected_source: Any = None,
        source_state: Any = None,
        market_phase: Any = None,
        source_ts_ms: Any = None,
        delivery_ts_ms: Any = None,
        producer_epoch: Any = None,
        sequence: Any = None,
        stale: Any = None,
        freshness_ttl_ms: Any = None,
        source_ts: Any = None,
    ) -> None:
        """Record selected progress without conflating delivery and source time.

        ``source_ts`` remains as a compatibility alias for existing callers.
        Per-symbol state is capability evidence only; a stale symbol never makes
        the Data API process itself not-ready.
        """
        source_value = source_ts_ms if source_ts_ms is not None else source_ts
        normalized_source_ms = coerce_epoch_ms(source_value)
        try:
            delivery_value = int(delivery_ts_ms or time.time() * 1_000)
        except (TypeError, ValueError):
            delivery_value = int(time.time() * 1_000)
        symbol_value = str(symbol or "").strip()
        with self._lock:
            self.last_quote_delivery_at = time.time()
            if source_value is not None:
                self.last_quote_source_ts = source_value
            if sequence is not None:
                self.last_quote_sequence = sequence
            if symbol_value:
                self.quote_progress_by_symbol[symbol_value] = {
                    "symbol": symbol_value,
                    "event_type": str(event_type or "orderbook"),
                    "selected_source": str(selected_source or "NONE"),
                    "source_state": str(source_state or "NO_FRESH_SOURCE"),
                    "market_phase": str(market_phase or "OPEN").upper(),
                    "source_ts_ms": normalized_source_ms,
                    "delivery_ts_ms": delivery_value,
                    "producer_epoch": str(producer_epoch or ""),
                    "sequence": sequence,
                    "stale": bool(stale) if stale is not None else normalized_source_ms is None,
                    "freshness_ttl_ms": int(freshness_ttl_ms or 0),
                }

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            now = time.time()
            now_ms = int(now * 1_000)
            loop_sample_age = (
                now - self.last_event_loop_sample_at
                if self.last_event_loop_sample_at
                else None
            )
            quote_age = (
                now - self.last_quote_delivery_at if self.last_quote_delivery_at else None
            )
            ready = (
                self.redis_ok
                and loop_sample_age is not None
                and loop_sample_age < 5.0
                and self.event_loop_lag_seconds < 2.0
            )
            quote_rows: list[dict[str, Any]] = []
            for item in self.quote_progress_by_symbol.values():
                row = dict(item)
                source_ts_ms = row.get("source_ts_ms")
                source_age_ms = (
                    max(0, now_ms - int(source_ts_ms)) if source_ts_ms else None
                )
                ttl_ms = int(row.get("freshness_ttl_ms") or 0)
                stale = bool(row.get("stale")) or source_ts_ms is None
                market_live = str(row.get("market_phase") or "OPEN").upper() in {
                    "OPEN", "CONTINUOUS", "AUCTION", "CLOSING_AUCTION",
                }
                if (
                    market_live
                    and ttl_ms > 0
                    and source_age_ms is not None
                    and source_age_ms > ttl_ms
                ):
                    stale = True
                row["source_age_ms"] = source_age_ms
                row["delivery_age_ms"] = max(
                    0, now_ms - int(row.get("delivery_ts_ms") or now_ms)
                )
                row["stale"] = stale
                quote_rows.append(row)
            fresh_l2 = [
                row for row in quote_rows
                if row["selected_source"] == "L2" and not row["stale"]
            ]
            fresh_l1 = [
                row for row in quote_rows
                if row["selected_source"] == "L1" and not row["stale"]
            ]
            degraded_symbols = sorted(
                row["symbol"] for row in quote_rows if row["stale"]
            )
            return {
                "status": "ready" if ready else "not_ready",
                "ready": ready,
                "uptime_seconds": max(0.0, now - self.started_at),
                "threads": {
                    "event_loop_monitor": bool(
                        self._monitor_task and not self._monitor_task.done()
                    )
                },
                "progress": {
                    "last_quote_delivery_at": self.last_quote_delivery_at,
                    "last_quote_delivery_age_seconds": quote_age,
                    "last_quote_source_ts": self.last_quote_source_ts,
                    "last_quote_sequence": self.last_quote_sequence,
                    "quote_symbols": {
                        row["symbol"]: row for row in quote_rows
                    },
                },
                "process_ready": ready,
                "capabilities": {
                    "l2_realtime": {
                        "ready": bool(fresh_l2),
                        "fresh_symbols": len(fresh_l2),
                        "symbols": sorted(row["symbol"] for row in fresh_l2),
                    },
                    "l1_fallback": {
                        "ready": bool(fresh_l1),
                        "fresh_symbols": len(fresh_l1),
                        "symbols": sorted(row["symbol"] for row in fresh_l1),
                    },
                    "selected_quote": {
                        "ready_symbols": len(quote_rows) - len(degraded_symbols),
                        "degraded_symbols": degraded_symbols,
                    },
                },
                "redis": {
                    "ok": self.redis_ok,
                    "last_success_at": self.last_redis_success_at,
                    "error": self.last_redis_error,
                },
                "event_loop": {
                    "lag_seconds": self.event_loop_lag_seconds,
                    "last_sample_age_seconds": loop_sample_age,
                },
                "websocket": {
                    "quote_connections": self.quote_connections,
                    "pubsub_degraded_connections": self.pubsub_degraded_connections,
                },
            }


data_api_health = DataApiHealthState()


__all__ = ["DataApiHealthState", "data_api_health"]
