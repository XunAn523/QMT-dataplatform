"""QMT poller health snapshots and non-blocking watchdog heartbeats.

This module deliberately does not import ``xtquant``.  It turns state already
owned by the poller into a small heartbeat payload and delegates persistence
and notification to :class:`quant.shared.watchdog.WatchdogReporter`.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any, Callable

logger = logging.getLogger(__name__)

QMT_WATCHDOG_COMPONENT = "m1.qmt_poller"
QMT_WATCHDOG_KEY_TEMPLATE = "watchdog:heartbeat:{environment}:m1.qmt_poller"


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _safe_age(now: float, value: float | None) -> float | None:
    if value is None:
        return None
    return round(max(0.0, now - value), 3)


def _exception_name(error: BaseException | None) -> str:
    return type(error).__name__ if error is not None else ""


def _env_int(name: str, default: int) -> int:
    value = os.getenv(name)
    if value is None or value == "":
        return default
    try:
        return int(value)
    except ValueError:
        logger.warning("Invalid integer env %s=%r, using %d", name, value, default)
        return default


def _env_float(name: str, default: float) -> float:
    value = os.getenv(name)
    if value is None or value == "":
        return default
    try:
        return float(value)
    except ValueError:
        logger.warning("Invalid float env %s=%r, using %s", name, value, default)
        return default


class NullWatchdogReporter:
    """No-op reporter used when watchdog setup is unavailable.

    QMT data collection and its cleanup/restart path must remain operational
    even when the shared watchdog package or Redis is unavailable.
    """

    def heartbeat(self, *, threads=None, progress=None, details=None) -> bool:
        return False

    def transition(self, *args, **kwargs) -> bool:
        return False

    def health_snapshot(self) -> dict[str, Any]:
        return {}

    def close(self) -> None:
        return None


def create_qmt_watchdog_reporter(
    environment: str,
    *,
    redis_client=None,
    heartbeat_ttl_seconds: int = 20,
):
    """Best-effort construction of the shared reporter.

    The fallback signatures keep this data-plane integration compatible with
    older deployments while the shared watchdog module is rolled out.  A
    reporter construction failure is observable in logs but never prevents
    the QMT poller from starting or recovering.
    """

    try:
        from quant.shared.watchdog import WatchdogReporter
    except Exception:
        logger.warning("QMT watchdog reporter unavailable; heartbeats disabled", exc_info=True)
        return NullWatchdogReporter()

    base = {
        "component_id": QMT_WATCHDOG_COMPONENT,
        "environment": environment,
        "heartbeat_ttl_seconds": int(heartbeat_ttl_seconds),
    }
    candidates = []
    if redis_client is not None:
        candidates.append({**base, "redis_client": redis_client})
        candidates.append({**base, "redis": redis_client})
    candidates.extend(
        [
            base,
            {
                "component": QMT_WATCHDOG_COMPONENT,
                "env": environment,
                "heartbeat_ttl_seconds": int(heartbeat_ttl_seconds),
            },
        ]
    )
    last_type_error: TypeError | None = None
    for kwargs in candidates:
        try:
            return WatchdogReporter(**kwargs)
        except TypeError as exc:
            last_type_error = exc
        except Exception:
            logger.warning("QMT watchdog reporter initialization failed", exc_info=True)
            return NullWatchdogReporter()
    logger.warning("QMT watchdog reporter signature is incompatible: %s", last_type_error)
    return NullWatchdogReporter()


def safe_watchdog_transition(reporter, **kwargs) -> bool:
    """Emit one incident transition without affecting the data path."""

    if reporter is None:
        return False
    try:
        return bool(reporter.transition(**kwargs))
    except Exception:
        logger.warning(
            "QMT watchdog transition failed: event_code=%s firing=%s",
            kwargs.get("event_code"),
            kwargs.get("firing"),
            exc_info=True,
        )
        return False


def safe_watchdog_close(reporter) -> None:
    if reporter is None:
        return
    try:
        reporter.close()
    except Exception:
        logger.warning("QMT watchdog reporter close failed", exc_info=True)


class QmtCallbackMonitor:
    """Measure native callback latency and failures without doing any I/O."""

    def __init__(
        self,
        monotonic: Callable[[], float] = time.monotonic,
        *,
        error_window_seconds: float = 60.0,
        max_error_samples: int = 4096,
    ):
        self._monotonic = monotonic
        self._error_window_seconds = max(1.0, float(error_window_seconds))
        self._max_error_samples = max(1, int(max_error_samples))
        self._lock = threading.Lock()
        self._next_token = 0
        self._active: dict[int, tuple[float, str]] = {}
        self._errors: deque[tuple[float, str, str]] = deque()
        self._completion_count = 0

    def begin(self, callback_name: str = "native_l2") -> int:
        now = self._monotonic()
        with self._lock:
            self._next_token += 1
            token = self._next_token
            self._active[token] = (now, str(callback_name or "native_l2"))
            return token

    def finish(self, token: int) -> None:
        with self._lock:
            if self._active.pop(int(token), None) is not None:
                self._completion_count += 1

    def record_error(self, callback_name: str, error: BaseException | None = None) -> None:
        now = self._monotonic()
        with self._lock:
            self._errors.append(
                (now, str(callback_name or "native_l2"), _exception_name(error))
            )
            while len(self._errors) > self._max_error_samples:
                self._errors.popleft()
            self._prune_locked(now)

    def _prune_locked(self, now: float) -> None:
        cutoff = now - self._error_window_seconds
        while self._errors and self._errors[0][0] < cutoff:
            self._errors.popleft()

    def snapshot(self) -> dict[str, Any]:
        now = self._monotonic()
        with self._lock:
            self._prune_locked(now)
            active = list(self._active.values())
            oldest_active_age = (
                max(0.0, now - min(started for started, _name in active))
                if active
                else None
            )
            last_error = self._errors[-1] if self._errors else None
            return {
                "active_count": len(active),
                "oldest_active_age_seconds": (
                    None if oldest_active_age is None else round(oldest_active_age, 3)
                ),
                "active_callbacks": sorted({name for _started, name in active}),
                "completion_count": self._completion_count,
                "error_count_window": len(self._errors),
                "error_window_seconds": self._error_window_seconds,
                "last_error_callback": last_error[1] if last_error else None,
                "last_error_type": last_error[2] if last_error else None,
            }


class QmtHealthState:
    """Collect the minimal state needed by the heartbeat and recovery checks."""

    def __init__(
        self,
        environment: str,
        monotonic: Callable[[], float] = time.monotonic,
    ):
        self.environment = environment
        self.heartbeat_key = QMT_WATCHDOG_KEY_TEMPLATE.format(environment=environment)
        self._monotonic = monotonic
        self._lock = threading.RLock()
        self._source_trackers: dict[str, Any] = {}
        self._threads: dict[str, tuple[Callable[[], Any], bool]] = {}
        self._subscriptions: dict[str, Any] = {
            "actual": 0,
            "expected": 0,
            "complete": False,
            "symbols": [],
            "periods_per_symbol": 0,
        }
        self._archive_sink = None
        self._archive_expected = False
        self._archive_event_types: list[str] = []
        self._archive_start_error = ""
        self._realtime_sink = None
        self._callback_monitor: QmtCallbackMonitor | None = None

    def set_source_tracker(self, name: str, tracker) -> None:
        with self._lock:
            self._source_trackers[name] = tracker

    def set_callback_monitor(self, monitor: QmtCallbackMonitor | None) -> None:
        with self._lock:
            self._callback_monitor = monitor

    def set_subscriptions(
        self,
        *,
        actual: int,
        expected: int,
        symbols: list[str],
        periods_per_symbol: int,
    ) -> None:
        with self._lock:
            self._subscriptions = {
                "actual": int(actual),
                "expected": int(expected),
                "complete": int(actual) == int(expected),
                "symbols": list(symbols),
                "periods_per_symbol": int(periods_per_symbol),
            }

    def register_thread(
        self,
        name: str,
        thread_or_provider,
        *,
        required: bool = True,
    ) -> None:
        if callable(thread_or_provider) and not hasattr(thread_or_provider, "is_alive"):
            provider = thread_or_provider
        else:
            provider = lambda value=thread_or_provider: value
        with self._lock:
            self._threads[name] = (provider, bool(required))

    def set_archive_sink(self, sink) -> None:
        with self._lock:
            self._archive_sink = sink
            self._archive_start_error = ""

    def set_realtime_sink(self, sink) -> None:
        with self._lock:
            self._realtime_sink = sink

    def set_archive_expectation(self, expected: bool, event_types: list[str] | None = None) -> None:
        with self._lock:
            self._archive_expected = bool(expected)
            self._archive_event_types = sorted(set(event_types or []))

    def set_archive_start_failure(self, error: BaseException) -> None:
        with self._lock:
            self._archive_start_error = _exception_name(error)

    def threads_snapshot(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            registered = dict(self._threads)
        snapshot: dict[str, dict[str, Any]] = {}
        for name, (provider, required) in registered.items():
            try:
                thread = provider()
                alive = bool(thread is not None and thread.is_alive())
                ident = getattr(thread, "ident", None) if thread is not None else None
            except Exception:
                alive = False
                ident = None
            snapshot[name] = {"alive": alive, "required": required, "ident": ident}
        return snapshot

    def dead_required_threads(self) -> list[str]:
        return [
            name
            for name, status in self.threads_snapshot().items()
            if status.get("required") and not status.get("alive")
        ]

    def _source_snapshot(self) -> dict[str, dict[str, Any]]:
        now = self._monotonic()
        with self._lock:
            trackers = dict(self._source_trackers)
        result = {}
        for name, tracker in trackers.items():
            try:
                last_progress, progress_count, stream_count, advance_count = tracker.snapshot()
                result[name] = {
                    "progress_count": int(progress_count),
                    "advance_count": int(advance_count),
                    "observed_streams": int(stream_count),
                    "last_progress_age_seconds": _safe_age(now, float(last_progress)),
                }
            except Exception as exc:
                result[name] = {"snapshot_error": _exception_name(exc)}
        return result

    def _archive_snapshot(self) -> dict[str, Any]:
        with self._lock:
            sink = self._archive_sink
            expected = self._archive_expected
            event_types = list(self._archive_event_types)
            start_error = self._archive_start_error
        if sink is None:
            return {
                "requested": expected,
                "enabled": False,
                "event_types": event_types,
                "start_error": start_error or None,
            }
        health_snapshot = getattr(sink, "health_snapshot", None)
        if callable(health_snapshot):
            try:
                return {
                    "requested": expected,
                    **dict(health_snapshot()),
                    "start_error": start_error or None,
                }
            except Exception as exc:
                return {
                    "requested": expected,
                    "enabled": True,
                    "event_types": event_types,
                    "start_error": start_error or None,
                    "snapshot_error": _exception_name(exc),
                }
        return {
            "requested": expected,
            "enabled": True,
            "event_types": event_types,
            "start_error": start_error or None,
            "worker_alive": bool(getattr(getattr(sink, "_thread", None), "is_alive", lambda: False)()),
            "queue_depth": getattr(getattr(sink, "_queue", None), "qsize", lambda: 0)(),
            "dropped": int(getattr(sink, "_dropped", 0)),
        }

    def _realtime_snapshot(self) -> dict[str, Any]:
        with self._lock:
            sink = self._realtime_sink
        if sink is None:
            return {"enabled": False}
        snapshot = getattr(sink, "snapshot", None)
        if not callable(snapshot):
            return {"enabled": True}
        try:
            return {"enabled": True, **dict(snapshot())}
        except Exception as exc:
            return {
                "enabled": True,
                "snapshot_error": _exception_name(exc),
            }

    def heartbeat_payload(self) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
        threads = self.threads_snapshot()
        progress = {"source": self._source_snapshot()}
        with self._lock:
            subscriptions = dict(self._subscriptions)
            callback_monitor = self._callback_monitor
        details = {
            "component_id": QMT_WATCHDOG_COMPONENT,
            "environment": self.environment,
            "heartbeat_key": self.heartbeat_key,
            "subscriptions": subscriptions,
            "archive": self._archive_snapshot(),
            "realtime_l2": self._realtime_snapshot(),
            "callbacks": callback_monitor.snapshot() if callback_monitor is not None else {},
            "pid": os.getpid(),
        }
        return threads, progress, details

    def recovery_counters(self) -> tuple[int, int]:
        source = self._source_snapshot().get("l2", {})
        return int(source.get("advance_count") or 0), 0

    def archive_progress_count(self) -> int:
        archive = self._archive_snapshot()
        return max(0, int(archive.get("processed") or 0))

    def recovery_is_healthy(
        self,
        baseline: tuple[int, int],
        *,
        max_stale_seconds: float,
        require_archive_progress: bool = False,
        archive_baseline: int = 0,
    ) -> bool:
        threads = self.threads_snapshot()
        if any(item.get("required") and not item.get("alive") for item in threads.values()):
            return False
        with self._lock:
            if not self._subscriptions.get("complete"):
                return False
        source = self._source_snapshot().get("l2", {})
        source_age = source.get("last_progress_age_seconds")
        if int(source.get("advance_count") or 0) <= baseline[0]:
            return False
        if require_archive_progress and self.archive_progress_count() <= archive_baseline:
            return False
        return source_age is not None and float(source_age) <= max_stale_seconds


class QmtHeartbeatPublisher:
    """Publish QMT health from a dedicated daemon thread."""

    def __init__(
        self,
        reporter,
        health_state: QmtHealthState,
        *,
        interval_seconds: float = 5.0,
        stop_event: threading.Event | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        archive_recovery_seconds: float | None = None,
        archive_recovery_queue_ratio: float | None = None,
        archive_queue_high_ratio: float | None = None,
        archive_queue_high_seconds: float | None = None,
        thread_recovery_seconds: float | None = None,
        callback_error_threshold: int | None = None,
        callback_block_seconds: float | None = None,
        callback_recovery_seconds: float | None = None,
    ):
        self.reporter = reporter
        self.health_state = health_state
        self.interval_seconds = max(0.1, float(interval_seconds))
        self.external_stop_event = stop_event
        self._monotonic = monotonic
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._failures = 0
        self._archive_recovery_seconds = max(
            0.0,
            float(
                archive_recovery_seconds
                if archive_recovery_seconds is not None
                else _env_float("QMT_TICK_WATCHDOG_OVERFLOW_RECOVERY_SECONDS", 60.0)
            ),
        )
        self._archive_recovery_queue_ratio = min(
            1.0,
            max(
                0.0,
                float(
                    archive_recovery_queue_ratio
                    if archive_recovery_queue_ratio is not None
                    else _env_float(
                        "QMT_TICK_WATCHDOG_INGEST_QUEUE_RECOVERY_RATIO",
                        0.5,
                    )
                ),
            ),
        )
        self._archive_queue_high_ratio = min(
            1.0,
            max(
                self._archive_recovery_queue_ratio,
                float(
                    archive_queue_high_ratio
                    if archive_queue_high_ratio is not None
                    else _env_float("QMT_TICK_WATCHDOG_QUEUE_HIGH_RATIO", 0.8)
                ),
            ),
        )
        self._archive_queue_high_seconds = max(
            0.0,
            float(
                archive_queue_high_seconds
                if archive_queue_high_seconds is not None
                else _env_float("QMT_TICK_WATCHDOG_QUEUE_HIGH_SECONDS", 30.0)
            ),
        )
        self._thread_recovery_seconds = max(
            0.0,
            float(
                thread_recovery_seconds
                if thread_recovery_seconds is not None
                else _env_float("QMT_WATCHDOG_THREAD_RECOVERY_SECONDS", 60.0)
            ),
        )
        self._callback_error_threshold = max(
            1,
            int(
                callback_error_threshold
                if callback_error_threshold is not None
                else _env_int("QMT_CALLBACK_ERROR_STORM_THRESHOLD", 20)
            ),
        )
        self._callback_block_seconds = max(
            0.1,
            float(
                callback_block_seconds
                if callback_block_seconds is not None
                else _env_float("QMT_CALLBACK_BLOCK_SECONDS", 5.0)
            ),
        )
        self._callback_recovery_seconds = max(
            0.0,
            float(
                callback_recovery_seconds
                if callback_recovery_seconds is not None
                else _env_float("QMT_CALLBACK_RECOVERY_SECONDS", 30.0)
            ),
        )
        self._archive_last_dropped = 0
        self._archive_active = False
        self._archive_healthy_since: float | None = None
        self._archive_worker_active = False
        self._archive_worker_progress_baseline = 0
        self._archive_worker_healthy_since: float | None = None
        self._archive_queue_high_since: float | None = None
        self._archive_queue_high_active = False
        self._archive_queue_progress_baseline = 0
        self._archive_queue_healthy_since: float | None = None
        self._sdk_thread_active = False
        self._sdk_recovery_baseline = (0, 0)
        self._sdk_healthy_since: float | None = None
        self._callback_error_active = False
        self._callback_error_completion_baseline = 0
        self._callback_error_healthy_since: float | None = None
        self._callback_blocked_active = False
        self._callback_blocked_completion_baseline = 0
        self._callback_blocked_healthy_since: float | None = None
        self._restored_active_state = False
        self._active_restore_failures = 0

    @property
    def thread(self) -> threading.Thread | None:
        return self._thread

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._loop,
            daemon=True,
            name="qmt-watchdog-heartbeat",
        )
        self._thread.start()

    def stop(self, timeout_seconds: float = 2.0) -> None:
        self._stop_event.set()
        if self._thread is not None and self._thread is not threading.current_thread():
            self._thread.join(timeout=max(0.0, timeout_seconds))

    def emit_once(self) -> bool:
        try:
            threads, progress, details = self.health_state.heartbeat_payload()
        except Exception:
            self._record_heartbeat_failure("health snapshot failed")
            return False
        progress = progress if isinstance(progress, dict) else {}
        details = details if isinstance(details, dict) else {}

        self._restore_active_incidents_once(
            callbacks=(
                details.get("callbacks")
                if isinstance(details.get("callbacks"), dict)
                else {}
            ),
        )

        heartbeat_ok = False
        try:
            heartbeat_ok = bool(
                self.reporter.heartbeat(
                    threads=threads,
                    progress=progress,
                    details=details,
                )
            )
            if heartbeat_ok:
                self._failures = 0
            else:
                self._record_heartbeat_failure("reporter returned false", include_traceback=False)
        except Exception:
            self._record_heartbeat_failure("publish failed")

        evaluators = (
            ("cold_handoff", self._evaluate_archive_watchdog, details.get("archive", {})),
            (
                "sdk_thread",
                self._evaluate_sdk_thread_watchdog,
                {"threads": threads, "progress": progress, "details": details},
            ),
            ("callbacks", self._evaluate_callback_watchdog, details.get("callbacks", {})),
        )
        for name, evaluator, snapshot in evaluators:
            try:
                evaluator(snapshot if isinstance(snapshot, dict) else {})
            except Exception:
                logger.warning("QMT watchdog %s evaluator failed", name, exc_info=True)
        return heartbeat_ok

    def _record_heartbeat_failure(
        self,
        reason: str,
        *,
        include_traceback: bool = True,
    ) -> None:
        self._failures += 1
        if self._failures == 1 or self._failures % 100 == 0:
            logger.warning(
                "QMT watchdog heartbeat %s (consecutive=%d)",
                reason,
                self._failures,
                exc_info=include_traceback,
            )

    def _transition(self, **kwargs) -> bool:
        return safe_watchdog_transition(
            self.reporter,
            runbook_url=os.getenv("QMT_WATCHDOG_RUNBOOK_URL", ""),
            wecom_route="data",
            **kwargs,
        )

    def _restore_active_incidents_once(
        self,
        *,
        callbacks: dict[str, Any],
    ) -> None:
        """Restore publisher-owned incident state after a process restart.

        Recovery must be proven by the same callback/task observation that
        fired the incident.  Rehydrating only local state avoids closing these
        incidents on an unrelated L2 heartbeat advance.
        """

        if self._restored_active_state:
            return
        callback_codes = {
            "m1.qmt.callback_error_storm",
            "m1.qmt.callback_blocked",
        }
        active_incidents = getattr(self.reporter, "active_incidents", None)
        if not callable(active_incidents):
            self._restored_active_state = True
            return
        try:
            incidents = active_incidents(callback_codes)
        except Exception:
            self._active_restore_failures += 1
            if self._active_restore_failures == 1 or self._active_restore_failures % 100 == 0:
                logger.warning("QMT watchdog active incident restore failed", exc_info=True)
            return

        callback_completions = max(0, int(callbacks.get("completion_count") or 0))
        for event_code, scope in incidents:
            code = str(event_code).strip().lower()
            if code in callback_codes and scope == {"callback": "native_l2"}:
                if code == "m1.qmt.callback_error_storm":
                    self._callback_error_active = True
                    self._callback_error_completion_baseline = callback_completions
                else:
                    self._callback_blocked_active = True
                    self._callback_blocked_completion_baseline = callback_completions
        self._restored_active_state = True

    def _evaluate_archive_watchdog(self, archive: dict[str, Any]) -> None:
        self._evaluate_tick_sink_worker(archive)
        self._evaluate_tick_sink_queue(archive)
        if "dropped" not in archive:
            return
        dropped = max(0, int(archive.get("dropped") or 0))
        queue_depth = max(0, int(archive.get("queue_depth") or 0))
        queue_maxsize = max(0, int(archive.get("queue_maxsize") or 0))
        queue_utilization = float(archive.get("queue_utilization") or 0.0)
        dropped_delta = max(0, dropped - self._archive_last_dropped)

        if dropped_delta:
            self._archive_active = True
            self._archive_healthy_since = None
        elif dropped < self._archive_last_dropped:
            # A replaced sink resets its process-local counter.  It still has to
            # remain below the recovery watermark before the old incident closes.
            self._archive_healthy_since = None
        self._archive_last_dropped = dropped

        evidence = {
            "dropped_total": dropped,
            "dropped_delta": dropped_delta,
            "queue_depth": queue_depth,
            "queue_maxsize": queue_maxsize,
            "queue_utilization": queue_utilization,
        }
        if self._archive_active:
            # Call on every control cycle. WatchdogReporter owns durable
            # deduplication and will accept a retry if its async producer had to
            # roll back after both Redis and local spools failed.
            self._transition(
                event_code="m1.qmt.cold_handoff_gap",
                firing=True,
                severity="critical",
                summary="QMT cold handoff 已出现数据缺口",
                scope={"sink": "cold_handoff"},
                evidence=evidence,
                impact="L2 Tick 冷盘归档已出现数据缺口，Redis/WS 实时链路仍继续运行",
                automatic_action="仅重启/修复 cold archive，实时 Poller 与 WS 不重启",
            )

        if dropped_delta or queue_utilization > self._archive_recovery_queue_ratio:
            self._archive_healthy_since = None
            return

        now = self._monotonic()
        if self._archive_healthy_since is None:
            self._archive_healthy_since = now
        stable_seconds = now - self._archive_healthy_since
        if stable_seconds < self._archive_recovery_seconds:
            return
        if self._transition(
            event_code="m1.qmt.cold_handoff_gap",
            firing=False,
            severity="critical",
            summary="QMT cold handoff 队列已稳定恢复",
            scope={"sink": "cold_handoff"},
            evidence={
                **evidence,
                "stable_seconds": round(stable_seconds, 3),
                "recovery_queue_ratio": self._archive_recovery_queue_ratio,
            },
            impact="L2 Tick 冷盘归档入口已恢复",
            automatic_action="关闭队列溢出 incident 并继续监控",
        ):
            self._archive_active = False

    @staticmethod
    def _archive_processed(archive: dict[str, Any]) -> int:
        return max(0, int(archive.get("processed") or 0))

    def _evaluate_tick_sink_worker(self, archive: dict[str, Any]) -> None:
        if not archive.get("requested") or not archive.get("enabled"):
            return
        if "worker_alive" not in archive:
            return
        alive = bool(archive.get("worker_alive"))
        processed = self._archive_processed(archive)
        scope = {"sink": "tick_persistence"}
        evidence = {
            "worker_alive": alive,
            "processed": processed,
            "queue_depth": max(0, int(archive.get("queue_depth") or 0)),
            "queue_maxsize": max(0, int(archive.get("queue_maxsize") or 0)),
            "last_processed_age_seconds": archive.get("last_processed_age_seconds"),
        }
        if not alive:
            self._archive_worker_healthy_since = None
            if not self._archive_worker_active and self._transition(
                event_code="m1.qmt.cold_handoff_sender_exited",
                firing=True,
                severity="critical",
                summary="QMT cold handoff sender exited unexpectedly",
                scope=scope,
                evidence=evidence,
                impact="Cold archive ingestion has stopped while Redis and WebSocket may still advance",
                automatic_action="记录 cold 降级；不得重启 QMT Poller 或 WS",
            ):
                self._archive_worker_active = True
                self._archive_worker_progress_baseline = processed
            return

        if not self._archive_worker_active:
            return
        last_processed_age = archive.get("last_processed_age_seconds")
        progress_is_fresh = (
            processed > self._archive_worker_progress_baseline
            and last_processed_age is not None
            and float(last_processed_age)
            <= max(self._thread_recovery_seconds + self.interval_seconds * 2, self.interval_seconds * 3)
        )
        if not progress_is_fresh:
            self._archive_worker_healthy_since = None
            return
        now = self._monotonic()
        healthy_since = self._archive_worker_healthy_since
        if healthy_since is None:
            self._archive_worker_healthy_since = now
            healthy_since = now
        stable_seconds = now - healthy_since
        if stable_seconds < self._thread_recovery_seconds:
            return
        if self._transition(
            event_code="m1.qmt.cold_handoff_sender_exited",
            firing=False,
            severity="critical",
            summary="QMT cold handoff sender recovered",
            scope=scope,
            evidence={**evidence, "stable_seconds": round(stable_seconds, 3)},
            impact="Cold archive ingestion is advancing again",
            automatic_action="Close the worker incident and continue queue monitoring",
        ):
            self._archive_worker_active = False

    def _evaluate_tick_sink_queue(self, archive: dict[str, Any]) -> None:
        if not archive.get("requested") or not archive.get("enabled"):
            return
        if "queue_utilization" not in archive:
            return
        utilization = max(0.0, float(archive.get("queue_utilization") or 0.0))
        queue_depth = max(0, int(archive.get("queue_depth") or 0))
        queue_maxsize = max(0, int(archive.get("queue_maxsize") or 0))
        processed = self._archive_processed(archive)
        now = self._monotonic()
        evidence = {
            "queue_depth": queue_depth,
            "queue_maxsize": queue_maxsize,
            "queue_utilization": round(utilization, 4),
            "high_ratio": self._archive_queue_high_ratio,
            "high_seconds": self._archive_queue_high_seconds,
            "processed": processed,
        }

        if utilization >= self._archive_queue_high_ratio:
            self._archive_queue_healthy_since = None
            if self._archive_queue_high_since is None:
                self._archive_queue_high_since = now
            high_seconds = now - self._archive_queue_high_since
            if (
                not self._archive_queue_high_active
                and high_seconds >= self._archive_queue_high_seconds
                and self._transition(
                    event_code="m1.qmt.tick_sink_queue_high",
                    firing=True,
                    severity="warning",
                    summary="QMT tick persistence queue remained above the high watermark",
                    scope={"sink": "tick_persistence_queue"},
                    evidence={**evidence, "observed_high_seconds": round(high_seconds, 3)},
                    impact="Cold archive latency is growing and may lead to dropped tick rows",
                    automatic_action="Keep the realtime callback non-blocking and monitor queue drain progress",
                )
            ):
                self._archive_queue_high_active = True
                self._archive_queue_progress_baseline = processed
            return

        self._archive_queue_high_since = None
        if not self._archive_queue_high_active:
            return
        progress_advanced = processed > self._archive_queue_progress_baseline
        if utilization > self._archive_recovery_queue_ratio or not progress_advanced:
            self._archive_queue_healthy_since = None
            return
        if self._archive_queue_healthy_since is None:
            self._archive_queue_healthy_since = now
        stable_seconds = now - self._archive_queue_healthy_since
        if stable_seconds < self._archive_recovery_seconds:
            return
        if self._transition(
            event_code="m1.qmt.tick_sink_queue_high",
            firing=False,
            severity="warning",
            summary="QMT tick persistence queue drained below the recovery watermark",
            scope={"sink": "tick_persistence_queue"},
            evidence={
                **evidence,
                "recovery_ratio": self._archive_recovery_queue_ratio,
                "stable_seconds": round(stable_seconds, 3),
            },
            impact="Cold archive ingestion latency returned to normal",
            automatic_action="Close the queue pressure incident and continue monitoring",
        ):
            self._archive_queue_high_active = False

    def _evaluate_sdk_thread_watchdog(self, snapshot: dict[str, Any]) -> None:
        threads = snapshot.get("threads")
        progress = snapshot.get("progress")
        details = snapshot.get("details")
        if not isinstance(threads, dict) or not isinstance(progress, dict) or not isinstance(details, dict):
            return
        status = threads.get("qmt-sdk-run")
        if not isinstance(status, dict):
            return
        source = progress.get("source") if isinstance(progress.get("source"), dict) else {}
        l2 = source.get("l2") if isinstance(source.get("l2"), dict) else {}
        source_advances = max(0, int(l2.get("advance_count") or 0))
        alive = bool(status.get("alive"))
        scope = {"thread": "qmt-sdk-run"}
        evidence = {
            "alive": alive,
            "required": bool(status.get("required")),
            "source_advance_count": source_advances,
            "source_age_seconds": l2.get("last_progress_age_seconds"),
            "subscriptions_complete": bool(
                isinstance(details.get("subscriptions"), dict)
                and details["subscriptions"].get("complete")
            ),
        }
        if not alive:
            self._sdk_healthy_since = None
            if not self._sdk_thread_active and self._transition(
                event_code="m1.qmt.sdk_run_thread_exited",
                firing=True,
                severity="critical",
                summary="QMT xtdata.run thread exited unexpectedly",
                scope=scope,
                evidence=evidence,
                impact="Native L2 callbacks, IPC, WebSocket updates and daily Parquet capture may stop",
                automatic_action="Trigger controlled QMT process replacement after bounded cleanup",
            ):
                self._sdk_thread_active = True
                self._sdk_recovery_baseline = (source_advances, 0)
            return

        if not self._sdk_thread_active:
            return
        source_age = l2.get("last_progress_age_seconds")
        healthy = (
            evidence["subscriptions_complete"]
            and source_advances > self._sdk_recovery_baseline[0]
            and source_age is not None
            and float(source_age) <= self._l1_peer_max_stale_seconds
        )
        if not healthy:
            self._sdk_healthy_since = None
            return
        now = self._monotonic()
        if self._sdk_healthy_since is None:
            self._sdk_healthy_since = now
        stable_seconds = now - self._sdk_healthy_since
        if stable_seconds < self._thread_recovery_seconds:
            return
        if self._transition(
            event_code="m1.qmt.sdk_run_thread_exited",
            firing=False,
            severity="critical",
            summary="QMT xtdata.run thread, subscriptions and real L2 publication recovered",
            scope=scope,
            evidence={**evidence, "stable_seconds": round(stable_seconds, 3)},
            impact="Native L2 callbacks and downstream realtime delivery are advancing again",
            automatic_action="Close the SDK thread incident and continue monitoring",
        ):
            self._sdk_thread_active = False

    def _evaluate_callback_watchdog(self, callbacks: dict[str, Any]) -> None:
        if "completion_count" not in callbacks:
            return
        now = self._monotonic()
        completions = max(0, int(callbacks.get("completion_count") or 0))
        error_count = max(0, int(callbacks.get("error_count_window") or 0))
        active_count = max(0, int(callbacks.get("active_count") or 0))
        oldest_raw = callbacks.get("oldest_active_age_seconds")
        oldest_age = None if oldest_raw is None else max(0.0, float(oldest_raw))
        scope = {"callback": "native_l2"}
        evidence = {
            "active_count": active_count,
            "oldest_active_age_seconds": oldest_age,
            "completion_count": completions,
            "error_count_window": error_count,
            "error_window_seconds": callbacks.get("error_window_seconds"),
            "last_error_callback": callbacks.get("last_error_callback"),
            "last_error_type": callbacks.get("last_error_type"),
        }

        error_storm = error_count >= self._callback_error_threshold
        if error_storm:
            self._callback_error_healthy_since = None
            if not self._callback_error_active and self._transition(
                event_code="m1.qmt.callback_error_storm",
                firing=True,
                severity="error",
                summary="QMT native callbacks entered an error storm",
                scope=scope,
                evidence={
                    **evidence,
                    "error_threshold": self._callback_error_threshold,
                },
                impact="L2 callback batches may be discarded before Redis, WS and archive publication",
                automatic_action="Keep callback ingestion non-blocking and notify operators to inspect the failing sink",
            ):
                self._callback_error_active = True
                self._callback_error_completion_baseline = completions
        elif self._callback_error_active:
            healthy = (
                error_count < self._callback_error_threshold
                and completions > self._callback_error_completion_baseline
            )
            if not healthy:
                self._callback_error_healthy_since = None
            else:
                if self._callback_error_healthy_since is None:
                    self._callback_error_healthy_since = now
                stable_seconds = now - self._callback_error_healthy_since
                if stable_seconds >= self._callback_recovery_seconds and self._transition(
                    event_code="m1.qmt.callback_error_storm",
                    firing=False,
                    severity="error",
                    summary="QMT native callbacks completed without an error storm",
                    scope=scope,
                    evidence={**evidence, "stable_seconds": round(stable_seconds, 3)},
                    impact="L2 callback batches are reaching their sinks again",
                    automatic_action="Close the callback error incident and continue monitoring",
                ):
                    self._callback_error_active = False

        callback_blocked = oldest_age is not None and oldest_age >= self._callback_block_seconds
        if callback_blocked:
            self._callback_blocked_healthy_since = None
            if not self._callback_blocked_active and self._transition(
                event_code="m1.qmt.callback_blocked",
                firing=True,
                severity="critical",
                summary="QMT native callback execution is blocked",
                scope=scope,
                evidence={
                    **evidence,
                    "block_threshold_seconds": self._callback_block_seconds,
                },
                impact="Native L2 delivery can stop even while the SDK thread remains alive",
                automatic_action="Keep the heartbeat independent and trigger controlled process recovery if progress stops",
            ):
                self._callback_blocked_active = True
                self._callback_blocked_completion_baseline = completions
        elif self._callback_blocked_active:
            healthy = completions > self._callback_blocked_completion_baseline
            if not healthy:
                self._callback_blocked_healthy_since = None
            else:
                if self._callback_blocked_healthy_since is None:
                    self._callback_blocked_healthy_since = now
                stable_seconds = now - self._callback_blocked_healthy_since
                if stable_seconds >= self._callback_recovery_seconds and self._transition(
                    event_code="m1.qmt.callback_blocked",
                    firing=False,
                    severity="critical",
                    summary="QMT native callbacks resumed bounded completion",
                    scope=scope,
                    evidence={**evidence, "stable_seconds": round(stable_seconds, 3)},
                    impact="Native L2 callback delivery is advancing again",
                    automatic_action="Close the callback blockage incident and continue monitoring",
                ):
                    self._callback_blocked_active = False

    def _stopped(self) -> bool:
        return self._stop_event.is_set() or (
            self.external_stop_event is not None and self.external_stop_event.is_set()
        )

    def _wait(self) -> bool:
        deadline = time.monotonic() + self.interval_seconds
        while not self._stopped():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            if self._stop_event.wait(min(remaining, 0.2)):
                return True
        return True

    def _loop(self) -> None:
        while not self._stopped():
            self.emit_once()
            if self._wait():
                break
