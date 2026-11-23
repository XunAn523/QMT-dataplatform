"""Non-blocking watchdog producer API for business processes.

This module deliberately has no Enterprise WeChat sender. Business services only
publish heartbeats and structured events; the central watchdog owns robot keys.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import queue
import re
import threading
import time
from collections import deque
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

from quant.shared.alerting import AlertEvent, AlertState, DurableOutbox, Severity, redact
from quant.shared.alerting.redaction import safe_exception
from quant.shared.private_state import (
    atomic_write_private_file,
    atomic_write_shared_health_file,
    ensure_private_directory,
    read_private_file,
)

logger = logging.getLogger(__name__)

_SAFE_HEARTBEAT_INSTANCE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,79}$")


def _heartbeat_instance_segment(instance_id: str) -> str:
    """Return a Redis-key-safe, collision-resistant instance segment."""

    if _SAFE_HEARTBEAT_INSTANCE.fullmatch(instance_id):
        return instance_id
    slug = re.sub(r"[^A-Za-z0-9_.-]+", "_", instance_id).strip("._-")[:48]
    digest = hashlib.sha256(instance_id.encode("utf-8")).hexdigest()[:12]
    return f"{slug or 'instance'}-{digest}"


def watchdog_heartbeat_key(
    environment: str,
    component_id: str,
    instance_id: str = "",
) -> str:
    key = f"watchdog:heartbeat:{environment.strip().lower()}:{component_id.strip()}"
    return (
        f"{key}:instance={_heartbeat_instance_segment(instance_id)}"
        if instance_id
        else key
    )


@dataclass(frozen=True, slots=True)
class _QueuedEvent:
    """One event accepted by the business thread for asynchronous delivery."""

    event: AlertEvent
    state_key: str = ""
    firing: bool | None = None
    generation: int = 0
    accepted_at: float = field(default_factory=time.time)


@dataclass(slots=True)
class _RetryEntry:
    """Worker-owned retry metadata for an already accepted event."""

    item: _QueuedEvent
    attempts: int = 0
    next_attempt_at: float = 0.0
    transport_delivered: bool = False
    required_state_revision: int = 0


def _env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


class WatchdogReporter:
    """Best-effort producer isolated from all business and recovery paths."""

    def __init__(
        self,
        component_id: str | None = None,
        environment: str | None = None,
        redis_client: Any | None = None,
        outbox_root: str | os.PathLike[str] | None = None,
        enabled: bool | None = None,
        instance_id: str | None = None,
        owner: str = "",
        runbook_url: str = "",
        heartbeat_ttl_seconds: int | None = None,
        *,
        component: str | None = None,
        env: str | None = None,
        producer_queue_size: int | None = None,
        producer_drain_timeout_seconds: float | None = None,
        producer_retry_interval_seconds: float | None = None,
    ) -> None:
        self.component_id = (component_id or component or "").strip()
        if not self.component_id:
            raise ValueError("component_id is required")
        self.environment = (environment or env or os.getenv("QUANT_ENV", "dev")).strip().lower()
        self.enabled = _env_bool("WATCHDOG_HEARTBEAT_ENABLED", True) if enabled is None else enabled
        self.instance_id = instance_id or ""
        self.owner = owner
        self.runbook_url = runbook_url
        self.heartbeat_ttl_seconds = max(
            3,
            int(
                heartbeat_ttl_seconds
                if heartbeat_ttl_seconds is not None
                else os.getenv("WATCHDOG_HEARTBEAT_TTL_SECONDS", "20")
            ),
        )
        self.heartbeat_key = watchdog_heartbeat_key(
            self.environment, self.component_id, self.instance_id
        )
        self.event_stream = f"ops:watchdog:events:{self.environment}"
        self._redis = redis_client
        self._owns_redis = redis_client is None
        self._redis_attempted = redis_client is not None
        self._outbox_root = Path(
            outbox_root
            or os.getenv("WATCHDOG_LOCAL_OUTBOX_ROOT", "/cold/scratch/watchdog_events")
        )
        self._emergency_outbox_root = Path(
            os.getenv(
                "WATCHDOG_EMERGENCY_EVENT_OUTBOX_ROOT",
                f"/var/lib/xuanling-watchdog-reporter/{self.environment}/emergency_events",
            )
        )
        try:
            self._event_outbox_directory_mode = int(
                os.getenv("WATCHDOG_EVENT_OUTBOX_DIRECTORY_MODE", "2770"), 8
            )
            self._event_outbox_file_mode = int(
                os.getenv("WATCHDOG_EVENT_OUTBOX_FILE_MODE", "0660"), 8
            )
        except ValueError:
            self._event_outbox_directory_mode = 0o2770
            self._event_outbox_file_mode = 0o660
        self._outbox: DurableOutbox | None = None
        self._emergency_outbox: DurableOutbox | None = None
        if outbox_root is not None:
            self._state_directory = (
                Path(outbox_root) / f"env={self.environment}" / "state"
            )
        else:
            self._state_directory = Path(
                os.getenv(
                    "WATCHDOG_REPORTER_STATE_DIR",
                    f"/var/lib/xuanling-watchdog-reporter/{self.environment}/state",
                )
            )
        configured_shared_health_root = os.getenv(
            "WATCHDOG_PRODUCER_HEALTH_ROOT"
        )
        if configured_shared_health_root:
            self._shared_health_directory = Path(configured_shared_health_root)
        elif outbox_root is not None:
            # Explicit roots are used heavily by tests and embedded tools; keep
            # their marker attempts isolated from the host's real /var/lib.
            self._shared_health_directory = (
                Path(outbox_root)
                / f"env={self.environment}"
                / "producer_health"
            )
        else:
            self._shared_health_directory = Path(
                f"/var/lib/xuanling-watchdog-reporter/{self.environment}/producer_health"
            )
        self._shared_health_marker_enabled = _env_bool(
            "WATCHDOG_SHARED_HEALTH_MARKER_ENABLED",
            outbox_root is None or bool(configured_shared_health_root),
        )
        self._lock = threading.RLock()
        try:
            configured_queue_size = int(
                producer_queue_size
                if producer_queue_size is not None
                else os.getenv("WATCHDOG_EVENT_PRODUCER_QUEUE_SIZE", "1024")
            )
        except (TypeError, ValueError):
            configured_queue_size = 1024
        try:
            configured_drain_timeout = float(
                producer_drain_timeout_seconds
                if producer_drain_timeout_seconds is not None
                else os.getenv("WATCHDOG_EVENT_PRODUCER_DRAIN_TIMEOUT_SECONDS", "2")
            )
        except (TypeError, ValueError):
            configured_drain_timeout = 2.0
        self._producer_queue_size = max(1, configured_queue_size)
        # The queue plus the event currently owned by the worker is the hard
        # in-memory admission bound.  Failed deliveries move to a worker-owned
        # retry deque but still count against this bound, so a backend outage
        # cannot turn into unbounded process memory growth.
        self._producer_pending_capacity = self._producer_queue_size + 1
        self._producer_drain_timeout_seconds = max(0.0, configured_drain_timeout)
        try:
            configured_retry_interval = float(
                producer_retry_interval_seconds
                if producer_retry_interval_seconds is not None
                else os.getenv("WATCHDOG_EVENT_RETRY_INTERVAL_SECONDS", "1")
            )
        except (TypeError, ValueError):
            configured_retry_interval = 1.0
        self._producer_retry_interval_seconds = max(0.01, configured_retry_interval)
        try:
            configured_max_retry_interval = float(
                os.getenv("WATCHDOG_EVENT_MAX_RETRY_INTERVAL_SECONDS", "30")
            )
        except ValueError:
            configured_max_retry_interval = 30.0
        self._producer_max_retry_interval_seconds = max(
            self._producer_retry_interval_seconds,
            configured_max_retry_interval,
        )
        self._event_queue: queue.Queue[_QueuedEvent] = queue.Queue(
            maxsize=self._producer_queue_size
        )
        self._producer_stop = threading.Event()
        self._producer_wakeup = threading.Event()
        self._producer_thread: threading.Thread | None = None
        self._producer_started = False
        self._producer_condition = threading.Condition(self._lock)
        self._pending_delivery_count = 0
        self._producer_delivered_count = 0
        self._producer_failed_count = 0
        self._producer_dropped_count = 0
        self._producer_overflow_rejected_count = 0
        self._producer_suppressed_count = 0
        self._producer_retry_backlog_count = 0
        self._producer_deferred_count = 0
        self._producer_marker_write_failed_count = 0
        self._producer_shared_marker_write_failed_count = 0
        self._shared_health_marker_consecutive_failures = 0
        self._shared_health_marker_next_attempt_at = 0.0
        self._producer_backend_degraded = False
        self._producer_running = False
        self._producer_last_failure_at = 0.0
        self._producer_last_overflow_at = 0.0
        self._oldest_pending_accepted_at = 0.0
        self._active: dict[str, str] = {}
        self._completed_transition_states: dict[str, bool] = {}
        self._state_versions: dict[str, int] = {}
        # Admission intents are a non-authoritative, in-memory projection used
        # only to reject duplicate calls without waiting for disk.  The worker
        # alone loads, merges and persists the authoritative ``_active`` map.
        self._intent_states: dict[str, bool] = {}
        self._active_loaded = False
        self._state_ready = threading.Event()
        self._active_revision = 0
        self._persisted_active_revision = 0
        self._state_load_failed_count = 0
        self._health_marker_dirty = False
        self._shared_health_marker_dirty = True
        self._last_health_marker_write_at = 0.0
        self._last_shared_health_marker_write_at = 0.0
        try:
            configured_marker_interval = float(
                os.getenv("WATCHDOG_PRODUCER_HEALTH_MARKER_INTERVAL_SECONDS", "10")
            )
        except ValueError:
            configured_marker_interval = 10.0
        self._health_marker_min_interval_seconds = max(
            0.1, configured_marker_interval
        )
        try:
            configured_shared_marker_interval = float(
                os.getenv("WATCHDOG_SHARED_HEALTH_MARKER_INTERVAL_SECONDS", "30")
            )
        except ValueError:
            configured_shared_marker_interval = 30.0
        self._shared_health_marker_interval_seconds = max(
            1.0, configured_shared_marker_interval
        )
        identity = f"{self.component_id}\0{self.instance_id}"
        self._state_identity_digest = hashlib.sha256(
            identity.encode("utf-8")
        ).hexdigest()[:16]
        self._pending_heartbeat: dict[str, Any] | None = None
        self._last_heartbeat_attempt_at = 0.0
        self._last_heartbeat_success_at = 0.0
        self._last_heartbeat_error_log_at = 0.0
        self._last_event_success_at = 0.0
        self._last_error = ""
        self._closed = False

    def _get_redis(self) -> Any | None:
        if self._redis_attempted:
            return self._redis
        with self._lock:
            if self._redis_attempted:
                return self._redis
            self._redis_attempted = True
            try:
                import redis

                from quant.shared.config import get_config

                config = get_config(
                    self.environment,
                    config_dir=os.getenv("QUANT_CONFIG_DIR") or None,
                )
                kwargs: dict[str, Any] = {
                    "host": config.redis.host,
                    "port": config.redis.port,
                    "password": config.redis.password,
                    "db": config.redis.db,
                    "decode_responses": True,
                    "socket_connect_timeout": float(
                        os.getenv("WATCHDOG_REDIS_CONNECT_TIMEOUT_SECONDS", "0.5")
                    ),
                    "socket_timeout": float(os.getenv("WATCHDOG_REDIS_TIMEOUT_SECONDS", "0.5")),
                }
                if config.redis.username:
                    kwargs["username"] = config.redis.username
                self._redis = redis.Redis(**kwargs)
            except Exception as exc:  # Config and Redis availability must not affect the service.
                self._last_error = safe_exception(exc)
                logger.warning(
                    "Watchdog reporter Redis initialization failed for %s: %s",
                    self.component_id,
                    self._last_error,
                )
                self._redis = None
            return self._redis

    def _get_outbox(self) -> DurableOutbox:
        if self._outbox is None:
            self._outbox = DurableOutbox(
                self._outbox_root,
                self.environment,
                directory_mode=self._event_outbox_directory_mode,
                file_mode=self._event_outbox_file_mode,
            )
        return self._outbox

    def _active_state_path(self) -> Path:
        ensure_private_directory(self._state_directory)
        return self._state_directory / (
            f"reporter-active-{self._state_identity_digest}.json"
        )

    def _load_active_state_worker(self) -> None:
        """Load state once on the producer thread, without holding ``_lock``."""

        if self._active_loaded:
            return
        loaded: dict[str, str] = {}
        load_error = ""
        try:
            payload = json.loads(
                read_private_file(self._active_state_path()).decode("utf-8")
            )
            active = payload.get("active", {}) if isinstance(payload, dict) else {}
            if isinstance(active, dict):
                loaded = {
                    str(key): str(value) for key, value in active.items() if value
                }
        except FileNotFoundError:
            pass
        except Exception as exc:
            load_error = safe_exception(exc)
            logger.warning(
                "Watchdog reporter active-state load failed for %s: %s",
                self.component_id,
                load_error,
            )
        with self._lock:
            # Only the producer calls this method.  Publishing the completed
            # snapshot under the lock gives readers one atomic view without
            # ever doing filesystem I/O inside their thread or this lock.
            self._active = loaded
            if load_error:
                self._last_error = load_error
                self._state_load_failed_count += 1
            self._active_loaded = True
            self._state_ready.set()
            self._producer_condition.notify_all()

    def _wait_for_active_state(self, timeout: float | None = None) -> bool:
        """Boundedly wait for worker-owned startup state in control-plane APIs."""

        if self._state_ready.is_set():
            return True
        with self._lock:
            if not self._ensure_producer_started():
                return False
        try:
            configured_timeout = float(
                os.getenv("WATCHDOG_STATE_LOAD_TIMEOUT_SECONDS", "2")
            )
        except ValueError:
            configured_timeout = 2.0
        return self._state_ready.wait(
            max(0.0, configured_timeout if timeout is None else timeout)
        )

    def _persist_active_state(self, active: Mapping[str, str]) -> None:
        path = self._active_state_path()
        payload = json.dumps(
            {
                "schema_version": 1,
                "component_id": self.component_id,
                "active": dict(active),
            },
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        atomic_write_private_file(path, payload)

    def _producer_health_marker_path(self) -> Path:
        ensure_private_directory(self._state_directory)
        return self._state_directory / (
            f"reporter-producer-health-{self._state_identity_digest}.json"
        )

    def _write_producer_health_marker_worker(self, *, force: bool = False) -> None:
        """Persist producer degradation independently of the event queue.

        This marker is deliberately not an ``AlertEvent`` and never enters the
        producer queue.  It remains observable to an external watchdog even
        when Redis and both event spools are unavailable.
        """

        now = time.time()
        with self._lock:
            if not self._health_marker_dirty and not force:
                return
            if (
                not force
                and now - self._last_health_marker_write_at
                < self._health_marker_min_interval_seconds
            ):
                return
            payload = {
                "schema_version": 1,
                "component_id": self.component_id,
                "environment": self.environment,
                "updated_at": now,
                "degraded": self._producer_backend_degraded,
                "running": self._producer_running,
                "pending_count": self._pending_delivery_count,
                "retry_backlog_count": self._producer_retry_backlog_count,
                "deferred_count": self._producer_deferred_count,
                "failed_attempt_count": self._producer_failed_count,
                "overflow_rejected_count": self._producer_overflow_rejected_count,
                "last_failure_at": self._producer_last_failure_at,
                "last_overflow_at": self._producer_last_overflow_at,
                "last_error": self._last_error,
            }
        try:
            atomic_write_private_file(
                self._producer_health_marker_path(),
                json.dumps(
                    payload,
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                ).encode("utf-8"),
            )
        except Exception as exc:
            error = safe_exception(exc)
            with self._lock:
                self._producer_marker_write_failed_count += 1
                self._last_error = error
                self._last_health_marker_write_at = now
            logger.critical(
                "Watchdog producer health marker write failed for %s: %s",
                self.component_id,
                error,
            )
            return
        with self._lock:
            self._last_health_marker_write_at = now
            self._health_marker_dirty = False

    def _shared_producer_health_marker_path(self) -> Path:
        return self._shared_health_directory / (
            f"reporter-producer-health-{self._state_identity_digest}.json"
        )

    def _write_shared_producer_health_marker_worker(
        self, *, force: bool = False
    ) -> None:
        """Publish a sanitized 0640 marker for the external watchdog Agent."""

        if not self._shared_health_marker_enabled:
            return
        now = time.time()
        with self._lock:
            if not force and now < self._shared_health_marker_next_attempt_at:
                return
            refresh_due = (
                now - self._last_shared_health_marker_write_at
                >= self._shared_health_marker_interval_seconds
            )
            dirty_retry_due = (
                self._shared_health_marker_dirty
                and now - self._last_shared_health_marker_write_at >= 1.0
            )
            if not force and not refresh_due and not dirty_retry_due:
                return
            # This group-readable payload intentionally contains neither
            # last_error, event content, paths nor exception text.
            payload = {
                "schema_version": 1,
                "component_id": self.component_id,
                "environment": self.environment,
                "updated_at": now,
                "degraded": self._producer_backend_degraded,
                "running": self._producer_running,
                "pending_count": self._pending_delivery_count,
                "retry_backlog_count": self._producer_retry_backlog_count,
                "deferred_count": self._producer_deferred_count,
                "failed_attempt_count": self._producer_failed_count,
                "overflow_rejected_count": self._producer_overflow_rejected_count,
                "last_failure_at": self._producer_last_failure_at,
                "last_overflow_at": self._producer_last_overflow_at,
            }
        try:
            atomic_write_shared_health_file(
                self._shared_producer_health_marker_path(),
                json.dumps(
                    payload,
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                ).encode("utf-8"),
            )
        except Exception as exc:
            error = safe_exception(exc)
            with self._lock:
                self._producer_shared_marker_write_failed_count += 1
                self._shared_health_marker_consecutive_failures += 1
                retry_delay = min(
                    300.0,
                    30.0
                    * (
                        2
                        ** min(
                            self._shared_health_marker_consecutive_failures - 1,
                            4,
                        )
                    ),
                )
                self._shared_health_marker_next_attempt_at = now + retry_delay
                self._last_shared_health_marker_write_at = now
                self._last_error = error
                self._health_marker_dirty = True
                self._shared_health_marker_dirty = True
            logger.critical(
                "Shared watchdog producer health marker write failed for %s: %s",
                self.component_id,
                error,
            )
            return
        with self._lock:
            self._last_shared_health_marker_write_at = now
            self._shared_health_marker_dirty = False
            self._shared_health_marker_consecutive_failures = 0
            self._shared_health_marker_next_attempt_at = 0.0

    def heartbeat(
        self,
        *,
        threads: Mapping[str, Any] | None = None,
        progress: Mapping[str, Any] | None = None,
        details: Mapping[str, Any] | None = None,
    ) -> bool:
        if not self.enabled or self._closed:
            return False
        now = time.time()
        payload = {
            "schema_version": "1.0",
            "component_id": self.component_id,
            "env": self.environment,
            "instance_id": self.instance_id,
            "published_at": now,
            "ttl_seconds": self.heartbeat_ttl_seconds,
            "threads": redact(dict(threads or {})),
            "progress": redact(dict(progress or {})),
            "details": redact(dict(details or {})),
        }
        # Heartbeats are coalesced to the latest snapshot.  Business/risk loops
        # never perform Redis DNS/connect/set I/O; the same bounded producer
        # thread that owns event delivery publishes them asynchronously.
        with self._lock:
            self._last_heartbeat_attempt_at = now
            if self._closed or not self._ensure_producer_started():
                return False
            self._pending_heartbeat = payload
        return True

    def _publish_heartbeat(self, payload: Mapping[str, Any]) -> bool:
        now = time.time()
        client = self._get_redis()
        if client is None:
            return False
        try:
            client.set(
                self.heartbeat_key,
                json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
                ex=self.heartbeat_ttl_seconds,
            )
            with self._lock:
                self._last_heartbeat_success_at = now
                self._last_error = ""
            return True
        except Exception as exc:  # Never allow monitoring failure to block a hot path.
            try:
                log_interval = float(os.getenv("WATCHDOG_ERROR_LOG_INTERVAL_SECONDS", "60"))
            except ValueError:
                log_interval = 60.0
            with self._lock:
                self._last_error = safe_exception(exc)
                log_due = now - self._last_heartbeat_error_log_at >= log_interval
                if log_due:
                    self._last_heartbeat_error_log_at = now
            if log_due:
                logger.warning(
                    "Watchdog heartbeat publish failed for %s: %s",
                    self.component_id,
                    self._last_error,
                )
            return False

    def _publish_latest_heartbeat(self) -> bool:
        with self._lock:
            payload = self._pending_heartbeat
            self._pending_heartbeat = None
        if payload is None:
            return False
        self._publish_heartbeat(payload)
        return True

    def _publish_event(self, event: AlertEvent) -> bool:
        spooled: tuple[DurableOutbox, Path] | None = None
        try:
            primary = self._get_outbox()
            spooled = (primary, primary.put(event))
        except Exception as exc:
            with self._lock:
                self._last_error = safe_exception(exc)
            logger.critical(
                "Primary watchdog event spool failed for %s; trying emergency spool: %s",
                self.component_id,
                self._last_error,
            )
            try:
                if self._emergency_outbox is None:
                    self._emergency_outbox = DurableOutbox(
                        self._emergency_outbox_root,
                        self.environment,
                        directory_mode=self._event_outbox_directory_mode,
                        file_mode=self._event_outbox_file_mode,
                    )
                spooled = (
                    self._emergency_outbox,
                    self._emergency_outbox.put(event),
                )
            except Exception as emergency_exc:
                with self._lock:
                    self._last_error = safe_exception(emergency_exc)
                logger.critical(
                    "Emergency watchdog event spool failed for %s: %s",
                    self.component_id,
                    self._last_error,
                )

        client = self._get_redis()
        redis_published = False
        if client is not None:
            try:
                client.xadd(
                    self.event_stream,
                    {"payload": event.to_json()},
                    maxlen=int(os.getenv("WATCHDOG_EVENT_STREAM_MAXLEN", "100000")),
                    approximate=True,
                )
                redis_published = True
            except Exception as exc:
                with self._lock:
                    self._last_error = safe_exception(exc)
                logger.warning(
                    "Watchdog event Redis publish failed for %s; retained locally: %s",
                    self.component_id,
                    self._last_error,
                )
        if redis_published and spooled is not None:
            outbox, pending = spooled
            try:
                outbox.mark_sent(pending)
            except OSError:
                # The central agent may have atomically claimed the local copy first.
                logger.debug(
                    "Watchdog local event was already claimed while publishing Redis stream",
                    exc_info=True,
                )
        if not redis_published and spooled is None:
            return False
        with self._lock:
            self._last_event_success_at = time.time()
        return True

    def _ensure_producer_started(self) -> bool:
        """Start the sole delivery worker without touching a remote backend."""

        with self._lock:
            if self._closed or self._producer_stop.is_set():
                return False
            if self._producer_thread is not None and self._producer_thread.is_alive():
                return True
            self._producer_started = False
            thread = threading.Thread(
                target=self._producer_loop,
                name=f"{self.component_id}-watchdog-producer",
                daemon=True,
            )
            try:
                thread.start()
            except Exception as exc:
                self._last_error = safe_exception(exc)
                self._producer_thread = None
                return False
            self._producer_thread = thread
            self._producer_started = True
            return True

    def _enqueue_locked(self, item: _QueuedEvent) -> bool:
        """Enqueue while ``_lock`` is held; never wait for queue capacity."""

        if self._closed or not self._ensure_producer_started():
            return False
        if self._pending_delivery_count >= self._producer_pending_capacity:
            self._record_producer_overflow_locked()
            return False
        try:
            self._event_queue.put_nowait(item)
        except queue.Full:
            self._record_producer_overflow_locked()
            return False
        self._pending_delivery_count += 1
        if not self._oldest_pending_accepted_at:
            self._oldest_pending_accepted_at = item.accepted_at
        self._producer_wakeup.set()
        return True

    def _record_producer_overflow_locked(self) -> None:
        now = time.time()
        self._producer_dropped_count += 1
        self._producer_overflow_rejected_count += 1
        self._producer_last_overflow_at = now
        self._producer_backend_degraded = True
        self._health_marker_dirty = True
        self._shared_health_marker_dirty = True
        self._last_error = (
            "watchdog producer admission overflow "
            f"(pending_capacity={self._producer_pending_capacity})"
        )
        # This is a wake-up flag, not another event queue.  The worker writes a
        # standalone health marker; the rejecting business thread performs no
        # filesystem or network I/O.
        self._producer_wakeup.set()

    def _classify_event_worker(self, item: _QueuedEvent) -> bool:
        """Return whether a worker-owned event is a real state transition."""

        if not item.state_key:
            return True
        with self._lock:
            active_incident_id = self._active.get(item.state_key, "")
            if item.firing is True:
                return not bool(active_incident_id)
            if item.firing is False:
                if not active_incident_id:
                    return False
                # Preserve legacy/random incident IDs loaded from disk.  The
                # event object is worker-owned after admission.
                item.event.incident_id = active_incident_id
                return True
            # REMINDER is valid only while the incident is active.
            if not active_incident_id:
                return False
            item.event.incident_id = active_incident_id
            return True

    def _merge_delivered_transition_worker(self, entry: _RetryEntry) -> None:
        """Merge a transport-durable transition into worker-owned active state."""

        item = entry.item
        if item.firing is None or entry.required_state_revision:
            return
        with self._lock:
            if item.firing:
                self._active[item.state_key] = item.event.incident_id
            else:
                self._active.pop(item.state_key, None)
            self._active_revision += 1
            entry.required_state_revision = self._active_revision

    def _persist_transition_state_worker(self, entry: _RetryEntry) -> bool:
        item = entry.item
        if item.firing is None:
            return True
        with self._lock:
            if self._persisted_active_revision >= entry.required_state_revision:
                self._completed_transition_states[item.state_key] = bool(item.firing)
                return True
            snapshot = dict(self._active)
            snapshot_revision = self._active_revision
        try:
            self._persist_active_state(snapshot)
        except Exception as exc:
            error = safe_exception(exc)
            with self._lock:
                self._last_error = error
            logger.warning(
                "Watchdog reporter active-state persistence failed for %s: %s",
                self.component_id,
                error,
            )
            return False
        with self._lock:
            self._persisted_active_revision = max(
                self._persisted_active_revision, snapshot_revision
            )
            self._completed_transition_states[item.state_key] = bool(item.firing)
        return True

    def _attempt_retry_entry_worker(self, entry: _RetryEntry) -> bool:
        """Attempt one bounded unit of work; never loops on one backend failure."""

        if not entry.transport_delivered:
            try:
                entry.transport_delivered = self._publish_event(entry.item.event)
            except Exception as exc:  # Keep the worker alive after arbitrary backends.
                error = safe_exception(exc)
                with self._lock:
                    self._last_error = error
                logger.exception(
                    "Unexpected watchdog producer failure for %s",
                    self.component_id,
                )
            if not entry.transport_delivered:
                return False
            self._merge_delivered_transition_worker(entry)
        return self._persist_transition_state_worker(entry)

    def _finish_accepted_item_worker(
        self,
        item: _QueuedEvent,
        *,
        delivered: bool,
        suppressed: bool = False,
    ) -> None:
        with self._producer_condition:
            if delivered:
                self._producer_delivered_count += 1
            if suppressed:
                self._producer_suppressed_count += 1
            self._pending_delivery_count = max(0, self._pending_delivery_count - 1)
            if not self._pending_delivery_count:
                self._oldest_pending_accepted_at = 0.0
            if item.state_key and self._state_versions.get(item.state_key) == item.generation:
                self._intent_states.pop(item.state_key, None)
                self._state_versions.pop(item.state_key, None)
            self._producer_condition.notify_all()

    def _record_retry_failure_worker(self, entry: _RetryEntry) -> None:
        entry.attempts += 1
        delay = min(
            self._producer_max_retry_interval_seconds,
            self._producer_retry_interval_seconds
            * (2 ** min(entry.attempts - 1, 10)),
        )
        entry.next_attempt_at = time.monotonic() + delay
        with self._producer_condition:
            self._producer_failed_count += 1
            self._producer_last_failure_at = time.time()
            self._producer_backend_degraded = True
            self._health_marker_dirty = True
            self._shared_health_marker_dirty = True
            self._producer_condition.notify_all()

    def _producer_loop(self) -> None:
        retry_entries: deque[_RetryEntry] = deque()
        ready_entries: deque[_RetryEntry] = deque()
        deferred_by_key: dict[str, deque[_QueuedEvent]] = {}
        blocked_state_keys: set[str] = set()
        with self._lock:
            self._producer_running = True
            self._shared_health_marker_dirty = True
        self._load_active_state_worker()

        def update_backlog_metrics() -> None:
            with self._lock:
                self._producer_retry_backlog_count = len(retry_entries)
                self._producer_deferred_count = sum(
                    len(values) for values in deferred_by_key.values()
                )

        def release_state_key(state_key: str) -> None:
            if not state_key:
                return
            blocked_state_keys.discard(state_key)
            deferred = deferred_by_key.get(state_key)
            if deferred:
                ready_entries.append(_RetryEntry(deferred.popleft()))
                if not deferred:
                    deferred_by_key.pop(state_key, None)

        while True:
            self._publish_latest_heartbeat()
            self._write_producer_health_marker_worker()
            self._write_shared_producer_health_marker_worker()

            entry: _RetryEntry | None = None
            queue_item_taken = False
            if ready_entries:
                entry = ready_entries.popleft()
            else:
                try:
                    queued = self._event_queue.get_nowait()
                except queue.Empty:
                    queued = None
                if queued is not None:
                    queue_item_taken = True
                    if queued.state_key and queued.state_key in blocked_state_keys:
                        deferred_by_key.setdefault(queued.state_key, deque()).append(queued)
                        self._event_queue.task_done()
                        update_backlog_metrics()
                        continue
                    entry = _RetryEntry(queued)

            if entry is None and retry_entries:
                now = time.monotonic()
                for _ in range(len(retry_entries)):
                    candidate = retry_entries.popleft()
                    if entry is None and candidate.next_attempt_at <= now:
                        entry = candidate
                    else:
                        retry_entries.append(candidate)

            if entry is None:
                with self._lock:
                    heartbeat_pending = self._pending_heartbeat is not None
                    pending = self._pending_delivery_count
                if (
                    self._producer_stop.is_set()
                    and not pending
                    and self._event_queue.empty()
                    and not heartbeat_pending
                ):
                    with self._lock:
                        was_degraded = self._producer_backend_degraded
                        self._producer_backend_degraded = False
                        self._producer_running = False
                        self._health_marker_dirty = (
                            self._health_marker_dirty or was_degraded
                        )
                        self._shared_health_marker_dirty = (
                            self._shared_health_marker_dirty or was_degraded
                        )
                    self._write_producer_health_marker_worker(force=True)
                    self._write_shared_producer_health_marker_worker(force=True)
                    break
                wait_seconds = 0.05
                if retry_entries:
                    wait_seconds = min(
                        wait_seconds,
                        max(
                            0.001,
                            min(value.next_attempt_at for value in retry_entries)
                            - time.monotonic(),
                        ),
                    )
                self._producer_wakeup.wait(timeout=wait_seconds)
                self._producer_wakeup.clear()
                continue

            if queue_item_taken:
                self._event_queue.task_done()

            if not entry.transport_delivered and not self._classify_event_worker(entry.item):
                self._finish_accepted_item_worker(
                    entry.item, delivered=False, suppressed=True
                )
                release_state_key(entry.item.state_key)
                update_backlog_metrics()
                continue

            if self._attempt_retry_entry_worker(entry):
                self._finish_accepted_item_worker(entry.item, delivered=True)
                release_state_key(entry.item.state_key)
                update_backlog_metrics()
                with self._lock:
                    if not retry_entries and not deferred_by_key:
                        was_degraded = self._producer_backend_degraded
                        self._producer_backend_degraded = False
                        self._health_marker_dirty = (
                            self._health_marker_dirty or was_degraded
                        )
                        self._shared_health_marker_dirty = (
                            self._shared_health_marker_dirty or was_degraded
                        )
                continue

            self._record_retry_failure_worker(entry)
            if entry.item.state_key:
                blocked_state_keys.add(entry.item.state_key)
            retry_entries.append(entry)
            update_backlog_metrics()

    def flush(self, timeout: float | None = None) -> bool:
        """Wait at most ``timeout`` seconds for accepted events to be processed."""

        wait_seconds = (
            self._producer_drain_timeout_seconds if timeout is None else max(0.0, timeout)
        )
        deadline = time.monotonic() + wait_seconds
        with self._producer_condition:
            while self._pending_delivery_count:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._producer_condition.wait(timeout=remaining)
            return True

    def is_active(
        self,
        event_code: str,
        scope: Mapping[str, Any] | None = None,
    ) -> bool:
        """Return whether this reporter has a persisted active incident.

        This is intended for control-plane recovery gates during process
        startup.  It deliberately uses the exact same event-code/scope key as
        :meth:`transition`, so a restarted process cannot emit a false orphan
        RECOVERED event for an incident it never observed as active.
        """

        code = event_code.strip().lower()
        scope_key = json.dumps(
            redact(dict(scope or {})),
            ensure_ascii=False,
            sort_keys=True,
        )
        state_key = f"{code}:{scope_key}"
        self._wait_for_active_state()
        with self._lock:
            if state_key in self._intent_states:
                return self._intent_states[state_key]
            return state_key in self._active

    def active_incidents(
        self,
        event_codes: Iterable[str] | None = None,
    ) -> tuple[tuple[str, dict[str, Any]], ...]:
        """Return persisted/accepted active identities for restart recovery.

        The scope is decoded from the same canonical state key used by
        :meth:`transition`.  Invalid legacy entries are ignored rather than
        leaking malformed state into a business recovery path.
        """

        allowed = (
            {str(code).strip().lower() for code in event_codes}
            if event_codes is not None
            else None
        )
        self._wait_for_active_state()
        incidents: list[tuple[str, dict[str, Any]]] = []
        with self._lock:
            state_keys = set(self._active)
            for state_key, firing in self._intent_states.items():
                if firing:
                    state_keys.add(state_key)
                else:
                    state_keys.discard(state_key)
        for state_key in state_keys:
            event_code, separator, raw_scope = state_key.partition(":")
            if not separator or (allowed is not None and event_code not in allowed):
                continue
            try:
                scope = json.loads(raw_scope)
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
            if isinstance(scope, dict):
                incidents.append((event_code, scope))
        return tuple(sorted(incidents, key=lambda item: (item[0], json.dumps(item[1], sort_keys=True))))

    def transition_was_delivered(
        self,
        event_code: str,
        firing: bool,
        scope: Mapping[str, Any] | None = None,
    ) -> bool:
        """Return whether this process durably delivered the latest transition."""

        code = event_code.strip().lower()
        scope_key = json.dumps(
            redact(dict(scope or {})),
            ensure_ascii=False,
            sort_keys=True,
        )
        with self._lock:
            return self._completed_transition_states.get(f"{code}:{scope_key}") is firing

    def transition(
        self,
        event_code: str,
        firing: bool,
        severity: Severity | str = Severity.ERROR,
        summary: str = "",
        scope: Mapping[str, Any] | None = None,
        evidence: Mapping[str, Any] | None = None,
        impact: Any = None,
        automatic_action: Any = None,
        runbook_url: str | None = None,
        wecom_route: str = "ops",
        caused_by: str | None = None,
    ) -> AlertEvent | None:
        if not self.enabled or self._closed:
            return None
        code = event_code.strip().lower()
        scope_key = json.dumps(redact(dict(scope or {})), ensure_ascii=False, sort_keys=True)
        state_key = f"{code}:{scope_key}"
        event = AlertEvent.create(
            event_code=code,
            state=AlertState.FIRING if firing else AlertState.RECOVERED,
            severity=severity,
            env=self.environment,
            component_id=self.component_id,
            instance_id=self.instance_id,
            scope=scope,
            summary=summary or code,
            evidence=evidence,
            impact=impact or "",
            automatic_action=automatic_action or "",
            caused_by=caused_by or "",
            owner=self.owner,
            runbook_url=runbook_url if runbook_url is not None else self.runbook_url,
            wecom_route=wecom_route,
        )
        with self._lock:
            if self._closed:
                return None
            if not self._ensure_producer_started():
                return None
            if state_key in self._intent_states:
                projected_firing = self._intent_states[state_key]
            elif self._state_ready.is_set():
                projected_firing = state_key in self._active
            else:
                # Admit either transition without waiting for disk.  The
                # worker loads authoritative state before consuming this item:
                # a duplicate FIRING or true orphan RECOVERED is suppressed,
                # while a restart recovery retains the persisted incident ID.
                # A non-None return means accepted, not delivered; callers that
                # need durable confirmation use transition_was_delivered().
                projected_firing = not firing
            if projected_firing == firing:
                return None
            generation = self._state_versions.get(state_key, 0) + 1
            queued = _QueuedEvent(
                event=event,
                state_key=state_key,
                firing=firing,
                generation=generation,
            )
            if not self._enqueue_locked(queued):
                return None
            self._state_versions[state_key] = generation
            self._intent_states[state_key] = firing
        return event

    def reminder(
        self,
        event_code: str,
        *,
        severity: Severity | str = Severity.ERROR,
        summary: str = "",
        scope: Mapping[str, Any] | None = None,
        evidence: Mapping[str, Any] | None = None,
        impact: str = "",
        automatic_action: str = "",
        wecom_route: str = "ops",
    ) -> AlertEvent | None:
        if not self.enabled or self._closed:
            return None
        code = event_code.strip().lower()
        scope_key = json.dumps(redact(dict(scope or {})), ensure_ascii=False, sort_keys=True)
        state_key = f"{code}:{scope_key}"
        with self._lock:
            if self._closed:
                return None
            if not self._ensure_producer_started():
                return None
            if state_key in self._intent_states:
                projected_firing = self._intent_states[state_key]
            elif self._state_ready.is_set():
                projected_firing = state_key in self._active
            else:
                projected_firing = False
            if not projected_firing:
                return None
            incident_id = self._active.get(state_key, "")
            event = AlertEvent.create(
                event_code=code,
                state=AlertState.REMINDER,
                severity=severity,
                env=self.environment,
                component_id=self.component_id,
                instance_id=self.instance_id,
                incident_id=incident_id,
                scope=scope,
                summary=summary or code,
                evidence=evidence,
                impact=impact,
                automatic_action=automatic_action,
                owner=self.owner,
                runbook_url=self.runbook_url,
                wecom_route=wecom_route,
            )
            return (
                event
                if self._enqueue_locked(
                    _QueuedEvent(event=event, state_key=state_key)
                )
                else None
            )

    def managed_job(
        self,
        event_code: str,
        *,
        deadline: datetime | float | None = None,
        timeout_seconds: float | None = None,
        severity: Severity | str = Severity.ERROR,
        summary: str = "",
        scope: Mapping[str, Any] | None = None,
        impact: str = "",
        wecom_route: str = "ops",
    ) -> "ManagedJobGuard":
        return ManagedJobGuard(
            self,
            event_code=event_code,
            deadline=deadline,
            timeout_seconds=timeout_seconds,
            severity=severity,
            summary=summary,
            scope=scope,
            impact=impact,
            wecom_route=wecom_route,
        )

    def health_snapshot(self) -> dict[str, Any]:
        with self._lock:
            projected_active = set(self._active)
            for state_key, firing in self._intent_states.items():
                if firing:
                    projected_active.add(state_key)
                else:
                    projected_active.discard(state_key)
            outbox = self._outbox
            emergency_outbox = self._emergency_outbox
            snapshot = {
                "component_id": self.component_id,
                "environment": self.environment,
                "enabled": self.enabled and not self._closed,
                "heartbeat_key": self.heartbeat_key,
                "event_stream": self.event_stream,
                "heartbeat_ttl_seconds": self.heartbeat_ttl_seconds,
                "last_heartbeat_attempt_at": self._last_heartbeat_attempt_at,
                "last_heartbeat_success_at": self._last_heartbeat_success_at,
                "last_event_success_at": self._last_event_success_at,
                "last_error": self._last_error,
                "heartbeat_pending": self._pending_heartbeat is not None,
                "active_event_count": len(projected_active),
                "active_state_ready": self._state_ready.is_set(),
                "active_state_load_failed_count": self._state_load_failed_count,
                "producer_queue_capacity": self._producer_queue_size,
                "producer_pending_capacity": self._producer_pending_capacity,
                "producer_queue_depth": self._event_queue.qsize(),
                "producer_pending_count": self._pending_delivery_count,
                "producer_oldest_pending_age_seconds": (
                    max(0.0, time.time() - self._oldest_pending_accepted_at)
                    if self._oldest_pending_accepted_at
                    else 0.0
                ),
                "producer_delivered_count": self._producer_delivered_count,
                "producer_failed_count": self._producer_failed_count,
                "producer_dropped_count": self._producer_dropped_count,
                "producer_overflow_rejected_count": (
                    self._producer_overflow_rejected_count
                ),
                "producer_suppressed_count": self._producer_suppressed_count,
                "producer_retry_backlog_count": self._producer_retry_backlog_count,
                "producer_deferred_count": self._producer_deferred_count,
                "producer_backend_degraded": self._producer_backend_degraded,
                "producer_running": self._producer_running,
                "producer_last_failure_at": self._producer_last_failure_at,
                "producer_last_overflow_at": self._producer_last_overflow_at,
                "producer_health_marker_write_failed_count": (
                    self._producer_marker_write_failed_count
                ),
                "producer_shared_health_marker_write_failed_count": (
                    self._producer_shared_marker_write_failed_count
                ),
                "producer_shared_health_marker_last_write_at": (
                    self._last_shared_health_marker_write_at
                ),
                "producer_shared_health_marker_enabled": (
                    self._shared_health_marker_enabled
                ),
                "producer_alive": bool(
                    self._producer_thread and self._producer_thread.is_alive()
                ),
            }
        # DurableOutbox.counts may touch the filesystem; never hold the state
        # lock while gathering these optional control-plane details.
        snapshot["outbox"] = outbox.counts() if outbox else {}
        snapshot["emergency_outbox"] = (
            emergency_outbox.counts() if emergency_outbox else {}
        )
        return snapshot

    def close(self, timeout: float | None = None) -> bool:
        """Stop accepting events and drain the producer within a finite deadline."""

        drain_timeout = (
            self._producer_drain_timeout_seconds if timeout is None else max(0.0, timeout)
        )
        deadline = time.monotonic() + drain_timeout
        with self._lock:
            self._closed = True
            self._producer_stop.set()
            self._producer_wakeup.set()
            producer_thread = self._producer_thread
        drained = self.flush(timeout=max(0.0, deadline - time.monotonic()))
        if producer_thread and producer_thread is not threading.current_thread():
            producer_thread.join(timeout=max(0.0, deadline - time.monotonic()))
        producer_stopped = not producer_thread or not producer_thread.is_alive()
        if not drained or not producer_stopped:
            with self._lock:
                self._last_error = (
                    "watchdog producer close deadline exceeded; "
                    f"pending={self._pending_delivery_count}"
                )
            logger.warning(
                "Watchdog producer close deadline exceeded for %s; pending=%s",
                self.component_id,
                self._pending_delivery_count,
            )
        if producer_stopped and self._owns_redis and self._redis is not None:
            try:
                self._redis.close()
            except Exception:
                logger.debug("Failed to close watchdog Redis client", exc_info=True)
        return drained and producer_stopped


class PersistentRecoveryGate:
    """Recover a terminal incident only after real, stable success evidence.

    The gate is intentionally process-local while its pending decision comes
    from :class:`WatchdogReporter`'s durable active-state file.  Construct it
    once during startup, call :meth:`observe_success` only after a complete
    healthy control-loop cycle, and call :meth:`observe_failure` when a cycle
    fails.  Event publication remains the reporter's non-blocking queue path.
    """

    def __init__(
        self,
        reporter: Any,
        event_code: str,
        *,
        scope: Mapping[str, Any] | None = None,
        required_successes: int = 1,
        stable_seconds: float = 0.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.reporter = reporter
        self.event_code = event_code.strip().lower()
        self.scope = dict(scope or {})
        self.required_successes = max(1, int(required_successes))
        self.stable_seconds = max(0.0, float(stable_seconds))
        self._clock = clock
        self._successes = 0
        self._healthy_since: float | None = None
        active_check = getattr(reporter, "is_active", None)
        try:
            self._pending = bool(
                active_check(self.event_code, scope=self.scope)
                if callable(active_check)
                else False
            )
        except Exception:
            logger.warning(
                "Watchdog persisted active-state check failed for %s",
                self.event_code,
                exc_info=True,
            )
            self._pending = False

    @property
    def pending(self) -> bool:
        return self._pending

    @property
    def successes(self) -> int:
        return self._successes

    def observe_failure(self) -> None:
        """Reset stability evidence without changing the persisted incident."""

        self._successes = 0
        self._healthy_since = None

    def observe_success(
        self,
        *,
        severity: Severity | str = Severity.ERROR,
        summary: str,
        evidence: Mapping[str, Any] | None = None,
        impact: str = "",
        automatic_action: str = "",
        runbook_url: str | None = None,
        wecom_route: str = "ops",
    ) -> bool:
        """Record one complete healthy cycle and enqueue RECOVERED when stable."""

        if not self._pending:
            return False
        now = self._clock()
        if self._healthy_since is None:
            self._healthy_since = now
        self._successes += 1
        stable_for = max(0.0, now - self._healthy_since)
        if (
            self._successes < self.required_successes
            or stable_for < self.stable_seconds
        ):
            return False
        recovery_evidence = {
            "consecutive_successes": self._successes,
            "stable_seconds": round(stable_for, 3),
            **dict(evidence or {}),
        }
        try:
            event = self.reporter.transition(
                event_code=self.event_code,
                firing=False,
                severity=severity,
                summary=summary,
                scope=self.scope,
                evidence=recovery_evidence,
                impact=impact,
                automatic_action=automatic_action,
                runbook_url=runbook_url,
                wecom_route=wecom_route,
            )
        except Exception:
            logger.warning(
                "Watchdog persisted recovery enqueue failed for %s",
                self.event_code,
                exc_info=True,
            )
            return False
        if event is None:
            return False
        self._pending = False
        return True


class ManagedJobGuard(AbstractContextManager["ManagedJobGuard"]):
    def __init__(
        self,
        reporter: WatchdogReporter,
        *,
        event_code: str,
        deadline: datetime | float | None,
        timeout_seconds: float | None,
        severity: Severity | str,
        summary: str,
        scope: Mapping[str, Any] | None,
        impact: str,
        wecom_route: str,
    ) -> None:
        self.reporter = reporter
        self.event_code = event_code
        if isinstance(deadline, datetime):
            self.deadline = deadline.timestamp()
        elif deadline is None:
            self.deadline = None
        else:
            self.deadline = float(deadline)
        self.timeout_seconds = (
            max(0.0, float(timeout_seconds)) if timeout_seconds is not None else None
        )
        self.severity = severity
        self.summary = summary
        self.scope = dict(scope or {})
        self.impact = impact
        self.wecom_route = wecom_route
        self.started_at = time.time()
        self._finished = False

    def __enter__(self) -> "ManagedJobGuard":
        self.reporter.heartbeat(
            progress={"job": self.event_code, "state": "STARTED", "started_at": self.started_at}
        )
        return self

    def progress(self, **values: Any) -> bool:
        return self.reporter.heartbeat(
            progress={"job": self.event_code, "state": "PROGRESS", **values}
        )

    def complete(self, evidence: Mapping[str, Any] | None = None) -> AlertEvent | None:
        if self._finished:
            return None
        self._finished = True
        return self.reporter.transition(
            self.event_code,
            False,
            severity=self.severity,
            summary=self.summary or f"Managed job {self.event_code} completed",
            scope=self.scope,
            evidence={"duration_seconds": time.time() - self.started_at, **dict(evidence or {})},
            wecom_route=self.wecom_route,
        )

    def fail(self, evidence: Mapping[str, Any] | None = None) -> AlertEvent | None:
        if self._finished:
            return None
        self._finished = True
        return self.reporter.transition(
            self.event_code,
            True,
            severity=self.severity,
            summary=self.summary or f"Managed job {self.event_code} failed",
            scope=self.scope,
            evidence={"duration_seconds": time.time() - self.started_at, **dict(evidence or {})},
            impact=self.impact,
            wecom_route=self.wecom_route,
        )

    def __exit__(self, exc_type: object, exc: BaseException | None, traceback: object) -> bool:
        if self._finished:
            return False
        if exc is not None:
            self.fail({"error": safe_exception(exc)})
        else:
            now = time.time()
            timed_out = self.timeout_seconds is not None and now - self.started_at > self.timeout_seconds
            missed_deadline = self.deadline is not None and now > self.deadline
            if timed_out or missed_deadline:
                self.fail(
                    {
                        "timed_out": timed_out,
                        "missed_deadline": missed_deadline,
                        "deadline": self.deadline,
                    }
                )
            else:
                self.complete()
        return False


class WatchdogHeartbeatPublisher:
    """Reusable daemon publisher for services that lack a periodic loop."""

    def __init__(
        self,
        reporter: WatchdogReporter,
        snapshot_provider: Callable[[], Mapping[str, Any]],
        interval_seconds: float | None = None,
    ) -> None:
        self.reporter = reporter
        self.snapshot_provider = snapshot_provider
        self.interval_seconds = max(
            1.0,
            float(
                interval_seconds
                if interval_seconds is not None
                else os.getenv("WATCHDOG_HEARTBEAT_INTERVAL_SECONDS", "5")
            ),
        )
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run,
            name=f"{self.reporter.component_id}-watchdog-heartbeat",
            daemon=True,
        )
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                snapshot = dict(self.snapshot_provider())
                self.reporter.heartbeat(
                    threads=snapshot.pop("threads", None),
                    progress=snapshot.pop("progress", None),
                    details=snapshot,
                )
            except Exception as exc:
                logger.warning(
                    "Watchdog snapshot provider failed for %s: %s",
                    self.reporter.component_id,
                    safe_exception(exc),
                )
            self._stop.wait(self.interval_seconds)

    def stop(self, timeout: float = 2.0) -> None:
        self._stop.set()
        if self._thread and self._thread is not threading.current_thread():
            self._thread.join(timeout=timeout)
        self.reporter.close()

    close = stop


__all__ = [
    "ManagedJobGuard",
    "WatchdogHeartbeatPublisher",
    "WatchdogReporter",
    "watchdog_heartbeat_key",
]
