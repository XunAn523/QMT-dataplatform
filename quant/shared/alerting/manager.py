"""Central alert manager with non-blocking enqueue and durable dispatch."""

from __future__ import annotations

import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Iterable

from quant.shared.alerting.channels import (
    AlertChannel,
    StructuredLogChannel,
    WeComRobotChannel,
)
from quant.shared.alerting.incident import IncidentStore
from quant.shared.alerting.model import AlertEvent
from quant.shared.alerting.outbox import DurableOutbox
from quant.shared.alerting.redaction import safe_exception

logger = logging.getLogger(__name__)


def _env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


class AlertManager:
    """Owns incident state, durable outbox, and delivery worker."""

    def __init__(
        self,
        environment: str = "dev",
        channels: Iterable[AlertChannel] | None = None,
        outbox: DurableOutbox | None = None,
        incident_store: IncidentStore | None = None,
        *,
        enabled: bool = True,
        dry_run: bool = False,
        worker_interval: float = 1.0,
        max_delivery_attempts: int = 20,
        auto_start: bool = True,
    ) -> None:
        self.environment = environment.strip().lower()
        self.enabled = bool(enabled)
        self.dry_run = bool(dry_run)
        self.worker_interval = max(0.05, float(worker_interval))
        self.max_delivery_attempts = max(1, int(max_delivery_attempts))
        root = Path(os.getenv("WATCHDOG_ALERT_OUTBOX_ROOT", "/cold/scratch/watchdog_alerts"))
        self._emergency_root = Path(
            os.getenv(
                "WATCHDOG_EMERGENCY_ALERT_OUTBOX_ROOT",
                f"/var/lib/xuanling-watchdog/{self.environment}/emergency_alerts",
            )
        )
        if outbox is not None:
            self.outbox = outbox
        else:
            try:
                self.outbox = DurableOutbox(root, self.environment)
            except OSError:
                logger.critical(
                    "Primary watchdog alert outbox is unavailable; using emergency spool",
                    exc_info=True,
                )
                self.outbox = DurableOutbox(self._emergency_root, self.environment)
        self._emergency_outbox: DurableOutbox | None = (
            self.outbox if self.outbox.root.parent == self._emergency_root else None
        )
        state_directory = Path(
            os.getenv(
                "WATCHDOG_ALERT_STATE_DIR",
                f"/var/lib/xuanling-watchdog/{self.environment}/alert_manager",
            )
        )
        self.incidents = incident_store or IncidentStore(state_directory)
        self.channels = list(channels or [StructuredLogChannel()])
        self._attempts: dict[str, int] = {}
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._emit_lock = threading.Lock()
        self._dispatch_lock = threading.Lock()
        self._thread: threading.Thread | None = None
        if self.enabled and auto_start:
            self.start()

    @classmethod
    def from_env(cls, environment: str | None = None, *, auto_start: bool = True) -> "AlertManager":
        env = (environment or os.getenv("QUANT_ENV", "dev")).strip().lower()
        secret_root = Path(
            os.getenv("WATCHDOG_SECRET_DIR", "/opt/quant-platform/config/secrets")
        )
        channels: list[AlertChannel] = [StructuredLogChannel()]
        timeout = float(os.getenv("WATCHDOG_WECOM_TIMEOUT_SECONDS", "3"))
        attempts = int(os.getenv("WATCHDOG_WECOM_MAX_ATTEMPTS", "3"))
        for route in ("trading", "data", "ops"):
            path = os.getenv(
                f"WATCHDOG_WECOM_{route.upper()}_KEY_FILE",
                str(secret_root / f"watchdog_wecom_{env}_{route}_key"),
            )
            channels.append(
                WeComRobotChannel(
                    route=route,
                    key_file=path,
                    timeout_seconds=timeout,
                    max_attempts=attempts,
                )
            )
        return cls(
            environment=env,
            channels=channels,
            enabled=_env_bool("WATCHDOG_ENABLED", False),
            dry_run=_env_bool("WATCHDOG_DRY_RUN", False),
            worker_interval=float(os.getenv("WATCHDOG_DISPATCH_INTERVAL_SECONDS", "1")),
            max_delivery_attempts=int(os.getenv("WATCHDOG_MAX_DELIVERY_ATTEMPTS", "20")),
            auto_start=auto_start,
        )

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        # When an explicit emergency spool is configured, attach it before the
        # worker starts so alerts written there by a previous process are not
        # stranded after the primary disk recovers.
        if (
            self._emergency_outbox is None
            and os.getenv("WATCHDOG_EMERGENCY_ALERT_OUTBOX_ROOT")
        ):
            try:
                self._get_emergency_outbox()
            except OSError:
                logger.error("Emergency watchdog alert outbox is unavailable", exc_info=True)
        stale_seconds = float(os.getenv("WATCHDOG_SENDING_STALE_SECONDS", "60"))
        for outbox in self._delivery_outboxes():
            outbox.recover_stale(stale_seconds)
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._worker,
            name="watchdog-alert-dispatcher",
            daemon=True,
        )
        self._thread.start()

    def emit(self, event: AlertEvent) -> bool:
        if not self.enabled:
            return False
        with self._emit_lock:
            return self._emit_locked(event)

    def _emit_locked(self, event: AlertEvent) -> bool:
        try:
            if event.env != self.environment:
                raise ValueError(
                    f"event env {event.env!r} does not match manager env {self.environment!r}"
                )
            if not self.incidents.accept(event):
                status = self.incidents.delivery_status(event.event_id)
                if status is None:
                    # A different event already owns this transition, or the event is
                    # out of order. It is terminally handled and may be acknowledged.
                    return True
                if status == "enqueued":
                    return True
                # Exact retry after a kill between incident fsync and outbox put.
                if any(outbox.contains(event.event_id) for outbox in self._delivery_outboxes()):
                    self.incidents.mark_enqueued(event.event_id)
                    return True
            self._enqueue_event(event)
            self.incidents.mark_enqueued(event.event_id)
            self._wake.set()
            return True
        except (OSError, ValueError, TypeError) as exc:
            logger.error("Unable to enqueue watchdog event: %s", safe_exception(exc))
            return False

    def _enqueue_event(self, event: AlertEvent) -> None:
        try:
            self.outbox.put(event)
        except OSError:
            logger.critical(
                "Primary watchdog alert outbox write failed; using emergency spool",
                exc_info=True,
            )
            self._get_emergency_outbox().put(event)

    publish = emit
    send = emit
    notify = emit
    dispatch = emit

    def _get_emergency_outbox(self) -> DurableOutbox:
        if self._emergency_outbox is None:
            self._emergency_outbox = DurableOutbox(
                self._emergency_root, self.environment
            )
        return self._emergency_outbox

    def _delivery_outboxes(self) -> list[DurableOutbox]:
        if self._emergency_outbox is None or self._emergency_outbox is self.outbox:
            return [self.outbox]
        return [self.outbox, self._emergency_outbox]

    def _deliver(self, event: AlertEvent) -> tuple[bool, bool, str]:
        matching = [channel for channel in self.channels if channel.supports(event.wecom_route)]
        required = [channel for channel in matching if channel.required]
        if self.dry_run:
            for channel in matching:
                if not channel.required:
                    try:
                        channel.send(event)
                    except Exception:
                        logger.debug("Dry-run log channel failed", exc_info=True)
            return True, False, "dry-run"
        success = True
        retryable = False
        details: list[str] = []
        for channel in matching:
            try:
                result = channel.send(event)
            except Exception as exc:  # Alert dispatch must survive third-party channel bugs.
                success = False if channel.required else success
                retryable = True
                details.append(f"{channel.name}: {safe_exception(exc)}")
                continue
            if channel.required and not result.success:
                success = False
                retryable = retryable or result.retryable
                details.append(f"{channel.name}: {result.detail}")
        if not required:
            return False, True, f"no required channel configured for route {event.wecom_route}"
        return success, retryable, "; ".join(details)

    def dispatch_pending_once(self) -> int:
        # flush() may be called while the background worker is awake.  Serialize
        # claims so a single spool item can never be delivered twice.
        with self._dispatch_lock:
            return self._dispatch_pending_locked()

    def _dispatch_pending_locked(self) -> int:
        processed = 0
        route_groups: dict[
            str,
            list[tuple[DurableOutbox, Path, AlertEvent, tuple[str, int, str]]],
        ] = {}
        for outbox in self._delivery_outboxes():
            for claimed in outbox.claim_batch():
                try:
                    event = outbox.read(claimed)
                except (OSError, ValueError, TypeError, KeyError) as exc:
                    outbox.mark_dead(claimed, safe_exception(exc))
                    processed += 1
                    continue
                try:
                    persisted_ns = claimed.stat().st_mtime_ns
                except OSError:
                    persisted_ns = 0
                order = (event.occurred_at, persisted_ns, event.event_id)
                route_groups.setdefault(event.wecom_route, []).append(
                    (outbox, claimed, event, order)
                )
        if not route_groups:
            return processed
        for group in route_groups.values():
            group.sort(key=lambda item: item[3])
        # One slow/broken robot must only hold its own route.  Primary and
        # emergency spools are merged before grouping so an older FIRING retry
        # blocks a newer RECOVERED on the same route across both stores.
        with ThreadPoolExecutor(
            max_workers=len(route_groups),
            thread_name_prefix="watchdog-alert-route",
        ) as executor:
            futures = [
                executor.submit(self._deliver_route_group, group)
                for group in route_groups.values()
            ]
            processed += sum(future.result() for future in futures)
        return processed

    def _deliver_route_group(
        self,
        group: list[tuple[DurableOutbox, Path, AlertEvent, tuple[str, int, str]]],
    ) -> int:
        processed = 0
        for index, (outbox, claimed, event, _order) in enumerate(group):
            if self._stop.is_set():
                outbox.release(claimed)
                for pending_outbox, pending, _, _ in group[index + 1 :]:
                    pending_outbox.release(pending)
                break
            success, retryable, detail = self._deliver(event)
            if success:
                outbox.mark_sent(claimed)
                self._attempts.pop(event.event_id, None)
            else:
                attempt = self._attempts.get(event.event_id, 0) + 1
                self._attempts[event.event_id] = attempt
                if not retryable or attempt >= self.max_delivery_attempts:
                    outbox.mark_dead(claimed, detail)
                    self._attempts.pop(event.event_id, None)
                else:
                    outbox.release(claimed)
                    # Preserve state transition order for this robot route while
                    # allowing the other route workers to make progress.
                    for pending_outbox, pending, _, _ in group[index + 1 :]:
                        pending_outbox.release(pending)
                    processed += 1
                    break
            processed += 1
        return processed

    def _worker(self) -> None:
        while not self._stop.is_set():
            try:
                self.dispatch_pending_once()
            except Exception as exc:  # A corrupt event must not kill future dispatch.
                logger.exception("Watchdog dispatcher iteration failed: %s", safe_exception(exc))
            self._wake.wait(self.worker_interval)
            self._wake.clear()

    def flush(self, timeout: float = 5.0) -> bool:
        deadline = time.monotonic() + max(0.0, timeout)
        while time.monotonic() <= deadline:
            self.dispatch_pending_once()
            counts = [outbox.counts() for outbox in self._delivery_outboxes()]
            if all(item["pending"] == 0 and item["sending"] == 0 for item in counts):
                return True
            time.sleep(min(self.worker_interval, 0.05))
        return False

    def close(self) -> None:
        self._stop.set()
        self._wake.set()
        if self._thread and self._thread is not threading.current_thread():
            self._thread.join(timeout=max(1.0, self.worker_interval * 2))
        for channel in self.channels:
            try:
                channel.close()
            except Exception:
                logger.debug("Failed to close alert channel %s", channel.name, exc_info=True)

    def __enter__(self) -> "AlertManager":
        self.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
