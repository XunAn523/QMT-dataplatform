"""Monotonic wall-clock watermark scheduler for finalized realtime bars."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from threading import Event, Lock, Thread
from time import time_ns
from typing import Callable

from realtime.streaming.service import RealtimeService


class BarWatermarkSchedulerError(RuntimeError):
    """The scheduler lifecycle or clock violated its fail-closed contract."""


class BarWatermarkSchedulerState(StrEnum):
    STOPPED = "stopped"
    RUNNING = "running"
    FAILED = "failed"


@dataclass(frozen=True)
class BarWatermarkSchedulerSnapshot:
    state: BarWatermarkSchedulerState
    thread_alive: bool
    tick_total: int
    last_watermark_utc_ns: int | None
    failure_type: str | None


class BarWatermarkScheduler:
    """Advance bar finality from time even when no new market event arrives."""

    def __init__(
        self,
        *,
        service: RealtimeService,
        source_ids: tuple[str, ...] = ("qmt",),
        interval_seconds: float = 1.0,
        clock_ns: Callable[[], int] = time_ns,
    ) -> None:
        if (
            not source_ids
            or len(set(source_ids)) != len(source_ids)
            or any(not source_id for source_id in source_ids)
        ):
            raise BarWatermarkSchedulerError(
                "watermark scheduler source_ids must be unique non-empty text"
            )
        if interval_seconds <= 0:
            raise BarWatermarkSchedulerError(
                "watermark scheduler interval must be positive"
            )
        self._service = service
        self._source_ids = source_ids
        self._interval_seconds = interval_seconds
        self._clock_ns = clock_ns
        self._stop = Event()
        self._thread: Thread | None = None
        self._state = BarWatermarkSchedulerState.STOPPED
        self._tick_total = 0
        self._last_watermark_utc_ns: int | None = None
        self._failure_type: str | None = None
        self._lock = Lock()

    def tick(self) -> int:
        watermark = self._clock_ns()
        if not isinstance(watermark, int) or isinstance(watermark, bool) or watermark < 0:
            raise BarWatermarkSchedulerError(
                "watermark scheduler clock must return non-negative integer nanoseconds"
            )
        with self._lock:
            previous = self._last_watermark_utc_ns
        if previous is not None and watermark < previous:
            raise BarWatermarkSchedulerError("watermark scheduler clock moved backwards")
        for source_id in self._source_ids:
            self._service.advance_bar_watermark(
                source_id=source_id,
                watermark_ns=watermark,
            )
        with self._lock:
            self._tick_total += 1
            self._last_watermark_utc_ns = watermark
        return watermark

    def start(self) -> None:
        with self._lock:
            if self._state is not BarWatermarkSchedulerState.STOPPED or self._thread is not None:
                raise BarWatermarkSchedulerError("watermark scheduler is already started")
            self._stop.clear()
            self._failure_type = None
            self._state = BarWatermarkSchedulerState.RUNNING
            self._thread = Thread(
                target=self._run,
                name="qmt-bar-watermark",
                daemon=False,
            )
            self._thread.start()

    def stop(self, *, final_tick: bool = False, timeout_seconds: float = 5.0) -> None:
        if timeout_seconds <= 0:
            raise BarWatermarkSchedulerError(
                "watermark scheduler stop timeout must be positive"
            )
        with self._lock:
            thread = self._thread
            if thread is None:
                raise BarWatermarkSchedulerError("watermark scheduler is not started")
            self._stop.set()
        thread.join(timeout_seconds)
        if thread.is_alive():
            raise BarWatermarkSchedulerError(
                "watermark scheduler did not stop within its timeout"
            )
        with self._lock:
            self._thread = None
            failed = self._state is BarWatermarkSchedulerState.FAILED
            if not failed:
                self._state = BarWatermarkSchedulerState.STOPPED
        if final_tick and not failed:
            self.tick()

    def snapshot(self) -> BarWatermarkSchedulerSnapshot:
        with self._lock:
            return BarWatermarkSchedulerSnapshot(
                state=self._state,
                thread_alive=self._thread is not None and self._thread.is_alive(),
                tick_total=self._tick_total,
                last_watermark_utc_ns=self._last_watermark_utc_ns,
                failure_type=self._failure_type,
            )

    def _run(self) -> None:
        try:
            while not self._stop.is_set():
                self.tick()
                if self._stop.wait(self._interval_seconds):
                    return
        except Exception as error:
            with self._lock:
                self._state = BarWatermarkSchedulerState.FAILED
                self._failure_type = type(error).__name__


__all__ = [
    "BarWatermarkScheduler",
    "BarWatermarkSchedulerError",
    "BarWatermarkSchedulerSnapshot",
    "BarWatermarkSchedulerState",
]
