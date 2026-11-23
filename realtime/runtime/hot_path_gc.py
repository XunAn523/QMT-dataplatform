"""Process-wide GC policy for stateful realtime workers.

CPython reference counting reclaims the acyclic per-message objects used by the
fitters immediately.  Automatic cyclic collections, especially generation 2,
can nevertheless stop every thread in the process for tens of milliseconds.
The guard performs one collection before the worker becomes ready and then
keeps automatic cyclic GC out of the hot loop.  It never collects periodically;
long-running memory safety is enforced through the existing bounded-state and
RSS telemetry gates.
"""

from __future__ import annotations

import gc
from types import TracebackType


class HotPathGcGuard:
    """Disable automatic cyclic GC while a stateful hot worker is serving."""

    def __init__(self) -> None:
        self._active = False
        self._was_enabled = False
        self._startup_collected = 0

    def __enter__(self) -> "HotPathGcGuard":
        if self._active:
            raise RuntimeError("hot-path GC guard cannot be entered twice")
        self._was_enabled = gc.isenabled()
        if self._was_enabled:
            self._startup_collected = gc.collect()
            gc.disable()
        self._active = True
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        del exc_type, exc_value, traceback
        if self._was_enabled:
            gc.enable()
        self._active = False

    def snapshot(self) -> dict[str, int]:
        """Return allocation counters without scanning the tracked object graph."""

        allocation_counts = gc.get_count()
        generation_stats = gc.get_stats()
        metrics = {
            "gc_guard_active": int(self._active),
            "gc_automatic_enabled": int(gc.isenabled()),
            "gc_startup_collected_total": self._startup_collected,
            "gc_uncollectable_total": len(gc.garbage),
        }
        for generation, count in enumerate(allocation_counts):
            metrics[f"gc_generation_{generation}_allocation_count"] = count
        for generation, stats in enumerate(generation_stats):
            metrics[f"gc_generation_{generation}_collections_total"] = int(
                stats["collections"]
            )
            metrics[f"gc_generation_{generation}_collected_total"] = int(
                stats["collected"]
            )
            metrics[f"gc_generation_{generation}_uncollectable_total"] = int(
                stats["uncollectable"]
            )
        return metrics


__all__ = ["HotPathGcGuard"]
