from __future__ import annotations

import queue
import threading
from collections import deque
from dataclasses import dataclass


@dataclass(frozen=True)
class _Subscription:
    symbols: tuple[str, ...]
    period: str
    callback: object


class _Client:
    def __init__(self, state: "_SimulatorState") -> None:
        self._state = state

    def is_connected(self) -> bool:
        return self._state.connected


class _SimulatorState:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self.reset()

    def reset(self) -> None:
        with getattr(self, "_lock", threading.RLock()):
            self.token_set = False
            self.index_mirror_enabled = False
            self.initialized = False
            self.listening = False
            self.connected = False
            self.listen_port: int | None = None
            self.run_started = threading.Event()
            self.run_exited = threading.Event()
            self.stop = threading.Event()
            self.events: queue.Queue[tuple[str, str, object]] = queue.Queue()
            self.subscriptions: dict[int, _Subscription] = {}
            self.next_subscription_id = 1
            self.connect_error: BaseException | None = None
            self.connect_result = True
            self.subscription_results: deque[object] = deque()
            self.run_error_after: int | None = None
            self.dispatched = 0
            self.calls: list[tuple[str, tuple[object, ...]]] = []

    def configure(
        self,
        *,
        connect_error: BaseException | None,
        connected: bool,
        subscription_results: tuple[object, ...],
        run_error_after: int | None,
    ) -> None:
        with self._lock:
            self.connect_error = connect_error
            self.connect_result = connected
            self.subscription_results = deque(subscription_results)
            self.run_error_after = run_error_after

    def emit(self, *, symbol: str, period: str, records: object) -> None:
        self.events.put_nowait((symbol, period, records))

    def snapshot(self) -> dict[str, object]:
        with self._lock:
            return {
                "initialized": self.initialized,
                "listening": self.listening,
                "connected": self.connected,
                "run_started": self.run_started.is_set(),
                "run_exited": self.run_exited.is_set(),
                "subscription_ids": tuple(self.subscriptions),
                "dispatched": self.dispatched,
                "calls": tuple(self.calls),
            }

    def run(self) -> None:
        if not self.connected:
            raise RuntimeError("xtdata.run requires an active connection")
        self.run_started.set()
        self.calls.append(("run", ()))
        try:
            while self.connected and not self.stop.is_set():
                try:
                    symbol, period, records = self.events.get(timeout=0.02)
                except queue.Empty:
                    continue
                try:
                    callbacks = [
                        sub.callback
                        for sub in tuple(self.subscriptions.values())
                        if symbol in sub.symbols and sub.period == period
                    ]
                    for callback in callbacks:
                        callback({symbol: records})
                        self.dispatched += 1
                        if (
                            self.run_error_after is not None
                            and self.dispatched >= self.run_error_after
                        ):
                            raise RuntimeError("injected xtdata.run failure")
                finally:
                    self.events.task_done()
        finally:
            self.run_exited.set()


STATE = _SimulatorState()
CLIENT = _Client(STATE)
