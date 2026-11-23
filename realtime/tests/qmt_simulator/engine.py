from __future__ import annotations

import importlib
from dataclasses import dataclass
from typing import Iterable, Mapping


@dataclass(frozen=True)
class SimulatorEvent:
    symbol: str
    period: str
    records: object


class SimulatorController:
    """Explicit test control surface; production binding only sees xtquant APIs."""

    def __init__(self) -> None:
        self._state = importlib.import_module("xtquant._state").STATE

    def reset(self) -> None:
        self._state.reset()

    def configure(
        self,
        *,
        connect_error: BaseException | None = None,
        connected: bool = True,
        subscription_results: Iterable[object] = (),
        run_error_after: int | None = None,
    ) -> None:
        self._state.configure(
            connect_error=connect_error,
            connected=connected,
            subscription_results=tuple(subscription_results),
            run_error_after=run_error_after,
        )

    def emit(self, symbol: str, period: str, records: object) -> None:
        self._state.emit(symbol=symbol, period=period, records=records)

    def snapshot(self) -> Mapping[str, object]:
        return self._state.snapshot()

    def wait_until_running(self, timeout: float = 1.0) -> bool:
        return self._state.run_started.wait(timeout)


__all__ = ["SimulatorController", "SimulatorEvent"]
