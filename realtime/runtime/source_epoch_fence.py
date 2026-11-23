"""Candidate local fence for a *verified* shared-source control stream.

Transport heartbeats only establish that the control stream is alive. They do
not establish vendor connectivity, market freshness or ten-level completeness.
Callers must validate the control producer and independently validate each
calibration before recording it here. This primitive is not yet wired to a
production publisher or consumer.
"""

from __future__ import annotations


class SourceFenceError(RuntimeError):
    """The shared-source control stream cannot safely advance."""


def _positive(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


class SourceEpochFence:
    def __init__(self, *, symbols: tuple[str, ...], timeout_ns: int, max_symbols: int = 10_000):
        if (not isinstance(symbols, tuple) or not _positive(max_symbols)
                or not symbols or len(symbols) > max_symbols
                or any(not isinstance(s, str) or not s or len(s) > 64 for s in symbols)
                or len(set(symbols)) != len(symbols)):
            raise SourceFenceError("invalid symbols")
        if not _positive(timeout_ns):
            raise SourceFenceError("invalid timeout")
        self._symbols = frozenset(symbols)
        self._timeout_ns = timeout_ns
        self._session: str | None = None
        self._generation = 0
        self._sequence = 0
        self._last_heartbeat: int | None = None
        self._clock = 0
        self._calibrated: set[str] = set()
        self._observed_heartbeat: int | None = None
        self._unavailable_reason = 'NO_HEARTBEAT'

    def _advance(self, now_ns: int) -> None:
        if (not isinstance(now_ns, int) or isinstance(now_ns, bool)
                or now_ns < self._clock):
            raise SourceFenceError("invalid or regressed monotonic clock")
        self._clock = now_ns
        if self._last_heartbeat is not None and now_ns - self._last_heartbeat > self._timeout_ns:
            self._last_heartbeat = None
            self._calibrated.clear()
            self._unavailable_reason = 'HEARTBEAT_TIMEOUT'

    def heartbeat(self, *, session_id: str, generation: int, sequence: int, now_ns: int) -> None:
        self._advance(now_ns)
        if (not isinstance(session_id, str) or not session_id or len(session_id) > 128
                or not _positive(generation) or not _positive(sequence)):
            raise SourceFenceError("invalid source heartbeat")
        if generation < self._generation or (generation == self._generation and session_id != self._session):
            raise SourceFenceError("source epoch regression or conflict")
        if generation == self._generation and sequence <= self._sequence:
            raise SourceFenceError("source heartbeat sequence did not advance")
        if generation > self._generation:
            self._session = session_id
            self._generation = generation
            self._calibrated.clear()
        self._sequence = sequence
        self._last_heartbeat = now_ns
        self._observed_heartbeat = now_ns
        self._unavailable_reason = 'AVAILABLE'

    def disconnected(self, *, now_ns: int) -> None:
        self._advance(now_ns)
        self._last_heartbeat = None
        self._calibrated.clear()
        self._unavailable_reason = 'DISCONNECTED'

    def diagnostics(self, *, now_ns: int, session_id=None, generation=None) -> dict:
        """Report the actual gate without extending liveness or losing timeout age."""
        self._advance(now_ns)
        available = self._last_heartbeat is not None
        mismatch = session_id is not None and (session_id, generation) != (self._session, self._generation)
        return dict(reason=self._unavailable_reason if not available else
                    'EPOCH_MISMATCH' if mismatch else 'AVAILABLE', transport_available=available,
                    source_session_id=self._session, source_generation=self._generation,
                    heartbeat_sequence=self._sequence, timeout_ns=self._timeout_ns,
                    heartbeat_age_ns=None if self._observed_heartbeat is None else now_ns - self._observed_heartbeat)

    def transport_available(self, *, now_ns: int) -> bool:
        self._advance(now_ns)
        return self._last_heartbeat is not None

    def allows_epoch(self, *, session_id: str, generation: int, now_ns: int) -> bool:
        """Fence transport by the latest live source identity, not market quality."""
        self._advance(now_ns)
        return (self._last_heartbeat is not None and session_id == self._session
                and type(generation) is int and generation == self._generation)

    def allows_symbol(self, symbol: str | None) -> bool:
        """Accept configured symbols and all-symbol control gaps only."""
        return symbol is None or symbol in self._symbols

    def calibrated(self, symbol: str, *, session_id: str, generation: int, now_ns: int) -> None:
        self._advance(now_ns)
        if symbol not in self._symbols:
            raise SourceFenceError("unknown symbol")
        if session_id != self._session or generation != self._generation:
            raise SourceFenceError("calibration source epoch mismatch")
        if self._last_heartbeat is None:
            raise SourceFenceError("source control unavailable")
        self._calibrated.add(symbol)

    def calibration_valid(self, symbol: str, *, now_ns: int) -> bool:
        """Whether calibration survived this fence; this is not market readiness."""
        self._advance(now_ns)
        if symbol not in self._symbols:
            raise SourceFenceError("unknown symbol")
        return self._last_heartbeat is not None and symbol in self._calibrated
