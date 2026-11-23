"""Pure L2-primary/L1-fallback quote selection state machine.

This module intentionally has no Redis, HTTP or service lifecycle dependencies.
The canonical worker is the sole owner of :class:`QuoteSourceSelector`; consumers
only validate and transport the resulting ``selected_quote.v1`` document.
"""

from __future__ import annotations

import copy
import time
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Callable, Mapping, Sequence
from zoneinfo import ZoneInfo


CONTRACT_VERSION = "selected_quote.v1"
SCHEMA_VERSION = 2
_SHANGHAI = ZoneInfo("Asia/Shanghai")


class QuoteSource(str, Enum):
    L2 = "L2"
    L1 = "L1"
    NONE = "NONE"


class QuoteSourceState(str, Enum):
    L2_PRIMARY = "L2_PRIMARY"
    L2_SUSPECT = "L2_SUSPECT"
    L1_FALLBACK = "L1_FALLBACK"
    NO_FRESH_SOURCE = "NO_FRESH_SOURCE"


class QuoteFallbackReason(str, Enum):
    L2_STALE = "l2_stale"
    L2_MISSING = "l2_missing"
    L2_INVALID = "l2_invalid"
    L2_NOT_ENTITLED = "l2_not_entitled"
    L2_NOT_SUBSCRIBED = "l2_not_subscribed"
    L1_STALE = "l1_stale"
    L1_MISSING = "l1_missing"
    SELECTOR_UNAVAILABLE = "selector_unavailable"


@dataclass(frozen=True, slots=True)
class QuoteSelectionConfig:
    l2_stale_after_ms: int = 2_000
    l1_stale_after_ms: int = 2_000
    l2_failure_confirm_samples: int = 3
    l2_recovery_samples: int = 3
    l2_recovery_window_ms: int = 3_000

    def __post_init__(self) -> None:
        for field_name in (
            "l2_stale_after_ms",
            "l1_stale_after_ms",
            "l2_failure_confirm_samples",
            "l2_recovery_samples",
            "l2_recovery_window_ms",
        ):
            if int(getattr(self, field_name)) <= 0:
                raise ValueError(f"{field_name} must be positive")


@dataclass(frozen=True, slots=True)
class SourceEvaluation:
    source: QuoteSource
    symbol: str
    valid: bool
    fresh: bool
    status: str
    reason: str | None
    source_ts_ms: int
    source_ts_ns: str
    source_age_ms: int | None
    last_price: float | None
    bids: tuple[dict[str, float], ...]
    asks: tuple[dict[str, float], ...]
    level_count: int
    event_seq: int
    payload: Mapping[str, Any] | None = field(default=None, compare=False, repr=False)


@dataclass(slots=True)
class SymbolSelectionState:
    state: QuoteSourceState = QuoteSourceState.L2_PRIMARY
    last_selected_source: QuoteSource = QuoteSource.NONE
    suspect_samples: int = 0
    recovery_samples: int = 0
    recovery_started_ms: int = 0
    last_l2_source_ts_ms: int = 0
    last_l1_source_ts_ms: int = 0
    producer_epoch: str = ""
    selection_seq: int = 0
    last_valid_quote: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class SelectedQuote:
    contract_version: str
    schema_version: int
    symbol: str
    selected_source: str
    source_state: str
    fallback_reason: str | None
    market_phase: str
    source_ts_ms: int | None
    source_ts_ns: str | None
    source_age_ms: int | None
    receipt_ts_ms: int
    producer_epoch: str
    event_seq: int
    selection_seq: int
    level_count: int
    freshness_ttl_ms: int
    selected_source_fresh: bool
    last_price: float | None
    price_source_ts_ms: int | None
    price_fresh: bool
    bids: tuple[dict[str, float], ...]
    asks: tuple[dict[str, float], ...]
    book_source_ts_ms: int | None
    book_fresh: bool
    last_valid_quote: dict[str, Any] | None
    l2_status: str
    l1_status: str
    stale: bool

    def to_dict(self) -> dict[str, Any]:
        value = asdict(self)
        value["bids"] = [dict(row) for row in self.bids]
        value["asks"] = [dict(row) for row in self.asks]
        return value


def _coerce_float(value: Any) -> float | None:
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if result > 0 else None


def coerce_epoch_ms(value: Any) -> int | None:
    """Normalize seconds/ms/us/ns Unix values without inventing receipt time."""
    if value in (None, ""):
        return None
    text = str(value).strip()
    # QMT native ``time`` is an exchange-local calendar marker, commonly
    # YYYYMMDDHHMMSSmmm (17 digits), not Unix nanoseconds. It must be decoded
    # before the generic magnitude rules below or it lands near 1970.
    if text.isdigit() and len(text) in {14, 17}:
        try:
            year = int(text[:4])
            if 1990 <= year <= 2200:
                value_without_ms = text[:14]
                milliseconds = int(text[14:17]) if len(text) == 17 else 0
                parsed = datetime.strptime(value_without_ms, "%Y%m%d%H%M%S").replace(
                    tzinfo=_SHANGHAI
                )
                return int(parsed.timestamp() * 1_000) + milliseconds
        except (TypeError, ValueError):
            return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if number <= 0:
        return None
    if number > 1e16:
        return int(number / 1_000_000)
    if number > 1e13:
        return int(number / 1_000)
    if number > 1e11:
        return int(number)
    if number > 1e9:
        return int(number * 1_000)
    return None


def extract_source_ts_ms(payload: Mapping[str, Any]) -> int | None:
    for key in (
        "source_ts_ms",
        "source_ts_ns",
        "source_ts",
        "source_timestamp",
        "timestamp",
        "time",
        "datetime",
        "event_time",
    ):
        value = coerce_epoch_ms(payload.get(key))
        if value is not None:
            return value
    return None


def _source_ts_ns(payload: Mapping[str, Any], source_ts_ms: int) -> str:
    raw = payload.get("source_ts_ns")
    if raw not in (None, ""):
        try:
            return str(int(raw))
        except (TypeError, ValueError):
            pass
    return str(source_ts_ms * 1_000_000)


def _market_is_live(market_phase: str) -> bool:
    return market_phase.strip().upper() in {
        "OPEN",
        "CONTINUOUS",
        "AUCTION",
        "CLOSING_AUCTION",
    }


def _levels_from_arrays(
    prices: Any,
    volumes: Any,
    *,
    limit: int,
) -> tuple[dict[str, float], ...]:
    if not isinstance(prices, Sequence) or isinstance(prices, (str, bytes)):
        return ()
    if not isinstance(volumes, Sequence) or isinstance(volumes, (str, bytes)):
        return ()
    levels: list[dict[str, float]] = []
    for price_value, volume_value in zip(prices[:limit], volumes[:limit]):
        price = _coerce_float(price_value)
        try:
            volume = float(volume_value)
        except (TypeError, ValueError):
            continue
        if price is not None and volume >= 0:
            levels.append({"price": price, "volume": volume})
    return tuple(levels)


def _levels_from_numbered(
    payload: Mapping[str, Any],
    side: str,
    *,
    limit: int,
) -> tuple[dict[str, float], ...]:
    levels: list[dict[str, float]] = []
    for index in range(1, limit + 1):
        price = _coerce_float(
            payload.get(f"{side}{index}_price", payload.get(f"{side}{index}"))
        )
        volume_value = payload.get(
            f"{side}{index}_vol", payload.get(f"{side}{index}_volume", 0)
        )
        try:
            volume = float(volume_value)
        except (TypeError, ValueError):
            continue
        if price is not None and volume >= 0:
            levels.append({"price": price, "volume": volume})
    return tuple(levels)


def _evaluation(
    source: QuoteSource,
    symbol: str,
    payload: Mapping[str, Any] | None,
    *,
    now_ms: int,
    stale_after_ms: int,
    market_phase: str,
) -> SourceEvaluation:
    missing_reason = (
        QuoteFallbackReason.L2_MISSING.value
        if source is QuoteSource.L2
        else QuoteFallbackReason.L1_MISSING.value
    )
    if not isinstance(payload, Mapping):
        return SourceEvaluation(
            source, symbol, False, False, "MISSING", missing_reason, 0, "", None,
            None, (), (), 0, 0, None,
        )

    payload_symbol = str(payload.get("symbol") or symbol).strip()
    if payload_symbol != symbol:
        return SourceEvaluation(
            source, symbol, False, False, "INVALID", "symbol_mismatch", 0, "", None,
            None, (), (), 0, 0, payload,
        )

    subscription_status = str(
        payload.get("subscription_status") or payload.get("status") or ""
    ).strip().lower().replace("_", "-")
    if source is QuoteSource.L2 and subscription_status in {
        "not-entitled",
        "not-subscribed",
        "circuit-open",
    }:
        reason = {
            "not-entitled": QuoteFallbackReason.L2_NOT_ENTITLED.value,
            "not-subscribed": QuoteFallbackReason.L2_NOT_SUBSCRIBED.value,
            "circuit-open": QuoteFallbackReason.L2_INVALID.value,
        }[subscription_status]
        return SourceEvaluation(
            source, symbol, False, False, subscription_status.upper(), reason, 0, "", None,
            None, (), (), 0, int(payload.get("event_seq") or 0), payload,
        )

    source_ts_ms = extract_source_ts_ms(payload)
    last_price = _coerce_float(
        payload.get("lastPrice") if source is QuoteSource.L2 else payload.get("last_price")
    )
    if last_price is None:
        last_price = _coerce_float(payload.get("last_price") or payload.get("lastPrice"))

    max_levels = 10 if source is QuoteSource.L2 else 5
    bids = _levels_from_arrays(
        payload.get("bidPrice"), payload.get("bidVol"), limit=max_levels
    ) or _levels_from_numbered(payload, "bid", limit=max_levels)
    asks = _levels_from_arrays(
        payload.get("askPrice"), payload.get("askVol"), limit=max_levels
    ) or _levels_from_numbered(payload, "ask", limit=max_levels)
    event_seq_value = payload.get("event_seq", payload.get("seq", 0))
    try:
        event_seq = int(event_seq_value or 0)
    except (TypeError, ValueError):
        event_seq = 0

    invalid = bool(payload.get("stale")) or not source_ts_ms or last_price is None
    # A-share limit-up/limit-down books can legitimately have only one side.
    # Reject the book only when neither side contains a real level; never turn
    # a legal one-sided L2 book into a global NONE/fallback state.
    invalid = invalid or (not bids and not asks)
    if invalid:
        reason = (
            QuoteFallbackReason.L2_INVALID.value
            if source is QuoteSource.L2
            else QuoteFallbackReason.L1_MISSING.value
        )
        return SourceEvaluation(
            source,
            symbol,
            False,
            False,
            "INVALID",
            reason,
            int(source_ts_ms or 0),
            _source_ts_ns(payload, source_ts_ms) if source_ts_ms else "",
            max(0, now_ms - source_ts_ms) if source_ts_ms else None,
            last_price,
            bids,
            asks,
            len(bids),
            event_seq,
            payload,
        )

    age_ms = max(0, now_ms - source_ts_ms)
    fresh = not _market_is_live(market_phase) or age_ms <= stale_after_ms
    reason = None
    if not fresh:
        reason = (
            QuoteFallbackReason.L2_STALE.value
            if source is QuoteSource.L2
            else QuoteFallbackReason.L1_STALE.value
        )
    return SourceEvaluation(
        source,
        symbol,
        True,
        fresh,
        "FRESH" if fresh else "STALE",
        reason,
        source_ts_ms,
        _source_ts_ns(payload, source_ts_ms),
        age_ms,
        last_price,
        bids,
        asks,
        min(max_levels, max(len(bids), len(asks))),
        event_seq,
        payload,
    )


class QuoteSourceSelector:
    """Per-symbol hysteretic selector. Only the canonical worker may own it."""

    def __init__(
        self,
        config: QuoteSelectionConfig | None = None,
        *,
        producer_epoch: str | None = None,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self.config = config or QuoteSelectionConfig()
        self.producer_epoch = producer_epoch or f"selector-{uuid.uuid4().hex}"
        self._clock_ms = clock_ms or (lambda: int(time.time() * 1_000))
        self._states: dict[str, SymbolSelectionState] = {}

    def _state(self, symbol: str) -> SymbolSelectionState:
        state = self._states.get(symbol)
        if state is None:
            state = SymbolSelectionState(producer_epoch=self.producer_epoch)
            self._states[symbol] = state
        return state

    def reset_epoch(self, producer_epoch: str) -> None:
        if not producer_epoch:
            raise ValueError("producer_epoch is required")
        self.producer_epoch = producer_epoch
        self._states.clear()

    def evaluate_l2(
        self,
        symbol: str,
        l2_payload: Mapping[str, Any] | None,
        context: Mapping[str, Any] | None = None,
    ) -> SourceEvaluation:
        context = context or {}
        return _evaluation(
            QuoteSource.L2,
            symbol,
            l2_payload,
            now_ms=int(context.get("now_ms") or self._clock_ms()),
            stale_after_ms=self.config.l2_stale_after_ms,
            market_phase=str(context.get("market_phase") or "OPEN"),
        )

    def evaluate_l1(
        self,
        symbol: str,
        l1_payload: Mapping[str, Any] | None,
        context: Mapping[str, Any] | None = None,
    ) -> SourceEvaluation:
        context = context or {}
        return _evaluation(
            QuoteSource.L1,
            symbol,
            l1_payload,
            now_ms=int(context.get("now_ms") or self._clock_ms()),
            stale_after_ms=self.config.l1_stale_after_ms,
            market_phase=str(context.get("market_phase") or "OPEN"),
        )

    @staticmethod
    def needs_l1(symbol: str, l2_evaluation: SourceEvaluation) -> bool:
        del symbol
        return not (l2_evaluation.valid and l2_evaluation.fresh)

    def _confirm_l2_recovery(
        self,
        state: SymbolSelectionState,
        evaluation: SourceEvaluation,
        now_ms: int,
    ) -> bool:
        advanced = evaluation.source_ts_ms > state.last_l2_source_ts_ms
        if not advanced:
            return False
        if (
            not state.recovery_started_ms
            or now_ms - state.recovery_started_ms > self.config.l2_recovery_window_ms
        ):
            state.recovery_started_ms = now_ms
            state.recovery_samples = 1
        else:
            state.recovery_samples += 1
        state.last_l2_source_ts_ms = evaluation.source_ts_ms
        return state.recovery_samples >= self.config.l2_recovery_samples

    def select(
        self,
        symbol: str,
        l2_evaluation: SourceEvaluation,
        l1_payload_or_none: Mapping[str, Any] | None,
        context: Mapping[str, Any] | None = None,
    ) -> SelectedQuote:
        context = context or {}
        now_ms = int(context.get("now_ms") or self._clock_ms())
        market_phase = str(context.get("market_phase") or "OPEN")
        deadline_expired = bool(context.get("deadline_expired"))
        state = self._state(symbol)
        state.selection_seq += 1
        l1 = self.evaluate_l1(symbol, l1_payload_or_none, {
            "now_ms": now_ms,
            "market_phase": market_phase,
        })
        if l1.source_ts_ms:
            state.last_l1_source_ts_ms = max(state.last_l1_source_ts_ms, l1.source_ts_ms)

        l2_fresh = l2_evaluation.valid and l2_evaluation.fresh
        structural_l2_failure = l2_evaluation.reason in {
            QuoteFallbackReason.L2_NOT_ENTITLED.value,
            QuoteFallbackReason.L2_NOT_SUBSCRIBED.value,
        }
        selected: SourceEvaluation | None = None
        fallback_reason: str | None = None

        # A currently valid and fresh L2 orderbook is authoritative regardless
        # of the symbol's previous fallback state. Recovery hysteresis must not
        # keep serving L1 after the primary source is healthy again.
        if l2_fresh:
            state.state = QuoteSourceState.L2_PRIMARY
            state.suspect_samples = 0
            state.recovery_samples = 0
            state.recovery_started_ms = 0
            state.last_l2_source_ts_ms = max(
                state.last_l2_source_ts_ms, l2_evaluation.source_ts_ms
            )
            selected = l2_evaluation
        elif state.state in {
            QuoteSourceState.L1_FALLBACK,
            QuoteSourceState.NO_FRESH_SOURCE,
        }:
            if l1.valid and l1.fresh:
                state.state = QuoteSourceState.L1_FALLBACK
                selected = l1
                fallback_reason = l2_evaluation.reason or QuoteFallbackReason.L2_MISSING.value
            else:
                state.state = QuoteSourceState.NO_FRESH_SOURCE
                fallback_reason = l2_evaluation.reason or l1.reason
        else:
            state.suspect_samples += 1
            confirmed = (
                structural_l2_failure
                or deadline_expired
                or state.suspect_samples >= self.config.l2_failure_confirm_samples
            )
            if not confirmed:
                state.state = QuoteSourceState.L2_SUSPECT
                fallback_reason = l2_evaluation.reason
            elif l1.valid and l1.fresh:
                state.state = QuoteSourceState.L1_FALLBACK
                state.recovery_samples = 0
                state.recovery_started_ms = 0
                selected = l1
                fallback_reason = l2_evaluation.reason
            else:
                state.state = QuoteSourceState.NO_FRESH_SOURCE
                state.recovery_samples = 0
                state.recovery_started_ms = 0
                fallback_reason = l2_evaluation.reason or l1.reason

        if selected is not None:
            state.last_selected_source = selected.source
            last_valid = {
                "selected_source": selected.source.value,
                "source_ts_ms": selected.source_ts_ms,
                "source_ts_ns": selected.source_ts_ns,
                "last_price": selected.last_price,
                "bids": [dict(row) for row in selected.bids],
                "asks": [dict(row) for row in selected.asks],
                "level_count": 10 if selected.source is QuoteSource.L2 else 5,
            }
            state.last_valid_quote = last_valid

        is_fresh_state = state.state in {
            QuoteSourceState.L2_PRIMARY,
            QuoteSourceState.L1_FALLBACK,
        } and selected is not None
        if is_fresh_state:
            assert selected is not None
            output_source = selected.source
            output_ts = selected.source_ts_ms
            output_ns = selected.source_ts_ns
            output_price = selected.last_price
            output_bids = selected.bids[: 10 if selected.source is QuoteSource.L2 else 5]
            output_asks = selected.asks[: 10 if selected.source is QuoteSource.L2 else 5]
            output_level_count = 10 if selected.source is QuoteSource.L2 else 5
            event_seq = selected.event_seq
            age_ms = selected.source_age_ms
        elif state.state is QuoteSourceState.L2_SUSPECT and state.last_valid_quote:
            retained = state.last_valid_quote
            output_source = QuoteSource(str(retained.get("selected_source") or "L2"))
            output_ts = int(retained.get("source_ts_ms") or 0) or None
            output_ns = str(retained.get("source_ts_ns") or "") or None
            output_price = retained.get("last_price")
            output_bids = tuple(retained.get("bids") or [])
            output_asks = tuple(retained.get("asks") or [])
            output_level_count = int(retained.get("level_count") or 0)
            event_seq = l2_evaluation.event_seq
            age_ms = max(0, now_ms - output_ts) if output_ts else None
        else:
            output_source = QuoteSource.NONE
            output_ts = None
            output_ns = None
            output_price = None
            output_bids = ()
            output_asks = ()
            output_level_count = 0
            event_seq = l2_evaluation.event_seq
            age_ms = l2_evaluation.source_age_ms

        return SelectedQuote(
            contract_version=CONTRACT_VERSION,
            schema_version=SCHEMA_VERSION,
            symbol=symbol,
            selected_source=output_source.value,
            source_state=state.state.value,
            fallback_reason=fallback_reason,
            market_phase=market_phase,
            source_ts_ms=output_ts,
            source_ts_ns=output_ns,
            source_age_ms=age_ms,
            receipt_ts_ms=now_ms,
            producer_epoch=self.producer_epoch,
            event_seq=event_seq,
            selection_seq=state.selection_seq,
            level_count=output_level_count,
            freshness_ttl_ms=(
                self.config.l2_stale_after_ms
                if output_source is QuoteSource.L2
                else self.config.l1_stale_after_ms
                if output_source is QuoteSource.L1
                else 0
            ),
            selected_source_fresh=is_fresh_state,
            last_price=output_price,
            price_source_ts_ms=output_ts,
            price_fresh=is_fresh_state,
            bids=output_bids,
            asks=output_asks,
            book_source_ts_ms=output_ts,
            book_fresh=is_fresh_state,
            last_valid_quote=(
                copy.deepcopy(state.last_valid_quote) if not is_fresh_state else None
            ),
            l2_status=l2_evaluation.status,
            l1_status=l1.status,
            stale=not is_fresh_state,
        )

    def snapshot_health(self) -> dict[str, Any]:
        counts = {state.value: 0 for state in QuoteSourceState}
        stale_symbols: list[str] = []
        for symbol, state in self._states.items():
            counts[state.state.value] += 1
            if state.state in {QuoteSourceState.L2_SUSPECT, QuoteSourceState.NO_FRESH_SOURCE}:
                stale_symbols.append(symbol)
        return {
            "producer_epoch": self.producer_epoch,
            "symbol_count": len(self._states),
            "state_counts": counts,
            "stale_symbols": sorted(stale_symbols),
        }


def selector_unavailable_quote(
    symbol: str,
    *,
    now_ms: int | None = None,
    reason: str = QuoteFallbackReason.SELECTOR_UNAVAILABLE.value,
) -> dict[str, Any]:
    now_ms = int(now_ms or time.time() * 1_000)
    return SelectedQuote(
        contract_version=CONTRACT_VERSION,
        schema_version=SCHEMA_VERSION,
        symbol=symbol,
        selected_source=QuoteSource.NONE.value,
        source_state=QuoteSourceState.NO_FRESH_SOURCE.value,
        fallback_reason=reason,
        market_phase="UNKNOWN",
        source_ts_ms=None,
        source_ts_ns=None,
        source_age_ms=None,
        receipt_ts_ms=now_ms,
        producer_epoch="",
        event_seq=0,
        selection_seq=0,
        level_count=0,
        freshness_ttl_ms=0,
        selected_source_fresh=False,
        last_price=None,
        price_source_ts_ms=None,
        price_fresh=False,
        bids=(),
        asks=(),
        book_source_ts_ms=None,
        book_fresh=False,
        last_valid_quote=None,
        l2_status="UNKNOWN",
        l1_status="UNKNOWN",
        stale=True,
    ).to_dict()


def normalize_selected_quote(
    payload: Mapping[str, Any] | None,
    symbol: str,
    *,
    now_ms: int | None = None,
) -> dict[str, Any]:
    """Validate a canonical DTO and recompute freshness from source time.

    Consumers never select a different source here. An expired canonical quote
    keeps its authoritative source metadata but becomes fail-closed/stale.
    """
    now_ms = int(now_ms or time.time() * 1_000)
    if not isinstance(payload, Mapping):
        return selector_unavailable_quote(symbol, now_ms=now_ms)
    if payload.get("contract_version") != CONTRACT_VERSION:
        return selector_unavailable_quote(symbol, now_ms=now_ms, reason="invalid_contract")
    if str(payload.get("symbol") or "") != symbol:
        return selector_unavailable_quote(symbol, now_ms=now_ms, reason="symbol_mismatch")
    value = copy.deepcopy(dict(payload))
    source_ts_ms = coerce_epoch_ms(value.get("source_ts_ms") or value.get("source_ts_ns"))
    ttl = int(value.get("freshness_ttl_ms") or 0)
    source_age_ms = max(0, now_ms - source_ts_ms) if source_ts_ms else None
    was_selected_fresh = bool(value.get("selected_source_fresh")) and not bool(value.get("stale"))
    still_fresh = bool(
        was_selected_fresh
        and source_ts_ms
        and ttl > 0
        and (not _market_is_live(str(value.get("market_phase") or "OPEN")) or source_age_ms <= ttl)
    )
    value["source_ts_ms"] = source_ts_ms
    value["source_ts_ns"] = str(value.get("source_ts_ns") or source_ts_ms * 1_000_000) if source_ts_ms else None
    value["source_age_ms"] = source_age_ms
    value["selected_source_fresh"] = still_fresh
    value["price_fresh"] = still_fresh and bool(value.get("price_fresh", True))
    value["book_fresh"] = still_fresh and bool(value.get("book_fresh", True))
    value["stale"] = not still_fresh
    value["bids"] = list(value.get("bids") or [])
    value["asks"] = list(value.get("asks") or [])
    return value


__all__ = [
    "CONTRACT_VERSION",
    "QuoteFallbackReason",
    "QuoteSelectionConfig",
    "QuoteSource",
    "QuoteSourceSelector",
    "QuoteSourceState",
    "SelectedQuote",
    "SourceEvaluation",
    "SymbolSelectionState",
    "coerce_epoch_ms",
    "extract_source_ts_ms",
    "normalize_selected_quote",
    "selector_unavailable_quote",
]
