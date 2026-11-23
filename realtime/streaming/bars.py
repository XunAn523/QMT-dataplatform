"""Source-policy-bound multi-minute bars over versioned trading sessions."""

from __future__ import annotations

import heapq
from dataclasses import dataclass, field
from typing import Mapping

from realtime.streaming.bar_checkpoint import (
    BarCheckpointError,
    BarCheckpointStore,
    InMemoryBarCheckpointStore,
)
from realtime.streaming.contracts import (
    BAR_PERIODS_SECONDS,
    FeedKind,
    RawGap,
    RawInput,
    RealtimeContractError,
)
from realtime.streaming.trading_calendar import (
    TradingBucket,
    TradingSessionCalendar,
    china_a_share_calendar,
)


@dataclass
class _BarState:
    source_id: str
    source_session_id: str
    symbol: str
    exchange: str
    generation: int
    input_feed_kind: FeedKind
    period: str
    trading_date: str
    session_name: str
    calendar_revision: str
    start_ns: int
    end_ns: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    amount: float
    sequence_start: int
    sequence_end: int
    open_event_time_ns: int
    close_event_time_ns: int
    status: str = "FORMING"
    revision: int = 1
    gap_reason: str | None = None
    gap_sequence_start: int | None = None
    gap_sequence_end: int | None = None
    quality: str = "COMPLETE"
    quality_reasons: set[str] = field(default_factory=set)
    lineage_generation_start: int = 0
    recovery_proven: bool = False
    generation_sequence_end: int = 0

    def __post_init__(self) -> None:
        if self.lineage_generation_start == 0:
            self.lineage_generation_start = self.generation
        if self.generation_sequence_end == 0:
            self.generation_sequence_end = self.sequence_end


@dataclass(frozen=True)
class BarStateSnapshot:
    active_state_count: int
    latest_snapshot_count: int
    forming_state_count: int
    symbol_count: int
    rollup_bucket_count: int
    max_active_bars: int
    max_symbols: int
    max_generations_per_symbol: int
    evicted_state_total: int


class BarBuilder:
    """Build bars only from one catalog-approved feed and valid market sessions."""

    ALGORITHM_REVISION = "end-label-auction-rollup-v4"

    def __init__(
        self,
        *,
        periods: tuple[str, ...] = tuple(BAR_PERIODS_SECONDS),
        calendar: TradingSessionCalendar | None = None,
        allowed_lateness_ns: int = 30_000_000_000,
        checkpoint_store: BarCheckpointStore | None = None,
        max_active_bars: int = 500_000,
        max_symbols: int = 100_000,
        max_generations_per_symbol: int = 2,
        checkpoint_writes_enabled: bool = True,
    ) -> None:
        if not periods or any(period not in BAR_PERIODS_SECONDS for period in periods):
            raise RealtimeContractError("bar builder requires supported periods")
        self._requested_periods = periods
        self._periods = tuple(dict.fromkeys(("1m", *periods)))
        self._calendar = calendar or china_a_share_calendar()
        if allowed_lateness_ns < 0:
            raise RealtimeContractError("bar allowed lateness must not be negative")
        if max_active_bars <= 0:
            raise RealtimeContractError("bar max_active_bars must be positive")
        if max_symbols <= 0:
            raise RealtimeContractError("bar max_symbols must be positive")
        if max_generations_per_symbol <= 0:
            raise RealtimeContractError(
                "bar max_generations_per_symbol must be positive"
            )
        self._allowed_lateness_ns = allowed_lateness_ns
        self._max_active_bars = max_active_bars
        self._max_symbols = max_symbols
        self._max_generations_per_symbol = max_generations_per_symbol
        self._checkpoint_writes_enabled = checkpoint_writes_enabled
        self._rollup_retention_ns = (
            max(BAR_PERIODS_SECONDS[period] for period in self._periods)
            * 1_000_000_000
        )
        self._checkpoint_store = checkpoint_store or InMemoryBarCheckpointStore()
        self._bars: dict[tuple[str, str, int, str, int], _BarState] = {}
        self._keys_by_source_generation: dict[
            tuple[str, int], set[tuple[str, str, int, str, int]]
        ] = {}
        self._keys_by_source_generation_symbol: dict[
            tuple[str, int, str], set[tuple[str, str, int, str, int]]
        ] = {}
        self._generations_by_source_symbol: dict[tuple[str, str], set[int]] = {}
        self._latest_by_series: dict[tuple[str, str, str], _BarState] = {}
        self._latest_sequence_by_stream: dict[
            tuple[str, str, str, int, FeedKind], int
        ] = {}
        self._minute_keys_by_rollup: dict[
            tuple[str, str, str, int], set[tuple[str, str, int, str, int]]
        ] = {}
        self._rollup_keys_by_minute_key: dict[
            tuple[str, str, int, str, int],
            tuple[tuple[str, str, str, int], ...],
        ] = {}
        self._latest_minute_by_window: dict[tuple[str, str, int], _BarState] = {}
        self._forming_deadlines_by_source: dict[
            str, list[tuple[int, tuple[str, str, int, str, int]]]
        ] = {}
        self._retirement_deadlines_by_source: dict[
            str, list[tuple[int, tuple[str, str, int, str, int]]]
        ] = {}
        self._last_watermark_by_source: dict[str, int] = {}
        self._dirty_checkpoint_keys: set[
            tuple[str, str, int, str, int]
        ] = set()
        self._evicted_state_total = 0
        restored: list[_BarState] = []
        for key, document in self._checkpoint_store.load_all():
            state = self._restore_state(document)
            if key != self._key(state):
                raise BarCheckpointError("bar checkpoint key does not match stored state")
            restored.append(state)
        # Filesystem traversal order is unspecified. Register old generations
        # before newer ones so retention never evicts an incoming old generation
        # and then accidentally inserts that same state's bar after eviction.
        for state in sorted(self._select_recovery_window(restored), key=self._key):
            self._register_state(state)

    def apply(
        self,
        raw: RawInput,
        *,
        approved_input_feed: FeedKind | None,
    ) -> tuple[dict[str, object], ...]:
        """Apply a trade only when its feed and event time are explicitly approved."""
        trade = raw.trade
        if trade is None:
            return ()
        if approved_input_feed is None or raw.feed_kind is not approved_input_feed:
            return (
                self._quarantined(
                    raw,
                    reason="bar_input_policy_mismatch",
                    approved_input_feed=approved_input_feed,
                ),
            )
        minute_bucket = self._calendar.bucket(
            event_time_ns=trade.event_time_ns,
            period_seconds=BAR_PERIODS_SECONDS["1m"],
        )
        if minute_bucket is None:
            return (
                self._quarantined(
                    raw,
                    reason="event_outside_approved_trading_session",
                    approved_input_feed=approved_input_feed,
                ),
            )
        minute_state, minute_event = self._apply_trade_to_minute(
            raw,
            bucket=minute_bucket,
            approved_input_feed=approved_input_feed,
        )
        if minute_state is None:
            assert minute_event is not None
            return (minute_event,)
        if minute_event is None:
            return ()

        updates: list[dict[str, object]] = []
        if "1m" in self._requested_periods and minute_event is not None:
            updates.append(minute_event)
        for period in self._requested_periods:
            if period == "1m":
                continue
            bucket = self._calendar.rollup_bucket(
                minute_bucket=minute_bucket,
                period_seconds=BAR_PERIODS_SECONDS[period],
            )
            if bucket is None:
                raise RealtimeContractError(
                    "approved one-minute bucket cannot lack its higher-period bucket"
                )
            rollup = self._rebuild_rollup(raw, period=period, bucket=bucket)
            if rollup is not None:
                updates.append(rollup)
        return tuple(updates)

    def _apply_trade_to_minute(
        self,
        raw: RawInput,
        *,
        bucket: TradingBucket,
        approved_input_feed: FeedKind,
    ) -> tuple[_BarState | None, dict[str, object] | None]:
        trade = raw.trade
        assert trade is not None
        key = (raw.source_id, raw.symbol, raw.source_generation, "1m", bucket.start_ns)
        state = self._bars.get(key)
        stream_key = (
            raw.source_id,
            raw.source_session_id,
            raw.symbol,
            raw.source_generation,
            raw.feed_kind,
        )
        latest_sequence = self._latest_sequence_by_stream.get(stream_key, 0)
        if raw.source_sequence <= latest_sequence:
            if state is not None:
                return state, None
            return None, self._quarantined(
                raw,
                reason="bar_source_sequence_not_increasing",
                approved_input_feed=approved_input_feed,
            )
        amount = trade.amount if trade.amount is not None else trade.price * trade.quantity
        was_final = False
        if state is None:
            retained_generations = self._generations_by_source_symbol.get(
                (raw.source_id, raw.symbol)
            )
            if retained_generations and raw.source_generation < max(
                retained_generations
            ):
                raise RealtimeContractError(
                    "bar generation is outside the retained recovery window"
                )
            watermark = self._last_watermark_by_source.get(raw.source_id)
            if (
                watermark is not None
                and bucket.end_ns + self._allowed_lateness_ns <= watermark
            ):
                return None, self._quarantined(
                    raw,
                    reason="bar_event_outside_retained_lateness",
                    approved_input_feed=approved_input_feed,
                )
            previous = self._latest_minute_by_window.get(
                (raw.source_id, raw.symbol, bucket.start_ns)
            )
            boundary_exists = (
                previous is not None and previous.generation < raw.source_generation
            )
            can_continue = (
                boundary_exists
                and previous.calendar_revision == bucket.calendar_revision
                and previous.status != "GAP"
            )
            wal_verified = raw.metadata.get("wal_verified") is True
            exact_boundary = bool(
                can_continue
                and wal_verified
                and previous is not None
                and previous.recovery_proven
                and previous.quality == "COMPLETE"
            )
            state = _BarState(
                source_id=raw.source_id,
                source_session_id=raw.source_session_id,
                symbol=raw.symbol,
                exchange=raw.exchange,
                generation=raw.source_generation,
                input_feed_kind=raw.feed_kind,
                period="1m",
                trading_date=bucket.trading_date,
                session_name=bucket.session_name,
                calendar_revision=bucket.calendar_revision,
                start_ns=bucket.start_ns,
                end_ns=bucket.end_ns,
                open=previous.open if can_continue else trade.price,
                high=max(previous.high, trade.price) if can_continue else trade.price,
                low=min(previous.low, trade.price) if can_continue else trade.price,
                close=(
                    previous.close
                    if can_continue and trade.event_time_ns < previous.close_event_time_ns
                    else trade.price
                ),
                volume=(previous.volume if can_continue else 0.0) + trade.quantity,
                amount=(previous.amount if can_continue else 0.0) + amount,
                sequence_start=(previous.sequence_start if can_continue else raw.source_sequence),
                sequence_end=(
                    max(previous.sequence_end, raw.source_sequence)
                    if can_continue
                    else raw.source_sequence
                ),
                open_event_time_ns=(
                    previous.open_event_time_ns if can_continue else trade.event_time_ns
                ),
                close_event_time_ns=(
                    max(previous.close_event_time_ns, trade.event_time_ns)
                    if can_continue
                    else trade.event_time_ns
                ),
                quality=(
                    "COMPLETE"
                    if not boundary_exists or exact_boundary
                    else "PARTIAL"
                ),
                quality_reasons=(
                    set()
                    if not boundary_exists or exact_boundary
                    else {
                        "previous_generation_gap"
                        if previous is not None and previous.status == "GAP"
                        else "source_generation_boundary_unproven"
                    }
                ),
                lineage_generation_start=(
                    previous.lineage_generation_start if can_continue else raw.source_generation
                ),
                recovery_proven=wal_verified and (not boundary_exists or exact_boundary),
                generation_sequence_end=raw.source_sequence,
            )
            if can_continue and trade.event_time_ns < state.open_event_time_ns:
                state.open = trade.price
                state.open_event_time_ns = trade.event_time_ns
            self._register_state(state)
        else:
            if (
                state.source_session_id != raw.source_session_id
                or state.input_feed_kind is not raw.feed_kind
                or state.calendar_revision != bucket.calendar_revision
            ):
                return None, self._quarantined(
                    raw,
                    reason="bar_state_identity_conflict",
                    approved_input_feed=approved_input_feed,
                )
            if state.status == "GAP":
                return state, self._message(state, event_type="bar.gap")
            was_final = state.status in {"FINAL", "REVISED"}
            if was_final:
                state.status = "REVISED"
                state.revision += 1
            state.high = max(state.high, trade.price)
            state.low = min(state.low, trade.price)
            if trade.event_time_ns < state.open_event_time_ns:
                state.open = trade.price
                state.open_event_time_ns = trade.event_time_ns
            if trade.event_time_ns >= state.close_event_time_ns:
                state.close = trade.price
                state.close_event_time_ns = trade.event_time_ns
            state.volume += trade.quantity
            state.amount += amount
            state.sequence_start = min(state.sequence_start, raw.source_sequence)
            state.sequence_end = max(state.sequence_end, raw.source_sequence)
            state.generation_sequence_end = max(
                state.generation_sequence_end, raw.source_sequence
            )
            state.recovery_proven = (
                state.recovery_proven and raw.metadata.get("wal_verified") is True
            )
        self._latest_sequence_by_stream[stream_key] = max(
            latest_sequence, raw.source_sequence
        )
        self._save_state(state)
        event_type = "bar.revision" if was_final else "bar.update"
        return state, self._message(state, event_type=event_type)

    def _rebuild_rollup(
        self,
        raw: RawInput,
        *,
        period: str,
        bucket: TradingBucket,
    ) -> dict[str, object] | None:
        rollup_key = (
            raw.source_id,
            raw.symbol,
            period,
            bucket.start_ns,
        )
        latest_by_minute: dict[int, _BarState] = {}
        for minute_key in self._minute_keys_by_rollup.get(rollup_key, ()):
            candidate = self._bars.get(minute_key)
            if (
                candidate is None
                or candidate.input_feed_kind is not raw.feed_kind
                or candidate.calendar_revision != bucket.calendar_revision
            ):
                continue
            previous = latest_by_minute.get(candidate.start_ns)
            if previous is None or candidate.generation > previous.generation:
                latest_by_minute[candidate.start_ns] = candidate
        minute_states = sorted(latest_by_minute.values(), key=lambda state: state.start_ns)
        if not minute_states:
            raise RealtimeContractError("higher-period rollup requires one-minute state")
        first = minute_states[0]
        last = minute_states[-1]
        newest_generation_state = max(
            minute_states, key=lambda item: (item.generation, item.start_ns)
        )
        key = (
            raw.source_id,
            raw.symbol,
            newest_generation_state.generation,
            period,
            bucket.start_ns,
        )
        state = self._bars.get(key)
        was_final = state is not None and state.status in {"FINAL", "REVISED"}
        aggregate_sequence_end = max(item.sequence_end for item in minute_states)
        if state is not None and state.status == "GAP":
            return None
        if state is None:
            state = _BarState(
                source_id=first.source_id,
                source_session_id=newest_generation_state.source_session_id,
                symbol=first.symbol,
                exchange=first.exchange,
                generation=newest_generation_state.generation,
                input_feed_kind=first.input_feed_kind,
                period=period,
                trading_date=bucket.trading_date,
                session_name=bucket.session_name,
                calendar_revision=bucket.calendar_revision,
                start_ns=bucket.start_ns,
                end_ns=bucket.end_ns,
                open=first.open,
                high=max(item.high for item in minute_states),
                low=min(item.low for item in minute_states),
                close=last.close,
                volume=sum(item.volume for item in minute_states),
                amount=sum(item.amount for item in minute_states),
                sequence_start=min(item.sequence_start for item in minute_states),
                sequence_end=aggregate_sequence_end,
                open_event_time_ns=first.open_event_time_ns,
                close_event_time_ns=last.close_event_time_ns,
                quality=(
                    "COMPLETE"
                    if all(item.quality == "COMPLETE" for item in minute_states)
                    else "PARTIAL"
                ),
                quality_reasons=set().union(
                    *(item.quality_reasons for item in minute_states)
                ),
                lineage_generation_start=min(
                    item.lineage_generation_start for item in minute_states
                ),
                recovery_proven=all(item.recovery_proven for item in minute_states),
                generation_sequence_end=max(
                    item.generation_sequence_end for item in minute_states
                ),
            )
            self._register_state(state)
        elif state.status != "GAP":
            state.open = first.open
            state.high = max(item.high for item in minute_states)
            state.low = min(item.low for item in minute_states)
            state.close = last.close
            state.volume = sum(item.volume for item in minute_states)
            state.amount = sum(item.amount for item in minute_states)
            state.sequence_start = min(item.sequence_start for item in minute_states)
            state.sequence_end = aggregate_sequence_end
            state.open_event_time_ns = first.open_event_time_ns
            state.close_event_time_ns = last.close_event_time_ns
            state.quality = (
                "COMPLETE"
                if all(item.quality == "COMPLETE" for item in minute_states)
                else "PARTIAL"
            )
            state.quality_reasons = set().union(
                *(item.quality_reasons for item in minute_states)
            )
            state.lineage_generation_start = min(
                item.lineage_generation_start for item in minute_states
            )
            state.recovery_proven = all(item.recovery_proven for item in minute_states)
            state.generation_sequence_end = max(
                item.generation_sequence_end for item in minute_states
            )
            if was_final:
                state.status = "REVISED"
                state.revision += 1
        gap_state = next((item for item in minute_states if item.status == "GAP"), None)
        if gap_state is not None:
            state.status = "GAP"
            state.gap_reason = gap_state.gap_reason
            state.gap_sequence_start = gap_state.gap_sequence_start
            state.gap_sequence_end = gap_state.gap_sequence_end
        self._save_state(state)
        event_type = (
            "bar.gap"
            if state.status == "GAP"
            else "bar.revision"
            if was_final
            else "bar.update"
        )
        return self._message(state, event_type=event_type)

    def advance_watermark(
        self, *, source_id: str, watermark_ns: int
    ) -> tuple[dict[str, object], ...]:
        """Finalize only bars whose exchange-session bucket ended by the watermark."""
        if watermark_ns < 0:
            raise RealtimeContractError("watermark_ns must not be negative")
        previous_watermark = self._last_watermark_by_source.get(source_id)
        if previous_watermark is not None and watermark_ns < previous_watermark:
            raise RealtimeContractError("bar watermark must not move backwards")
        self._last_watermark_by_source[source_id] = watermark_ns
        finalized: list[dict[str, object]] = []
        forming = self._forming_deadlines_by_source.setdefault(source_id, [])
        while forming and forming[0][0] <= watermark_ns:
            _, key = heapq.heappop(forming)
            state = self._bars.get(key)
            if state is None or state.status != "FORMING":
                continue
            state.status = "FINAL"
            self._save_state(state)
            if state.period in self._requested_periods:
                finalized.append(self._message(state, event_type="bar.final"))
        retirement = self._retirement_deadlines_by_source.setdefault(source_id, [])
        while retirement and retirement[0][0] <= watermark_ns:
            _, key = heapq.heappop(retirement)
            state = self._bars.get(key)
            if state is None or state.status == "FORMING":
                continue
            if not self._checkpoint_confirmed(key):
                heapq.heappush(retirement, (watermark_ns + 1_000_000_000, key))
                continue
            self._evict_state(key)
        return tuple(finalized)

    def apply_gap(self, gap: RawGap) -> tuple[dict[str, object], ...]:
        """Expose an input loss on matching bars instead of inventing continuity."""
        affected: list[dict[str, object]] = []
        if gap.symbol is None:
            keys = self._keys_by_source_generation.get(
                (gap.source_id, gap.source_generation), ()
            )
        else:
            keys = self._keys_by_source_generation_symbol.get(
                (gap.source_id, gap.source_generation, gap.symbol), ()
            )
        for key in tuple(keys):
            state = self._bars[key]
            if (
                state.source_session_id != gap.source_session_id
                or state.input_feed_kind is not gap.feed_kind
                or state.status == "GAP"
            ):
                continue
            state.status = "GAP"
            state.quality = "PARTIAL"
            state.gap_reason = gap.reason
            state.quality_reasons.add(gap.reason)
            state.gap_sequence_start = gap.sequence_start
            state.gap_sequence_end = gap.sequence_end
            self._save_state(state)
            if state.period in self._requested_periods:
                message = self._message(state, event_type="bar.gap")
                affected.append(message)
        return tuple(affected)

    def current_events(
        self,
        *,
        source_id: str,
        symbols: tuple[str, ...],
        periods: tuple[str, ...],
    ) -> tuple[tuple[str, dict[str, object]], ...]:
        """Return the latest known bar state for each requested key."""
        selected: list[tuple[str, dict[str, object]]] = []
        for symbol in dict.fromkeys(symbols):
            for period in dict.fromkeys(periods):
                state = self._latest_by_series.get((source_id, symbol, period))
                if state is None:
                    continue
                event_type = {
                    "FINAL": "bar.final",
                    "REVISED": "bar.revision",
                    "GAP": "bar.gap",
                }.get(state.status, "bar.update")
                selected.append(
                    (event_type, self._message(state, event_type=event_type))
                )
        return tuple(selected)

    def current_events_all(
        self, *, source_id: str
    ) -> tuple[tuple[str, dict[str, object]], ...]:
        """Return one latest bounded recovery event for every known series."""
        selected: list[tuple[str, dict[str, object]]] = []
        for candidate_source, symbol, period in self._latest_by_series:
            if candidate_source != source_id:
                continue
            selected.extend(
                self.current_events(
                    source_id=source_id,
                    symbols=(symbol,),
                    periods=(period,),
                )
            )
        return tuple(selected)

    def snapshot(self) -> BarStateSnapshot:
        active_ids = {id(state) for state in self._bars.values()}
        retained_latest = sum(
            id(state) not in active_ids for state in self._latest_by_series.values()
        )
        return BarStateSnapshot(
            active_state_count=len(self._bars),
            latest_snapshot_count=retained_latest,
            forming_state_count=sum(
                state.status == "FORMING" for state in self._bars.values()
            ),
            symbol_count=len(self._generations_by_source_symbol),
            rollup_bucket_count=len(self._minute_keys_by_rollup),
            max_active_bars=self._max_active_bars,
            max_symbols=self._max_symbols,
            max_generations_per_symbol=self._max_generations_per_symbol,
            evicted_state_total=self._evicted_state_total,
        )

    def persist_all_checkpoints(self) -> int:
        """Durably materialize each retained recovery state exactly once."""
        states = {self._key(state): state for state in self._bars.values()}
        for state in self._latest_by_series.values():
            states.setdefault(self._key(state), state)
        for key, state in states.items():
            self._checkpoint_store.save(key, self._checkpoint_document(state))
        self._dirty_checkpoint_keys.clear()
        return len(states)

    def persist_dirty_checkpoints(self) -> int:
        saved = 0
        for key in tuple(self._dirty_checkpoint_keys):
            state = self._bars.get(key)
            if state is None:
                state = next(
                    (
                        candidate
                        for candidate in self._latest_by_series.values()
                        if self._key(candidate) == key
                    ),
                    None,
                )
            if state is None:
                continue
            self._checkpoint_store.save(key, self._checkpoint_document(state))
            saved += 1
        self._dirty_checkpoint_keys.clear()
        return saved

    def enable_checkpoint_writes(self) -> None:
        self._checkpoint_writes_enabled = True

    def disable_checkpoint_writes(self) -> None:
        self._checkpoint_writes_enabled = False

    def _register_state(self, state: _BarState) -> None:
        key = self._key(state)
        series_generation = (state.source_id, state.symbol)
        if key in self._bars:
            raise BarCheckpointError("duplicate bar checkpoint key")
        if series_generation not in self._generations_by_source_symbol:
            if len(self._generations_by_source_symbol) >= self._max_symbols:
                raise RealtimeContractError("bar symbol capacity is exhausted")
            self._generations_by_source_symbol[series_generation] = set()
        generations = self._generations_by_source_symbol[series_generation]
        generations.add(state.generation)
        while len(generations) > self._max_generations_per_symbol:
            self._evict_generation(
                source_id=state.source_id,
                symbol=state.symbol,
                generation=min(generations),
            )
        if len(self._bars) >= self._max_active_bars:
            raise RealtimeContractError("bar active state capacity is exhausted")
        self._bars[key] = state
        self._keys_by_source_generation.setdefault(
            (state.source_id, state.generation), set()
        ).add(key)
        self._keys_by_source_generation_symbol.setdefault(
            (state.source_id, state.generation, state.symbol), set()
        ).add(key)
        latest_key = (state.source_id, state.symbol, state.period)
        previous = self._latest_by_series.get(latest_key)
        if previous is None or (state.generation, state.start_ns) > (
            previous.generation,
            previous.start_ns,
        ):
            self._latest_by_series[latest_key] = state
            if previous is not None and self._key(previous) not in self._bars:
                self._delete_checkpoint(self._key(previous))
        stream_key = (
            state.source_id,
            state.source_session_id,
            state.symbol,
            state.generation,
            state.input_feed_kind,
        )
        if state.period == "1m":
            self._latest_sequence_by_stream[stream_key] = max(
                self._latest_sequence_by_stream.get(stream_key, 0),
                state.generation_sequence_end,
            )
        if state.period == "1m":
            minute_window = (state.source_id, state.symbol, state.start_ns)
            previous_minute = self._latest_minute_by_window.get(minute_window)
            if previous_minute is None or state.generation > previous_minute.generation:
                self._latest_minute_by_window[minute_window] = state
            rollup_keys: list[tuple[str, str, str, int]] = []
            for period in self._periods:
                if period == "1m":
                    continue
                minute_bucket = TradingBucket(
                    start_ns=state.start_ns,
                    end_ns=state.end_ns,
                    trading_date=state.trading_date,
                    session_name=state.session_name,
                    calendar_revision=state.calendar_revision,
                )
                bucket = self._calendar.rollup_bucket(
                    minute_bucket=minute_bucket,
                    period_seconds=BAR_PERIODS_SECONDS[period],
                )
                if bucket is None:
                    raise BarCheckpointError(
                        "one-minute bar cannot be indexed into its rollup bucket"
                    )
                rollup_key = (
                    state.source_id,
                    state.symbol,
                    period,
                    bucket.start_ns,
                )
                self._minute_keys_by_rollup.setdefault(rollup_key, set()).add(key)
                rollup_keys.append(rollup_key)
            self._rollup_keys_by_minute_key[key] = tuple(rollup_keys)
        if state.status == "FORMING":
            heapq.heappush(
                self._forming_deadlines_by_source.setdefault(state.source_id, []),
                (state.end_ns + self._allowed_lateness_ns, key),
            )
        heapq.heappush(
            self._retirement_deadlines_by_source.setdefault(state.source_id, []),
            (
                state.end_ns
                + self._allowed_lateness_ns
                + self._rollup_retention_ns,
                key,
            ),
        )

    def _evict_generation(
        self, *, source_id: str, symbol: str, generation: int
    ) -> None:
        generation_symbol = (source_id, generation, symbol)
        for key in tuple(
            self._keys_by_source_generation_symbol.get(generation_symbol, ())
        ):
            self._evict_state(key)
        self._keys_by_source_generation_symbol.pop(generation_symbol, None)
        generations = self._generations_by_source_symbol[(source_id, symbol)]
        generations.discard(generation)
        for key in tuple(self._latest_sequence_by_stream):
            if key[0] == source_id and key[2] == symbol and key[3] == generation:
                del self._latest_sequence_by_stream[key]
        for key, latest in tuple(self._latest_by_series.items()):
            if (
                key[0] == source_id
                and key[1] == symbol
                and latest.generation == generation
            ):
                self._delete_checkpoint(self._key(latest))
                del self._latest_by_series[key]
        self._compact_source_heaps(source_id)

    def _evict_state(self, key: tuple[str, str, int, str, int]) -> None:
        state = self._bars.pop(key, None)
        self._dirty_checkpoint_keys.discard(key)
        if state is None:
            return
        source_generation = (state.source_id, state.generation)
        source_keys = self._keys_by_source_generation[source_generation]
        source_keys.discard(key)
        if not source_keys:
            del self._keys_by_source_generation[source_generation]
        generation_symbol = (state.source_id, state.generation, state.symbol)
        symbol_keys = self._keys_by_source_generation_symbol[generation_symbol]
        symbol_keys.discard(key)
        if not symbol_keys:
            del self._keys_by_source_generation_symbol[generation_symbol]
        if state.period == "1m":
            minute_window = (state.source_id, state.symbol, state.start_ns)
            if self._latest_minute_by_window.get(minute_window) is state:
                replacements = (
                    candidate
                    for candidate in self._bars.values()
                    if candidate is not state
                    and candidate.period == "1m"
                    and candidate.source_id == state.source_id
                    and candidate.symbol == state.symbol
                    and candidate.start_ns == state.start_ns
                )
                replacement = max(replacements, key=lambda item: item.generation, default=None)
                if replacement is None:
                    self._latest_minute_by_window.pop(minute_window, None)
                else:
                    self._latest_minute_by_window[minute_window] = replacement
            for rollup_key in self._rollup_keys_by_minute_key.pop(key, ()):
                minute_keys = self._minute_keys_by_rollup.get(rollup_key)
                if minute_keys is None:
                    continue
                minute_keys.discard(key)
                if not minute_keys:
                    del self._minute_keys_by_rollup[rollup_key]
        if self._latest_by_series.get(
            (state.source_id, state.symbol, state.period)
        ) is not state:
            self._delete_checkpoint(key)
        self._evicted_state_total += 1

    def _compact_source_heaps(self, source_id: str) -> None:
        forming = [
            (state.end_ns + self._allowed_lateness_ns, key)
            for key, state in self._bars.items()
            if state.source_id == source_id and state.status == "FORMING"
        ]
        retirement = [
            (
                state.end_ns
                + self._allowed_lateness_ns
                + self._rollup_retention_ns,
                key,
            )
            for key, state in self._bars.items()
            if state.source_id == source_id
        ]
        heapq.heapify(forming)
        heapq.heapify(retirement)
        self._forming_deadlines_by_source[source_id] = forming
        self._retirement_deadlines_by_source[source_id] = retirement

    def _checkpoint_confirmed(
        self, key: tuple[str, str, int, str, int]
    ) -> bool:
        if not self._checkpoint_writes_enabled:
            return True
        checker = getattr(self._checkpoint_store, "is_confirmed", None)
        return bool(checker(key)) if callable(checker) else True

    def _delete_checkpoint(self, key: tuple[str, str, int, str, int]) -> None:
        if not self._checkpoint_writes_enabled:
            return
        delete = getattr(self._checkpoint_store, "delete", None)
        if callable(delete):
            delete(key)

    def _select_recovery_window(
        self, restored: list[_BarState]
    ) -> tuple[_BarState, ...]:
        if not restored:
            return ()
        latest_end_by_source: dict[str, int] = {}
        latest_by_series: dict[tuple[str, str, str], _BarState] = {}
        for state in restored:
            latest_end_by_source[state.source_id] = max(
                latest_end_by_source.get(state.source_id, 0), state.end_ns
            )
            series = (state.source_id, state.symbol, state.period)
            previous = latest_by_series.get(series)
            if previous is None or (state.generation, state.start_ns) > (
                previous.generation,
                previous.start_ns,
            ):
                latest_by_series[series] = state
        latest_ids = {id(state) for state in latest_by_series.values()}
        selected: list[_BarState] = []
        for state in restored:
            within_rollup_window = (
                state.end_ns
                + self._allowed_lateness_ns
                + self._rollup_retention_ns
                >= latest_end_by_source[state.source_id]
            )
            if state.status == "FORMING" or within_rollup_window or id(state) in latest_ids:
                selected.append(state)
            else:
                self._delete_checkpoint(self._key(state))
        return tuple(selected)

    def _message(self, state: _BarState, *, event_type: str) -> dict[str, object]:
        message: dict[str, object] = {
            "event_type": event_type,
            "source_id": state.source_id,
            "source_session_id": state.source_session_id,
            "symbol": state.symbol,
            "exchange": state.exchange,
            "source_generation": state.generation,
            "input_feed_kind": state.input_feed_kind.value,
            "period": state.period,
            "trading_date": state.trading_date,
            "session_name": state.session_name,
            "calendar_revision": state.calendar_revision,
            "bar_start_ns": state.start_ns,
            "bar_end_ns": state.end_ns,
            "bar_label_ns": state.end_ns,
            "open": state.open,
            "high": state.high,
            "low": state.low,
            "close": state.close,
            "volume": state.volume,
            "amount": state.amount,
            "status": state.status,
            "quality": state.quality,
            "quality_reasons": sorted(state.quality_reasons),
            "revision": state.revision,
            "bar_algorithm_revision": self.ALGORITHM_REVISION,
            "allowed_lateness_ns": self._allowed_lateness_ns,
            "lineage_sequence_start": state.sequence_start,
            "lineage_sequence_end": state.sequence_end,
            "lineage_generation_start": state.lineage_generation_start,
            "lineage_generation_end": state.generation,
            "lineage_current_generation_sequence_end": state.generation_sequence_end,
        }
        if state.gap_reason is not None:
            message["gap_reason"] = state.gap_reason
            message["gap_sequence_start"] = state.gap_sequence_start
            message["gap_sequence_end"] = state.gap_sequence_end
        return message

    @staticmethod
    def _key(state: _BarState) -> tuple[str, str, int, str, int]:
        return (
            state.source_id,
            state.symbol,
            state.generation,
            state.period,
            state.start_ns,
        )

    def _save_state(self, state: _BarState) -> None:
        key = self._key(state)
        if not self._checkpoint_writes_enabled:
            self._dirty_checkpoint_keys.add(key)
            return
        self._checkpoint_store.save(
            key,
            self._checkpoint_document(state),
        )
        self._dirty_checkpoint_keys.discard(key)

    def _checkpoint_document(self, state: _BarState) -> dict[str, object]:
        return {
            "bar_algorithm_revision": self.ALGORITHM_REVISION,
            "allowed_lateness_ns": self._allowed_lateness_ns,
            "source_id": state.source_id,
            "source_session_id": state.source_session_id,
            "symbol": state.symbol,
            "exchange": state.exchange,
            "source_generation": state.generation,
            "input_feed_kind": state.input_feed_kind.value,
            "period": state.period,
            "trading_date": state.trading_date,
            "session_name": state.session_name,
            "calendar_revision": state.calendar_revision,
            "start_ns": state.start_ns,
            "end_ns": state.end_ns,
            "open": state.open,
            "high": state.high,
            "low": state.low,
            "close": state.close,
            "volume": state.volume,
            "amount": state.amount,
            "sequence_start": state.sequence_start,
            "sequence_end": state.sequence_end,
            "open_event_time_ns": state.open_event_time_ns,
            "close_event_time_ns": state.close_event_time_ns,
            "status": state.status,
            "revision": state.revision,
            "gap_reason": state.gap_reason,
            "gap_sequence_start": state.gap_sequence_start,
            "gap_sequence_end": state.gap_sequence_end,
            "quality": state.quality,
            "quality_reasons": sorted(state.quality_reasons),
            "lineage_generation_start": state.lineage_generation_start,
            "recovery_proven": state.recovery_proven,
            "generation_sequence_end": state.generation_sequence_end,
        }

    def _restore_state(self, document: Mapping[str, object]) -> _BarState:
        base_required = {
            "bar_algorithm_revision",
            "allowed_lateness_ns",
            "source_id",
            "source_session_id",
            "symbol",
            "exchange",
            "source_generation",
            "input_feed_kind",
            "period",
            "trading_date",
            "session_name",
            "calendar_revision",
            "start_ns",
            "end_ns",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "amount",
            "sequence_start",
            "sequence_end",
            "open_event_time_ns",
            "close_event_time_ns",
            "status",
            "revision",
            "gap_reason",
            "gap_sequence_start",
            "gap_sequence_end",
        }
        current_required = base_required | {
            "quality",
            "quality_reasons",
            "lineage_generation_start",
            "recovery_proven",
            "generation_sequence_end",
        }
        revision = document.get("bar_algorithm_revision")
        legacy = revision == "session-1m-rollup-v3"
        if set(document) != (base_required if legacy else current_required):
            raise BarCheckpointError("bar checkpoint state field set is invalid")
        if revision not in {"session-1m-rollup-v3", self.ALGORITHM_REVISION}:
            raise BarCheckpointError("bar checkpoint algorithm revision is incompatible")
        if document["allowed_lateness_ns"] != self._allowed_lateness_ns:
            raise BarCheckpointError("bar checkpoint lateness is incompatible")
        if document["calendar_revision"] != self._calendar.revision:
            raise BarCheckpointError("bar checkpoint calendar revision is incompatible")
        try:
            state = _BarState(
                source_id=self._text(document["source_id"]),
                source_session_id=self._text(document["source_session_id"]),
                symbol=self._text(document["symbol"]),
                exchange=self._text(document["exchange"]),
                generation=self._positive_int(document["source_generation"]),
                input_feed_kind=FeedKind(document["input_feed_kind"]),
                period=self._text(document["period"]),
                trading_date=self._text(document["trading_date"]),
                session_name=self._text(document["session_name"]),
                calendar_revision=self._text(document["calendar_revision"]),
                start_ns=self._non_negative_int(document["start_ns"]),
                end_ns=self._positive_int(document["end_ns"]),
                open=self._positive_number(document["open"]),
                high=self._positive_number(document["high"]),
                low=self._positive_number(document["low"]),
                close=self._positive_number(document["close"]),
                volume=self._positive_number(document["volume"]),
                amount=self._non_negative_number(document["amount"]),
                sequence_start=self._positive_int(document["sequence_start"]),
                sequence_end=self._positive_int(document["sequence_end"]),
                open_event_time_ns=self._non_negative_int(document["open_event_time_ns"]),
                close_event_time_ns=self._non_negative_int(document["close_event_time_ns"]),
                status=self._status(document["status"]),
                revision=self._positive_int(document["revision"]),
                gap_reason=self._optional_text(document["gap_reason"]),
                gap_sequence_start=self._optional_positive_int(
                    document["gap_sequence_start"]
                ),
                gap_sequence_end=self._optional_positive_int(document["gap_sequence_end"]),
                quality=(
                    "PARTIAL" if legacy else self._quality(document["quality"])
                ),
                quality_reasons=(
                    {"legacy_bar_revision_migrated"}
                    if legacy
                    else self._quality_reasons(document["quality_reasons"])
                ),
                lineage_generation_start=(
                    self._positive_int(document["source_generation"])
                    if legacy
                    else self._positive_int(document["lineage_generation_start"])
                ),
                recovery_proven=(
                    False if legacy else self._boolean(document["recovery_proven"])
                ),
                generation_sequence_end=(
                    self._positive_int(document["sequence_end"])
                    if legacy
                    else self._positive_int(document["generation_sequence_end"])
                ),
            )
        except (TypeError, ValueError) as error:
            if isinstance(error, BarCheckpointError):
                raise
            raise BarCheckpointError("bar checkpoint state values are invalid") from error
        if state.end_ns <= state.start_ns or state.sequence_end < state.sequence_start:
            raise BarCheckpointError("bar checkpoint ranges are invalid")
        if not (state.low <= state.open <= state.high and state.low <= state.close <= state.high):
            raise BarCheckpointError("bar checkpoint OHLC is inconsistent")
        if state.status == "GAP" and state.gap_reason is None:
            raise BarCheckpointError("GAP bar checkpoint lacks reason evidence")
        if state.lineage_generation_start > state.generation:
            raise BarCheckpointError("bar checkpoint generation lineage is reversed")
        return state

    @staticmethod
    def _text(value: object) -> str:
        if not isinstance(value, str) or not value:
            raise BarCheckpointError("bar checkpoint text field is invalid")
        return value

    @staticmethod
    def _optional_text(value: object) -> str | None:
        return None if value is None else BarBuilder._text(value)

    @staticmethod
    def _positive_int(value: object) -> int:
        if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
            raise BarCheckpointError("bar checkpoint positive integer is invalid")
        return value

    @staticmethod
    def _optional_positive_int(value: object) -> int | None:
        return None if value is None else BarBuilder._positive_int(value)

    @staticmethod
    def _non_negative_int(value: object) -> int:
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise BarCheckpointError("bar checkpoint non-negative integer is invalid")
        return value

    @staticmethod
    def _positive_number(value: object) -> float:
        if isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0:
            raise BarCheckpointError("bar checkpoint positive number is invalid")
        return float(value)

    @staticmethod
    def _non_negative_number(value: object) -> float:
        if isinstance(value, bool) or not isinstance(value, (int, float)) or value < 0:
            raise BarCheckpointError("bar checkpoint non-negative number is invalid")
        return float(value)

    @staticmethod
    def _status(value: object) -> str:
        if value not in {"FORMING", "FINAL", "REVISED", "GAP"}:
            raise BarCheckpointError("bar checkpoint status is invalid")
        assert isinstance(value, str)
        return value

    @staticmethod
    def _quality(value: object) -> str:
        if value not in {"COMPLETE", "PARTIAL"}:
            raise BarCheckpointError("bar checkpoint quality is invalid")
        assert isinstance(value, str)
        return value

    @staticmethod
    def _quality_reasons(value: object) -> set[str]:
        if not isinstance(value, list) or any(
            not isinstance(item, str) or not item for item in value
        ):
            raise BarCheckpointError("bar checkpoint quality reasons are invalid")
        return set(value)

    @staticmethod
    def _boolean(value: object) -> bool:
        if not isinstance(value, bool):
            raise BarCheckpointError("bar checkpoint boolean is invalid")
        return value

    def _quarantined(
        self,
        raw: RawInput,
        *,
        reason: str,
        approved_input_feed: FeedKind | None,
    ) -> dict[str, object]:
        assert raw.trade is not None
        return {
            "event_type": "bar.quarantined",
            "source_id": raw.source_id,
            "source_session_id": raw.source_session_id,
            "symbol": raw.symbol,
            "exchange": raw.exchange,
            "source_generation": raw.source_generation,
            "status": "QUARANTINED",
            "reason": reason,
            "input_feed_kind": raw.feed_kind.value,
            "approved_input_feed_kind": (
                None if approved_input_feed is None else approved_input_feed.value
            ),
            "event_time_ns": raw.trade.event_time_ns,
            "received_at_utc_ns": raw.received_at_utc_ns,
            "calendar_revision": self._calendar.revision,
            "lineage_sequence_start": raw.source_sequence,
            "lineage_sequence_end": raw.source_sequence,
        }
