"""Source-isolated full-book L2 fitting with explicit continuity states."""

from __future__ import annotations

from dataclasses import dataclass, field
from collections import deque
from bisect import bisect_left, insort
from collections.abc import MutableMapping
from itertools import islice
from typing import Callable, Mapping

from realtime.compute import _extension, project_levels

from realtime.streaming.contracts import (
    FeedKind,
    L2BookEvent,
    L2Update,
    PriceLevel,
    RawGap,
    RawInput,
    RealtimeContractError,
)
from realtime.streaming.raw_journal import raw_fact_event_id
from realtime.streaming.l2_checkpoint import (
    InMemoryL2CheckpointStore,
    L2CheckpointError,
    L2CheckpointStore,
)


_NS_PER_SECOND = 1_000_000_000
_DAY_NS = 24 * 60 * 60 * _NS_PER_SECOND
_SHANGHAI_UTC_OFFSET_NS = 8 * 60 * 60 * _NS_PER_SECOND


def _market_phase(event_time_ns: int) -> str:
    """Classify the fixed China A-share intraday phases without wall-clock I/O."""
    local_ns = (event_time_ns + _SHANGHAI_UTC_OFFSET_NS) % _DAY_NS
    if (9 * 3600 + 15 * 60) * _NS_PER_SECOND <= local_ns < (9 * 3600 + 30 * 60) * _NS_PER_SECOND:
        return "opening_auction"
    if (14 * 3600 + 57 * 60) * _NS_PER_SECOND <= local_ns <= 15 * 3600 * _NS_PER_SECOND:
        return "closing_auction"
    if (9 * 3600 + 30 * 60) * _NS_PER_SECOND <= local_ns <= (11 * 3600 + 30 * 60) * _NS_PER_SECOND:
        return "continuous"
    if 13 * 3600 * _NS_PER_SECOND <= local_ns < (14 * 3600 + 57 * 60) * _NS_PER_SECOND:
        return "continuous"
    return "outside_session"


@dataclass
class _OrderState:
    side: str
    price: float
    remaining: float

    def copy(self):
        # This private state has three scalar fields. Keep a fresh before-image
        # without dataclasses.replace's per-field reflection/keyword building.
        return _OrderState(self.side, self.price, self.remaining)


class _PriceBook(MutableMapping):
    """Exact quantities plus an incremental sorted price index.

    Top depth reads O(depth), not O(all levels) on every order/trade. New/deleted
    prices move a bounded Python list in C; full snapshots build/sort once.
    The index is derived, never persisted in the checkpoint contract.
    """
    __slots__ = ("_values", "_prices")

    def __init__(self, values=()):
        self._values = dict(values)
        self._prices = sorted(self._values)

    @classmethod
    def _from_owned_values(cls, values):
        # Only for a newly built private dictionary, never caller-owned state.
        book = cls.__new__(cls)
        book._values = values
        book._prices = sorted(values)
        return book

    def __getitem__(self, price):
        return self._values[price]

    def __setitem__(self, price, quantity):
        if price not in self._values:
            insort(self._prices, price)
        self._values[price] = quantity

    def __delitem__(self, price):
        del self._values[price]
        self._prices.pop(bisect_left(self._prices, price))

    def __iter__(self):
        return iter(self._values)

    def __len__(self):
        return len(self._values)

    def clear(self):
        self._values.clear()
        self._prices.clear()

    def _adopt(self, book):
        self._values, self._prices = book._values, book._prices

    def top(self, depth, *, reverse):
        if _extension is not None:
            return _extension.top_price_levels(self._values, self._prices, depth, reverse)
        prices = reversed(self._prices) if reverse else iter(self._prices)
        return [(price, self._values[price]) for price in islice(prices, depth)]


_PythonPriceBook = _PriceBook


@dataclass
class _BookState:
    source_id: str
    source_session_id: str
    symbol: str
    exchange: str
    generation: int
    field_schema_revision: str
    bids: _PriceBook = field(default_factory=_PriceBook)
    asks: _PriceBook = field(default_factory=_PriceBook)
    orders: dict[str, _OrderState] = field(default_factory=dict)
    last_source_sequence: int = 0
    last_feed_sequence: dict[FeedKind, int] = field(default_factory=dict)
    has_baseline: bool = False
    quality_state: str = "WARMING"
    last_event_time_ns: int = 0
    last_received_at_utc_ns: int = 0
    lineage_sequence_start: int = 0
    lineage_sequence_end: int = 0
    reason: str | None = None
    quality_reasons: set[str] = field(default_factory=set)
    book_sequence: int = 0
    last_trigger_feed: str = ""
    last_trigger_event_id: str = ""
    calibrated_by_quote: bool = False
    feed_event_times: dict[FeedKind, int] = field(default_factory=dict)
    snapshot_time_ns: int = 0
    history_floor_ns: int = 0
    recent: deque = field(default_factory=deque)
    recent_bytes: int = 0


@dataclass(frozen=True)
class L2StateSnapshot:
    state_count: int
    symbol_count: int
    book_level_count: int
    max_symbols: int
    max_generations_per_symbol: int
    max_book_levels_per_side: int
    evicted_generation_total: int


class L2Fitter:
    """Build full snapshots without inferring state after gaps or schema conflicts."""

    FIT_REVISION = "book-state-v4"
    QUALITY_POLICY_REVISION = "snapshot-cut-v2"
    # This is an explicit, operator-approved contract, never inferred from prices.
    ALIGNED_SNAPSHOT_PROFILE = "event-time-inclusive/same-quantity-unit-v1"

    def __init__(
        self,
        *,
        max_depth: int,
        checkpoint_store: L2CheckpointStore | None = None,
        max_symbols: int = 100_000,
        max_generations_per_symbol: int = 2,
        max_book_levels_per_side: int = 4_096,
        checkpoint_writes_enabled: bool = True,
        snapshot_profile: str | None = None,
        max_recent_events: int = 1_024,
        max_recent_bytes: int = 262_144,
        recent_window_ns: int = 2_000_000_000,
        max_orders: int = 65_536,
        snapshot_observer: Callable[[], None] | None = None,
    ) -> None:
        if max_depth <= 0:
            raise RealtimeContractError("max_depth must be positive")
        if max_symbols <= 0:
            raise RealtimeContractError("L2 max_symbols must be positive")
        if max_generations_per_symbol <= 0:
            raise RealtimeContractError(
                "L2 max_generations_per_symbol must be positive"
            )
        if max_book_levels_per_side < max_depth:
            raise RealtimeContractError(
                "L2 max_book_levels_per_side cannot be below max_depth"
            )
        if snapshot_profile not in {None, self.ALIGNED_SNAPSHOT_PROFILE}:
            raise RealtimeContractError("unapproved L2 snapshot profile")
        if any(type(n) is not int or n <= 0 for n in
               (max_recent_events, max_recent_bytes, recent_window_ns, max_orders)):
            raise RealtimeContractError("L2 alignment bounds must be positive integers")
        self._snapshot_profile = snapshot_profile
        self._snapshot_observer = snapshot_observer
        self.snapshot_observer_errors = 0
        self._max_recent_events = max_recent_events
        self._max_recent_bytes = max_recent_bytes
        self._recent_window_ns = recent_window_ns
        self._max_orders = max_orders
        self._max_depth = max_depth
        self._max_symbols = max_symbols
        self._max_generations_per_symbol = max_generations_per_symbol
        self._max_book_levels_per_side = max_book_levels_per_side
        self._checkpoint_writes_enabled = checkpoint_writes_enabled
        self._checkpoint_store = checkpoint_store or InMemoryL2CheckpointStore()
        self._states: dict[tuple[str, str, int], _BookState] = {}
        self._keys_by_source_generation: dict[
            tuple[str, int], set[tuple[str, str, int]]
        ] = {}
        self._generations_by_source_symbol: dict[tuple[str, str], set[int]] = {}
        self._latest_key_by_source_symbol: dict[
            tuple[str, str], tuple[str, str, int]
        ] = {}
        self._dirty_checkpoint_keys: set[tuple[str, str, int]] = set()
        self._evicted_generation_total = 0
        for key, document in self._checkpoint_store.load_all():
            state = self._restore_state(document)
            if key != (state.source_id, state.symbol, state.generation):
                raise L2CheckpointError("L2 checkpoint key does not match stored state")
            self._register_state(state)

    def observe_excluded(self, raw: RawInput) -> None:
        """Advance observed cursors for a calendar-excluded fact, without fitting.

        The caller must still deliver genuine transport/provider gaps first.
        This prevents lunch/auction filtering from inventing sequence gaps.
        """
        state = self._states.get((raw.source_id, raw.symbol, raw.source_generation))
        if state is None:
            return
        if state.source_session_id != raw.source_session_id:
            raise RealtimeContractError('excluded source session mismatch')
        state.last_source_sequence = max(state.last_source_sequence, raw.source_sequence)
        state.last_feed_sequence[raw.feed_kind] = max(state.last_feed_sequence.get(raw.feed_kind, 0), raw.feed_sequence)

    def invalidate(self, *, symbols: tuple[str, ...], reason: str) -> None:
        """Fence known state on a local/control fault without inventing source cursors."""
        if not isinstance(reason, str) or not reason:
            raise RealtimeContractError('invalidation reason required')
        selected = frozenset(symbols)
        for state in self._states.values():
            if state.symbol in selected:
                self._degrade(state, reason, quality_state='GAP')
                state.has_baseline = False
                state.orders.clear()
                state.recent.clear()
                state.recent_bytes = 0
                state.history_floor_ns = max(state.history_floor_ns, state.last_event_time_ns)

    def apply(self, raw: RawInput) -> dict[str, object] | None:
        """Advance one symbol book and emit exactly one full snapshot per L2 event."""
        event = raw.l2_book_event
        update = raw.l2_update
        if event is None and update is None:
            return None
        key = (raw.source_id, raw.symbol, raw.source_generation)
        state = self._states.get(key)
        if state is None:
            series = (raw.source_id, raw.symbol)
            retained_generations = self._generations_by_source_symbol.get(series)
            if retained_generations and raw.source_generation < max(
                retained_generations
            ):
                raise RealtimeContractError(
                    "L2 generation is outside the retained recovery window"
                )
            state = _BookState(
                source_id=raw.source_id,
                source_session_id=raw.source_session_id,
                symbol=raw.symbol,
                exchange=raw.exchange,
                generation=raw.source_generation,
                field_schema_revision=raw.source_field_schema_revision,
            )
            self._register_state(state)
        if (
            state.source_session_id != raw.source_session_id
            or state.field_schema_revision != raw.source_field_schema_revision
        ):
            state.quality_state = "QUARANTINED"
            state.reason = "source_identity_or_field_revision_conflict"
            state.quality_reasons.add(state.reason)
            state.bids.clear()
            state.asks.clear()
            state.orders.clear()
            state.has_baseline = False
            state.last_received_at_utc_ns = raw.received_at_utc_ns
            self._mark_trigger(state, raw, event, update)
            self._save_state(state)
            return self._snapshot(state)
        if raw.source_sequence <= state.last_source_sequence:
            return None
        if state.quality_state == "QUARANTINED":
            state.last_received_at_utc_ns = raw.received_at_utc_ns
            self._save_state(state)
            return self._snapshot(state)

        if update is not None and update.operation == "upsert":
            assert update.side is not None and update.price is not None
            book = state.bids if update.side == "bid" else state.asks
            if update.price not in book and len(book) >= self._max_book_levels_per_side:
                raise RealtimeContractError("L2 book level capacity is exhausted")
        if (
            event is not None
            and event.kind == "order"
            and event.direction in {1, 2}
            and event.price is not None
            and event.price > 0
        ):
            book = state.bids if event.direction == 1 else state.asks
            if event.price not in book and len(book) >= self._max_book_levels_per_side:
                raise RealtimeContractError("L2 book level capacity is exhausted")

        previous_feed_sequence = state.last_feed_sequence.get(raw.feed_kind)
        continuity_broken = (
            previous_feed_sequence is not None
            and raw.feed_sequence != previous_feed_sequence + 1
        )
        if continuity_broken:
            self._degrade(state, "input_sequence_gap", quality_state="GAP")
            state.orders.clear()
            state.recent.clear()
            state.recent_bytes = 0
            state.history_floor_ns = max(state.history_floor_ns, state.last_event_time_ns)

        state.last_source_sequence = raw.source_sequence
        state.last_feed_sequence[raw.feed_kind] = raw.feed_sequence
        previous_event_time_ns = state.feed_event_times.get(raw.feed_kind, 0)
        state.last_event_time_ns = (
            event.event_time_ns if event is not None else update.event_time_ns
        )
        state.last_received_at_utc_ns = raw.received_at_utc_ns
        state.lineage_sequence_end = raw.source_sequence
        self._mark_trigger(state, raw, event, update)

        if event is not None and event.kind == "quote":
            self._calibrate(state, event, raw.source_sequence)
        elif event is not None:
            if state.snapshot_time_ns and event.event_time_ns <= state.snapshot_time_ns:
                # The snapshot may already contain this print: do not apply twice.
                self._degrade(state, "snapshot_boundary_ambiguous")
            elif (event.kind == "order" and event.direction in {1, 2}
                  and event.order_id not in state.orders and len(state.orders) >= self._max_orders):
                self._degrade(state, "order_reference_capacity")
                state.history_floor_ns = max(state.history_floor_ns, event.event_time_ns)
            else:
                self._record_increment(state, event, raw.source_sequence)
                self._apply_book_event(state, event, raw.source_sequence)
        else:
            assert update is not None
            self._apply_legacy_update(state, update, raw.source_sequence)
        if previous_event_time_ns and state.last_event_time_ns < previous_event_time_ns:
            self._degrade(state, "event_time_regression")
        state.feed_event_times[raw.feed_kind] = max(previous_event_time_ns, state.last_event_time_ns)
        if continuity_broken:
            # Calibration must not erase a gap detected on this very input.
            self._degrade(state, "input_sequence_gap", quality_state="GAP")
        state.book_sequence += 1
        self._save_state(state)
        return self._snapshot(state)

    def apply_gap(self, gap: RawGap) -> tuple[dict[str, object], ...]:
        """Invalidate only matching books and remove any unprovable cached levels."""
        # A feed-scoped L1 loss does not imply that L2 quote/order/transaction
        # inputs are incomplete. Unknown reasons and shared-source failures
        # remain conservative and still invalidate the affected book.
        if gap.feed_kind is FeedKind.L1_TICK and gap.reason in {
            'provider_callback_queue_overflow', 'provider_feed_sequence_gap',
            'callback_decode_failure', 'live_transport_gap', 'ingress_full',
        }:
            return ()
        affected: list[dict[str, object]] = []
        if gap.symbol is None:
            keys = self._keys_by_source_generation.get(
                (gap.source_id, gap.source_generation), ()
            )
        else:
            key = (gap.source_id, gap.symbol, gap.source_generation)
            keys = (key,) if key in self._states else ()
        for key in tuple(keys):
            state = self._states[key]
            if state.source_session_id != gap.source_session_id:
                continue
            if gap.source_sequence_end <= state.lineage_sequence_end:
                continue
            state.quality_state = "GAP"
            state.reason = gap.reason
            state.quality_reasons.add(gap.reason)
            state.has_baseline = False
            state.orders.clear()
            state.recent.clear()
            state.recent_bytes = 0
            state.history_floor_ns = max(state.history_floor_ns, state.last_event_time_ns)
            state.lineage_sequence_end = max(
                state.lineage_sequence_end, gap.source_sequence_end
            )
            state.last_received_at_utc_ns = gap.detected_at_utc_ns
            self._save_state(state)
            affected.append(self._snapshot(state))
        return tuple(affected)

    def current_events(
        self,
        *,
        source_id: str,
        symbols: tuple[str, ...],
    ) -> tuple[tuple[str, dict[str, object]], ...]:
        """Return current state for internal legacy adapters, never public replay."""
        selected: list[tuple[str, dict[str, object]]] = []
        for symbol in dict.fromkeys(symbols):
            key = self._latest_key_by_source_symbol.get((source_id, symbol))
            if key is None:
                continue
            state = self._states[key]
            selected.append(("l2.book", self._snapshot(state)))
        return tuple(selected)

    def current_events_all(
        self, *, source_id: str
    ) -> tuple[tuple[str, dict[str, object]], ...]:
        """Return one latest bounded recovery event for every known symbol."""
        symbols = tuple(
            symbol
            for candidate_source, symbol in self._latest_key_by_source_symbol
            if candidate_source == source_id
        )
        return self.current_events(source_id=source_id, symbols=symbols)

    def snapshot(self) -> L2StateSnapshot:
        return L2StateSnapshot(
            state_count=len(self._states),
            symbol_count=len(self._generations_by_source_symbol),
            book_level_count=sum(
                len(state.bids) + len(state.asks) for state in self._states.values()
            ),
            max_symbols=self._max_symbols,
            max_generations_per_symbol=self._max_generations_per_symbol,
            max_book_levels_per_side=self._max_book_levels_per_side,
            evicted_generation_total=self._evicted_generation_total,
        )

    def persist_all_checkpoints(self) -> int:
        """Durably materialize the current in-memory recovery state once."""
        for state in self._states.values():
            self._checkpoint_store.save(
                (state.source_id, state.symbol, state.generation),
                self._checkpoint_document(state),
            )
        self._dirty_checkpoint_keys.clear()
        return len(self._states)

    def persist_dirty_checkpoints(self) -> int:
        saved = 0
        for key in tuple(self._dirty_checkpoint_keys):
            state = self._states.get(key)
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

    def _mark_trigger(
        self,
        state: _BookState,
        raw: RawInput,
        event: L2BookEvent | None,
        update: L2Update | None,
    ) -> None:
        state.last_trigger_feed = raw.feed_kind.value
        state.last_trigger_event_id = raw_fact_event_id(raw)
        state.calibrated_by_quote = bool(
            event is not None and event.kind == "quote"
        ) or bool(update is not None and update.operation == "snapshot")

    def _apply_book_event(
        self, state: _BookState, event: L2BookEvent, source_sequence: int
    ) -> None:
        if event.kind == "quote":
            state.bids = self._levels_to_book(event.bids)
            state.asks = self._levels_to_book(event.asks)
            state.orders.clear()
            state.has_baseline = True
            state.quality_state = "READY"
            state.reason = None
            state.quality_reasons.clear()
            state.lineage_sequence_start = source_sequence
            return
        if not state.has_baseline:
            self._degrade(state, "baseline_quote_required", quality_state="WARMING")
        if event.kind == "order":
            self._apply_order(state, event)
        else:
            self._apply_transaction(state, event)

    def _record_increment(self, state: _BookState, event: L2BookEvent, sequence: int) -> None:
        ids = {event.order_id, event.buy_order_id, event.sell_order_id} - {None}
        before = {i: state.orders[i].copy() if i in state.orders else None for i in ids}
        representation = repr((event, before))
        # EXACT same UTF-8 repr budget as before, not an RSS estimate. ASCII
        # requires no second bytes allocation; Unicode retains exact encoding.
        size = len(representation) if representation.isascii() else len(representation.encode("utf-8"))
        state.recent.append((event, sequence, before, size))
        state.recent_bytes += size
        high_time = max(event.event_time_ns, *state.feed_event_times.values(), 0)
        while state.recent and (
            len(state.recent) > self._max_recent_events
            or state.recent_bytes > self._max_recent_bytes
            or high_time - state.recent[0][0].event_time_ns > self._recent_window_ns
        ):
            old, _, _, used = state.recent.popleft()
            state.recent_bytes -= used
            state.history_floor_ns = max(state.history_floor_ns, old.event_time_ns)

    def _calibrate(self, state: _BookState, event: L2BookEvent, sequence: int) -> None:
        cut = event.event_time_ns
        high = max(state.feed_event_times.values(), default=state.last_event_time_ns)
        if cut < max(state.snapshot_time_ns, state.history_floor_ns):
            state.calibrated_by_quote = False
            self._degrade(state, "snapshot_history_unavailable")
            return
        if cut < high and self._snapshot_profile is None:
            # No supplier cut/unit contract: retaining a known newer book is safer
            # than overwriting it with an older snapshot or guessing replay order.
            state.calibrated_by_quote = False
            self._degrade(state, "snapshot_cut_unproven")
            return
        if self._snapshot_profile is None:
            had_orders = bool(state.orders)
            self._apply_book_event(state, event, sequence)
            if had_orders:
                self._degrade(state, "order_reference_reconciliation_unverified")
        else:
            after = [item for item in state.recent if item[0].event_time_ns > cut]
            times = [item[0].event_time_ns for item in state.recent]
            if any(a > b for a, b in zip(times, times[1:])):
                state.calibrated_by_quote = False
                self._degrade(state, "snapshot_increment_order_ambiguous")
                return
            orders = {i: o.copy() for i, o in state.orders.items()}
            for _, _, before, _ in reversed(after):
                for i, o in before.items():
                    if o is None:
                        orders.pop(i, None)
                    else:
                        orders[i] = o.copy()
            self._apply_book_event(state, event, sequence)
            # Retain only provable references at visible snapshot levels. The
            # aggregate baseline already includes them; never add them again.
            totals: dict[tuple[str, float], float] = {}
            for o in orders.values():
                key = (o.side, o.price)
                totals[key] = totals.get(key, 0.0) + o.remaining
            for i, o in orders.items():
                book = state.bids if o.side == "bid" else state.asks
                if o.price in book and totals[(o.side, o.price)] <= book[o.price]:
                    state.orders[i] = o
                else:
                    self._degrade(state, "snapshot_order_reference_unproven")
            state.recent.clear()
            state.recent_bytes = 0
            for increment, seq, _, _ in after:
                self._record_increment(state, increment, seq)
                self._apply_book_event(state, increment, seq)
        if self._snapshot_profile is None:
            state.recent.clear()
            state.recent_bytes = 0
        state.snapshot_time_ns = cut
        state.history_floor_ns = max(state.history_floor_ns, cut)

    def _apply_order(self, state: _BookState, event: L2BookEvent) -> None:
        assert event.order_id is not None
        assert event.direction is not None
        assert event.price is not None
        assert event.quantity is not None
        if event.direction in {1, 2}:
            if event.price == 0:
                # Type-4 IOC and type-6 own-best callbacks can carry zero.
                # Without a proven price/reference boundary, even the current
                # best level is not a justified price for an implicit order.
                # Keep known levels and mark PARTIAL; never add a zero level.
                state.orders.pop(event.order_id, None)
                self._degrade(state, "unpriced_market_order")
                return
            side = "bid" if event.direction == 1 else "ask"
            previous = state.orders.get(event.order_id)
            if previous is not None and previous.remaining > 0:
                self._adjust_level(state, previous.side, previous.price, -previous.remaining)
                self._degrade(state, "duplicate_order_id_replaced")
            self._adjust_level(state, side, event.price, event.quantity)
            state.orders[event.order_id] = _OrderState(side, event.price, event.quantity)
            return
        side = "bid" if event.direction == 3 else "ask"
        order = state.orders.get(event.order_id)
        if order is not None and order.side == side:
            self._consume_order(state, event.order_id, event.quantity)
            return
        self._adjust_level(state, side, event.price, -event.quantity)
        self._degrade(state, "unmatched_cancel_reference")

    def _apply_transaction(self, state: _BookState, event: L2BookEvent) -> None:
        assert event.price is not None
        assert event.quantity is not None
        references = tuple(
            dict.fromkeys(
                value
                for value in (event.buy_order_id, event.sell_order_id)
                if value is not None
            )
        )
        matched: set[str] = set()
        for order_id in references:
            if order_id in state.orders:
                self._consume_order(state, order_id, event.quantity)
                matched.add(order_id)

        if event.trade_flag == 3:
            if not matched:
                self._degrade(state, "unmatched_szse_cancel_reference")
            return

        passive_side = "ask" if event.trade_flag == 1 else "bid" if event.trade_flag == 2 else None
        passive_reference = (
            event.sell_order_id if passive_side == "ask" else event.buy_order_id
        )
        if passive_side is not None and passive_reference not in matched:
            self._adjust_level(state, passive_side, event.price, -event.quantity)
            self._degrade(state, "unmatched_trade_reference")
        elif passive_side is None and not matched:
            self._degrade(state, "unknown_trade_direction")

    def _consume_order(
        self, state: _BookState, order_id: str, requested_quantity: float
    ) -> None:
        order = state.orders[order_id]
        consumed = min(order.remaining, requested_quantity)
        self._adjust_level(state, order.side, order.price, -consumed)
        order.remaining -= consumed
        if order.remaining <= 0:
            del state.orders[order_id]
        if consumed < requested_quantity:
            self._degrade(state, "order_remaining_underflow")

    def _adjust_level(
        self, state: _BookState, side: str, price: float, delta: float
    ) -> None:
        book = state.bids if side == "bid" else state.asks
        if price not in book and delta > 0 and len(book) >= self._max_book_levels_per_side:
            raise RealtimeContractError("L2 book level capacity is exhausted")
        current = book.get(price, 0.0)
        updated = current + delta
        if updated <= 0:
            book.pop(price, None)
            if updated < 0:
                self._degrade(state, "book_level_underflow")
        else:
            book[price] = updated

    def _degrade(
        self, state: _BookState, reason: str, *, quality_state: str = "PARTIAL"
    ) -> None:
        if state.quality_state != "QUARANTINED":
            state.quality_state = quality_state
        state.reason = reason
        state.quality_reasons.add(reason)

    def _apply_legacy_update(
        self, state: _BookState, update: L2Update, source_sequence: int
    ) -> None:
        if update.operation == "snapshot":
            state.bids = self._levels_to_book(update.bids)
            state.asks = self._levels_to_book(update.asks)
            state.has_baseline = True
            state.quality_state = "READY"
            state.reason = None
            state.quality_reasons.clear()
            state.lineage_sequence_start = source_sequence
            return
        if not state.has_baseline:
            self._degrade(state, "baseline_quote_required", quality_state="WARMING")
            return
        self._apply_mutation(state, update)

    def _apply_mutation(self, state: _BookState, update: L2Update) -> None:
        assert update.side is not None
        assert update.price is not None
        book = state.bids if update.side == "bid" else state.asks
        if update.operation == "delete":
            book.pop(update.price, None)
            return
        assert update.quantity is not None
        if update.price not in book and len(book) >= self._max_book_levels_per_side:
            raise RealtimeContractError("L2 book level capacity is exhausted")
        book[update.price] = update.quantity

    def _levels_to_book(self, levels: tuple[PriceLevel, ...]) -> _PriceBook:
        if len(levels) > self._max_book_levels_per_side:
            raise RealtimeContractError("L2 snapshot exceeds book level capacity")
        if _extension is not None and len(levels) >= 64:
            try:
                values, prices = _extension.build_price_book(levels)
            except ValueError as exc:
                raise RealtimeContractError(str(exc)) from exc
            book = _PriceBook.__new__(_PriceBook)
            book._values, book._prices = values, prices
            return book
        book = {}
        nonzero_count = 0
        for level in levels:
            # Ignore zero entries even if the same price occurs elsewhere.
            quantity = level.quantity
            if quantity != 0:
                book[level.price] = quantity
                nonzero_count += 1
        # One hash-table write per nonzero input, not contains+write. Counts
        # prove uniqueness without a second input pass. This private candidate
        # is never exposed or installed if any nonzero price was overwritten.
        if len(book) != nonzero_count:
            raise RealtimeContractError("L2 snapshot contains duplicate price level")
        return _PriceBook._from_owned_values(book)

    def _register_state(self, state: _BookState) -> None:
        # Old checkpoints keep their exact list format; rebuild only the index.
        if not isinstance(state.bids, _PriceBook):
            state.bids = _PriceBook(state.bids)
        if not isinstance(state.asks, _PriceBook):
            state.asks = _PriceBook(state.asks)
        key = (state.source_id, state.symbol, state.generation)
        series = (state.source_id, state.symbol)
        if key in self._states:
            raise L2CheckpointError("duplicate L2 checkpoint key")
        if (
            len(state.bids) > self._max_book_levels_per_side
            or len(state.asks) > self._max_book_levels_per_side
        ):
            raise L2CheckpointError("L2 checkpoint exceeds book level capacity")
        if series not in self._generations_by_source_symbol:
            if len(self._generations_by_source_symbol) >= self._max_symbols:
                raise RealtimeContractError("L2 symbol capacity is exhausted")
            self._generations_by_source_symbol[series] = set()
        generations = self._generations_by_source_symbol[series]
        self._states[key] = state
        generations.add(state.generation)
        self._keys_by_source_generation.setdefault(
            (state.source_id, state.generation), set()
        ).add(key)
        latest = self._latest_key_by_source_symbol.get(series)
        if latest is None or state.generation > latest[2]:
            self._latest_key_by_source_symbol[series] = key
        while len(generations) > self._max_generations_per_symbol:
            self._evict_state((state.source_id, state.symbol, min(generations)))

    def _evict_state(self, key: tuple[str, str, int]) -> None:
        state = self._states.pop(key)
        self._dirty_checkpoint_keys.discard(key)
        if self._checkpoint_writes_enabled:
            delete = getattr(self._checkpoint_store, "delete", None)
            if callable(delete):
                delete(key)
        source_generation = (state.source_id, state.generation)
        generation_keys = self._keys_by_source_generation[source_generation]
        generation_keys.remove(key)
        if not generation_keys:
            del self._keys_by_source_generation[source_generation]
        series = (state.source_id, state.symbol)
        generations = self._generations_by_source_symbol[series]
        generations.remove(state.generation)
        if not generations:
            del self._generations_by_source_symbol[series]
            self._latest_key_by_source_symbol.pop(series, None)
        elif self._latest_key_by_source_symbol.get(series) == key:
            generation = max(generations)
            self._latest_key_by_source_symbol[series] = (
                state.source_id,
                state.symbol,
                generation,
            )
        self._evicted_generation_total += 1

    def state_sizes(self, raw: RawInput) -> dict[str, int]:
        """O(1) diagnostics for a slow trigger; never traverse retained state."""
        state = self._states.get((raw.source_id, raw.symbol, raw.source_generation))
        if state is None:
            return {}
        return {"bid_levels": len(state.bids), "ask_levels": len(state.asks),
                "orders": len(state.orders), "recent_events": len(state.recent),
                "recent_bytes": state.recent_bytes}

    def _snapshot(self, state: _BookState) -> dict[str, object]:
        if self._snapshot_observer is not None:
            try:
                self._snapshot_observer()
            except Exception:
                self.snapshot_observer_errors += 1
        # Also support callers constructing legacy in-memory states directly.
        if not isinstance(state.bids, _PriceBook):
            state.bids = _PriceBook(state.bids)
        if not isinstance(state.asks, _PriceBook):
            state.asks = _PriceBook(state.asks)
        bids = state.bids.top(self._max_depth, reverse=True)
        asks = state.asks.top(self._max_depth, reverse=False)
        padded_bids, padded_asks = project_levels(bids, asks, self._max_depth)
        start = state.lineage_sequence_start or max(1, state.last_source_sequence)
        end = state.lineage_sequence_end or max(1, state.last_source_sequence)
        # A rejected late quote must not relabel a newer retained book as an
        # earlier trading phase. Keep event_time_ns as the actual trigger time;
        # using the observed high watermark here must not make that input fresh.
        phase = _market_phase(max((state.last_event_time_ns, *state.feed_event_times.values())))
        quality_state = state.quality_state
        quality_reasons = set(state.quality_reasons)
        if bids and asks:
            best_bid = bids[0][0]
            best_ask = asks[0][0]
            if best_bid >= best_ask:
                relation = "crossed" if best_bid > best_ask else "locked"
                origin = "vendor" if state.calibrated_by_quote else "fitted"
                quality_reasons.add(f"{origin}_{relation}_{phase}")
                if quality_state == "READY":
                    quality_state = "PARTIAL"
        complete = quality_state == "READY" and state.has_baseline
        reported_reasons = sorted(quality_reasons)
        return {
            "source_id": state.source_id,
            "source_session_id": state.source_session_id,
            "symbol": state.symbol,
            "exchange": state.exchange,
            "source_generation": state.generation,
            "depth": self._max_depth,
            "fit_revision": self.FIT_REVISION,
            "quality_policy_revision": self.QUALITY_POLICY_REVISION,
            "field_schema_revision": state.field_schema_revision,
            "quality_state": quality_state,
            "quality_reason": state.reason or (reported_reasons[0] if reported_reasons else None),
            "quality": "COMPLETE" if complete else "PARTIAL",
            "quality_reasons": reported_reasons,
            "market_phase": phase,
            "event_time_ns": state.last_event_time_ns,
            "received_at_utc_ns": state.last_received_at_utc_ns,
            "input_sequence": max(1, state.last_source_sequence),
            "source_sequence": max(1, state.last_source_sequence),
            # Public ordering must be independent of when a hot replica loaded
            # the shared checkpoint. Local apply counts can differ after WAL
            # recovery. The per-symbol L2 feed cursors are source-owned and
            # advance by one for each contiguous accepted L2 input. Missing
            # inputs remain visible as jumps; never subtract/renumber gaps.
            "book_sequence": sum(state.last_feed_sequence.values()),
            "trigger_feed": state.last_trigger_feed,
            "trigger_event_id": state.last_trigger_event_id,
            "calibrated_by_quote": state.calibrated_by_quote,
            "input_feed_sequences": {
                feed.value: sequence for feed, sequence in state.last_feed_sequence.items()
            },
            "bids": padded_bids,
            "asks": padded_asks,
            "lineage_sequence_start": start,
            "lineage_sequence_end": end,
        }

    def _save_state(self, state: _BookState) -> None:
        key = (state.source_id, state.symbol, state.generation)
        if not self._checkpoint_writes_enabled:
            self._dirty_checkpoint_keys.add(key)
            return
        self._checkpoint_store.save(
            key,
            self._checkpoint_document(state),
        )
        self._dirty_checkpoint_keys.discard(key)

    def _checkpoint_document(self, state: _BookState) -> dict[str, object]:
        return {
            "fit_revision": self.FIT_REVISION,
            "max_depth": self._max_depth,
            "source_id": state.source_id,
            "source_session_id": state.source_session_id,
            "symbol": state.symbol,
            "exchange": state.exchange,
            "source_generation": state.generation,
            "field_schema_revision": state.field_schema_revision,
            "bids": [[price, quantity] for price, quantity in state.bids.items()],
            "asks": [[price, quantity] for price, quantity in state.asks.items()],
            "orders": [
                [order_id, order.side, order.price, order.remaining]
                for order_id, order in state.orders.items()
            ],
            "last_source_sequence": state.last_source_sequence,
            "last_feed_sequence": {
                feed.value: sequence for feed, sequence in state.last_feed_sequence.items()
            },
            "has_baseline": state.has_baseline,
            "quality_state": state.quality_state,
            "last_event_time_ns": state.last_event_time_ns,
            "last_received_at_utc_ns": state.last_received_at_utc_ns,
            "lineage_sequence_start": state.lineage_sequence_start,
            "lineage_sequence_end": state.lineage_sequence_end,
            "reason": state.reason,
            "quality_reasons": sorted(state.quality_reasons),
            "book_sequence": state.book_sequence,
            "last_trigger_feed": state.last_trigger_feed,
            "last_trigger_event_id": state.last_trigger_event_id,
            "calibrated_by_quote": state.calibrated_by_quote,
            "alignment_profile": self._snapshot_profile,
            "feed_event_times": {feed.value: t for feed, t in state.feed_event_times.items()},
            "snapshot_time_ns": state.snapshot_time_ns,
            "history_floor_ns": max(state.history_floor_ns, *state.feed_event_times.values(), 0),
        }

    def _restore_state(self, document: Mapping[str, object]) -> _BookState:
        base_required = {
            "fit_revision",
            "max_depth",
            "source_id",
            "source_session_id",
            "symbol",
            "exchange",
            "source_generation",
            "field_schema_revision",
            "bids",
            "asks",
            "last_source_sequence",
            "last_feed_sequence",
            "has_baseline",
            "quality_state",
            "last_event_time_ns",
            "last_received_at_utc_ns",
            "lineage_sequence_start",
            "lineage_sequence_end",
            "reason",
        }
        revision = document.get("fit_revision")
        v3_required = base_required | {
            "orders",
            "quality_reasons",
            "book_sequence",
            "last_trigger_feed",
            "last_trigger_event_id",
            "calibrated_by_quote",
        }
        v4_required = v3_required | {
            "alignment_profile", "feed_event_times", "snapshot_time_ns", "history_floor_ns"
        }
        expected = (base_required if revision == "book-state-v2" else
                    v3_required if revision == "book-state-v3" else v4_required)
        if set(document) != expected:
            raise L2CheckpointError("L2 checkpoint state field set is invalid")
        if revision not in {"book-state-v2", "book-state-v3", self.FIT_REVISION}:
            raise L2CheckpointError("L2 checkpoint fit revision is incompatible")
        if document["max_depth"] != self._max_depth:
            raise L2CheckpointError("L2 checkpoint depth is incompatible")
        if revision == self.FIT_REVISION and document["alignment_profile"] != self._snapshot_profile:
            raise L2CheckpointError("L2 checkpoint alignment profile is incompatible")
        try:
            state = _BookState(
                source_id=self._text(document["source_id"], "source_id"),
                source_session_id=self._text(
                    document["source_session_id"], "source_session_id"
                ),
                symbol=self._text(document["symbol"], "symbol"),
                exchange=self._text(document["exchange"], "exchange"),
                generation=self._positive_int(
                    document["source_generation"], "source_generation"
                ),
                field_schema_revision=self._text(
                    document["field_schema_revision"], "field_schema_revision"
                ),
                bids=self._restore_book(document["bids"], "bids"),
                asks=self._restore_book(document["asks"], "asks"),
                orders=(
                    self._restore_orders(document["orders"])
                    if revision != "book-state-v2"
                    else {}
                ),
                last_source_sequence=self._non_negative_int(
                    document["last_source_sequence"], "last_source_sequence"
                ),
                last_feed_sequence=self._restore_feed_sequences(
                    document["last_feed_sequence"]
                ),
                has_baseline=self._boolean(document["has_baseline"], "has_baseline"),
                quality_state=self._quality_state(document["quality_state"]),
                last_event_time_ns=self._non_negative_int(
                    document["last_event_time_ns"], "last_event_time_ns"
                ),
                last_received_at_utc_ns=self._non_negative_int(
                    document["last_received_at_utc_ns"], "last_received_at_utc_ns"
                ),
                lineage_sequence_start=self._non_negative_int(
                    document["lineage_sequence_start"], "lineage_sequence_start"
                ),
                lineage_sequence_end=self._non_negative_int(
                    document["lineage_sequence_end"], "lineage_sequence_end"
                ),
                reason=self._optional_text(document["reason"], "reason"),
                quality_reasons=(
                    self._restore_reasons(document["quality_reasons"])
                    if revision != "book-state-v2"
                    else (
                        {str(document["reason"])}
                        if document["reason"] is not None
                        else set()
                    )
                ),
                book_sequence=(
                    self._non_negative_int(document["book_sequence"], "book_sequence")
                    if revision != "book-state-v2"
                    else self._non_negative_int(
                        document["last_source_sequence"], "last_source_sequence"
                    )
                ),
                last_trigger_feed=(
                    self._optional_text(document["last_trigger_feed"], "last_trigger_feed")
                    or ""
                    if revision != "book-state-v2"
                    else ""
                ),
                last_trigger_event_id=(
                    self._optional_text(
                        document["last_trigger_event_id"], "last_trigger_event_id"
                    )
                    or ""
                    if revision != "book-state-v2"
                    else ""
                ),
                calibrated_by_quote=(
                    self._boolean(document["calibrated_by_quote"], "calibrated_by_quote")
                    if revision != "book-state-v2"
                    else False
                ),
            )
            if revision == self.FIT_REVISION:
                times = document["feed_event_times"]
                if not isinstance(times, dict):
                    raise L2CheckpointError("L2 feed event times are invalid")
                state.feed_event_times = {
                    FeedKind(feed): self._non_negative_int(t, "feed event time")
                    for feed, t in times.items()
                }
                state.snapshot_time_ns = self._non_negative_int(document["snapshot_time_ns"], "snapshot time")
                state.history_floor_ns = self._non_negative_int(document["history_floor_ns"], "history floor")
            else:
                # Legacy checkpoints have no per-feed clock/journal evidence.
                state.feed_event_times = {feed: state.last_event_time_ns for feed in state.last_feed_sequence}
                state.history_floor_ns = state.last_event_time_ns
                self._degrade(state, "checkpoint_alignment_unproven")
            if len(state.orders) > self._max_orders:
                raise L2CheckpointError("L2 checkpoint exceeds order reference capacity")
        except (TypeError, ValueError) as error:
            if isinstance(error, L2CheckpointError):
                raise
            raise L2CheckpointError("L2 checkpoint state values are invalid") from error
        if state.quality_state == "READY" and not state.has_baseline:
            raise L2CheckpointError("READY L2 checkpoint lacks a baseline")
        return state

    @staticmethod
    def _restore_orders(value: object) -> dict[str, _OrderState]:
        if not isinstance(value, list):
            raise L2CheckpointError("L2 checkpoint orders are invalid")
        restored: dict[str, _OrderState] = {}
        for item in value:
            if not isinstance(item, list) or len(item) != 4:
                raise L2CheckpointError("L2 checkpoint order entry is invalid")
            order_id, side, price, remaining = item
            if not isinstance(order_id, str) or not order_id or side not in {"bid", "ask"}:
                raise L2CheckpointError("L2 checkpoint order identity is invalid")
            normalized = PriceLevel(price=price, quantity=remaining)
            if normalized.quantity <= 0 or order_id in restored:
                raise L2CheckpointError("L2 checkpoint order value is invalid")
            restored[order_id] = _OrderState(str(side), normalized.price, normalized.quantity)
        return restored

    @staticmethod
    def _restore_reasons(value: object) -> set[str]:
        if not isinstance(value, list) or any(
            not isinstance(item, str) or not item for item in value
        ):
            raise L2CheckpointError("L2 checkpoint quality reasons are invalid")
        return set(value)

    @staticmethod
    def _restore_book(value: object, field_name: str) -> dict[float, float]:
        if not isinstance(value, list):
            raise L2CheckpointError(f"L2 checkpoint {field_name} is invalid")
        book: dict[float, float] = {}
        for level in value:
            if not isinstance(level, list) or len(level) != 2:
                raise L2CheckpointError(f"L2 checkpoint {field_name} level is invalid")
            price, quantity = level
            normalized = PriceLevel(price=price, quantity=quantity)
            if normalized.price in book:
                raise L2CheckpointError(f"L2 checkpoint {field_name} contains duplicates")
            book[normalized.price] = normalized.quantity
        return book

    @staticmethod
    def _restore_feed_sequences(value: object) -> dict[FeedKind, int]:
        if not isinstance(value, dict):
            raise L2CheckpointError("L2 checkpoint feed sequences are invalid")
        restored: dict[FeedKind, int] = {}
        for feed, sequence in value.items():
            try:
                feed_kind = FeedKind(feed)
            except (TypeError, ValueError) as error:
                raise L2CheckpointError("L2 checkpoint feed kind is invalid") from error
            restored[feed_kind] = L2Fitter._positive_int(sequence, "feed sequence")
        return restored

    @staticmethod
    def _text(value: object, field_name: str) -> str:
        if not isinstance(value, str) or not value:
            raise L2CheckpointError(f"L2 checkpoint {field_name} is invalid")
        return value

    @staticmethod
    def _optional_text(value: object, field_name: str) -> str | None:
        if value is None:
            return None
        return L2Fitter._text(value, field_name)

    @staticmethod
    def _positive_int(value: object, field_name: str) -> int:
        if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
            raise L2CheckpointError(f"L2 checkpoint {field_name} is invalid")
        return value

    @staticmethod
    def _non_negative_int(value: object, field_name: str) -> int:
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise L2CheckpointError(f"L2 checkpoint {field_name} is invalid")
        return value

    @staticmethod
    def _boolean(value: object, field_name: str) -> bool:
        if not isinstance(value, bool):
            raise L2CheckpointError(f"L2 checkpoint {field_name} is invalid")
        return value

    @staticmethod
    def _quality_state(value: object) -> str:
        if value not in {"WARMING", "READY", "PARTIAL", "GAP", "QUARANTINED"}:
            raise L2CheckpointError("L2 checkpoint quality_state is invalid")
        assert isinstance(value, str)
        return value
