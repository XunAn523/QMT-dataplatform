"""Source-neutral real-time stream contracts, processing, and subscriptions."""

from realtime.streaming.catalog import SourceCapability, SourceCatalog
from realtime.streaming.bar_checkpoint import (
    BarCheckpointError,
    BarCheckpointStore,
    InMemoryBarCheckpointStore,
    JsonBarCheckpointStore,
)
from realtime.streaming.contracts import (
    FeedKind,
    L2BookEvent,
    L2Update,
    PriceLevel,
    RawGap,
    RawInput,
    RealtimeContractError,
    SourceActivationReason,
    StreamKind,
    SubscriptionRequest,
    TradeInput,
)
from realtime.streaming.service import RealtimeService
from realtime.streaming.bars import BarStateSnapshot
from realtime.streaming.l2_fit import L2StateSnapshot
from realtime.streaming.l2_checkpoint import (
    InMemoryL2CheckpointStore,
    JsonL2CheckpointStore,
    L2CheckpointError,
    L2CheckpointStore,
)
from realtime.streaming.raw_journal import (
    InMemoryRawJournal,
    JsonlRawWal,
    RawJournal,
    RawJournalError,
    StoredRawFact,
    raw_fact_event_id,
)
from realtime.streaming.trading_calendar import (
    TRADING_CALENDAR_MANIFEST_VERSION,
    SessionWindow,
    TradingBucket,
    TradingCalendarError,
    TradingSessionCalendar,
    china_a_share_calendar,
    load_trading_calendar_manifest,
)

__all__ = [
    "FeedKind",
    "BarCheckpointError",
    "BarCheckpointStore",
    "BarStateSnapshot",
    "InMemoryBarCheckpointStore",
    "JsonBarCheckpointStore",
    "L2Update",
    "L2BookEvent",
    "L2StateSnapshot",
    "PriceLevel",
    "RawGap",
    "RawInput",
    "RealtimeContractError",
    "RealtimeService",
    "InMemoryRawJournal",
    "InMemoryL2CheckpointStore",
    "JsonL2CheckpointStore",
    "L2CheckpointError",
    "L2CheckpointStore",
    "JsonlRawWal",
    "RawJournal",
    "RawJournalError",
    "StoredRawFact",
    "raw_fact_event_id",
    "TRADING_CALENDAR_MANIFEST_VERSION",
    "SessionWindow",
    "TradingBucket",
    "TradingCalendarError",
    "TradingSessionCalendar",
    "china_a_share_calendar",
    "load_trading_calendar_manifest",
    "SourceCapability",
    "SourceCatalog",
    "SourceActivationReason",
    "StreamKind",
    "SubscriptionRequest",
    "TradeInput",
]
