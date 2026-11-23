"""Immutable models shared by the source owner and WebSocket control plane."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Mapping

from realtime.streaming.catalog import SourceCapability, SourceCatalog
from realtime.streaming.contracts import BAR_PERIODS_SECONDS, FeedKind, SourceActivationReason


class ControlPlaneError(ValueError):
    """A catalog, lease, or audit operation violates source-control policy."""


class SourceStatus(StrEnum):
    DECLARED = "declared"
    ENTITLED = "entitled"
    SAMPLED = "sampled"
    BENCHMARKED = "benchmarked"
    ENABLED = "enabled"
    PAUSED = "paused"
    RETIRED = "retired"


class WsVisibility(StrEnum):
    HIDDEN = "hidden"
    INTERNAL = "internal"
    CONSUMER = "consumer"


class BarInputPolicy(StrEnum):
    L1_TICK_TRADE = "l1_tick_trade"
    L2_TRANSACTION = "l2_transaction"


# This release deliberately admits only QMT into an owner/data-plane runtime.
# Other source definitions may remain in the catalog while paused so their
# identities stay reserved, but enabling them requires a later reviewed change.
IMPLEMENTED_REALTIME_SOURCE_IDS = frozenset({"qmt"})


def _required_text(value: str, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ControlPlaneError(f"{field_name} must be non-empty text")
    return value


def _require_sha256(value: str, field_name: str) -> str:
    _required_text(value, field_name)
    if len(value) != 64 or any(character not in "0123456789abcdef" for character in value.lower()):
        raise ControlPlaneError(f"{field_name} must be a SHA-256 hexadecimal digest")
    return value.lower()


@dataclass(frozen=True)
class SourceScope:
    """Approved source surface; this data is server-owned and immutable per snapshot."""

    feeds: frozenset[FeedKind]
    markets: frozenset[str]
    asset_classes: frozenset[str]
    allowed_symbols: frozenset[str]
    max_depth: int
    bar_periods: frozenset[str]
    bar_input_policy: BarInputPolicy
    field_schema_revision: str

    def __post_init__(self) -> None:
        if not self.feeds:
            raise ControlPlaneError("source scope requires at least one feed")
        if not self.markets or any(not item for item in self.markets):
            raise ControlPlaneError("source scope requires non-empty markets")
        if not self.asset_classes or any(not item for item in self.asset_classes):
            raise ControlPlaneError("source scope requires non-empty asset_classes")
        if not self.allowed_symbols or any(not item for item in self.allowed_symbols):
            raise ControlPlaneError("source scope requires non-empty allowed_symbols")
        if self.max_depth <= 0:
            raise ControlPlaneError("source scope max_depth must be positive")
        if not self.bar_periods or not self.bar_periods <= frozenset(BAR_PERIODS_SECONDS):
            raise ControlPlaneError("source scope contains unsupported bar periods")
        _required_text(self.field_schema_revision, "field_schema_revision")


@dataclass(frozen=True)
class SourceDefinition:
    """One approved source identity and its currently published capability."""

    source_id: str
    source_profile_ref: str
    status: SourceStatus
    ws_visibility: WsVisibility
    config_hash: str
    adapter_release: str
    sdk_release: str
    revision: int
    scope: SourceScope
    approval_ref: str

    def __post_init__(self) -> None:
        source_id = _required_text(self.source_id, "source_id")
        if source_id != source_id.lower():
            raise ControlPlaneError("source_id must be stable lowercase text")
        _required_text(self.source_profile_ref, "source_profile_ref")
        _require_sha256(self.config_hash, "config_hash")
        _required_text(self.adapter_release, "adapter_release")
        _required_text(self.sdk_release, "sdk_release")
        _required_text(self.approval_ref, "approval_ref")
        if not isinstance(self.revision, int) or self.revision <= 0:
            raise ControlPlaneError("revision must be a positive integer")

    @property
    def owner_enabled(self) -> bool:
        return self.status is SourceStatus.ENABLED

    @property
    def consumer_visible(self) -> bool:
        return self.owner_enabled and self.ws_visibility is WsVisibility.CONSUMER

    def streaming_capability(self) -> SourceCapability:
        """Project the approved control-plane record into the SDK-free data plane."""
        return SourceCapability(
            source_id=self.source_id,
            enabled=self.owner_enabled,
            feeds=self.scope.feeds,
            max_depth=self.scope.max_depth,
            bar_periods=self.scope.bar_periods,
            allowed_symbols=self.scope.allowed_symbols,
            consumer_visible=self.consumer_visible,
            bar_input_feed=(
                FeedKind.L1_TICK
                if self.scope.bar_input_policy is BarInputPolicy.L1_TICK_TRADE
                else FeedKind.L2_TRANSACTION
            ),
        )


@dataclass(frozen=True)
class CatalogSnapshot:
    """An immutable, atomically loaded source-control view for one runtime release."""

    snapshot_id: str
    published_at_utc_ns: int
    sources: tuple[SourceDefinition, ...]

    def __post_init__(self) -> None:
        _required_text(self.snapshot_id, "snapshot_id")
        if not isinstance(self.published_at_utc_ns, int) or self.published_at_utc_ns < 0:
            raise ControlPlaneError("published_at_utc_ns must be a non-negative integer")
        source_ids = tuple(source.source_id for source in self.sources)
        if not source_ids:
            raise ControlPlaneError("catalog snapshot requires at least one source")
        if len(set(source_ids)) != len(source_ids):
            raise ControlPlaneError("catalog snapshot source_id values must be unique")

    def source(self, source_id: str) -> SourceDefinition:
        for source in self.sources:
            if source.source_id == source_id:
                return source
        raise ControlPlaneError("source_id is not registered in catalog snapshot")

    def to_streaming_catalog(self) -> SourceCatalog:
        return SourceCatalog(tuple(source.streaming_capability() for source in self.sources))


@dataclass(frozen=True)
class OwnerLease:
    """A single source owner's opaque lease; it contains no SDK or credential material."""

    source_id: str
    source_profile_ref: str
    owner_instance_id: str
    lease_id: str
    expires_at_utc_ns: int
    catalog_revision: int

    def __post_init__(self) -> None:
        _required_text(self.source_id, "source_id")
        _required_text(self.source_profile_ref, "source_profile_ref")
        _required_text(self.owner_instance_id, "owner_instance_id")
        _required_text(self.lease_id, "lease_id")
        if self.expires_at_utc_ns <= 0:
            raise ControlPlaneError("lease expiry must be positive")
        if self.catalog_revision <= 0:
            raise ControlPlaneError("catalog_revision must be positive")

    def is_valid_at(self, now_utc_ns: int) -> bool:
        return now_utc_ns < self.expires_at_utc_ns

    @property
    def fencing_token(self) -> str:
        """Opaque monotonic ownership epoch used to reject stale owner actions."""
        return self.lease_id


@dataclass(frozen=True)
class SourceSessionRecord:
    """Persistent evidence for one source generation allocated under an owner lease."""

    source_id: str
    source_profile_ref: str
    source_session_id: str
    source_generation: int
    owner_instance_id: str
    owner_lease_id: str
    catalog_revision: int
    subscription_manifest_hash: str
    source_sdk_release: str
    source_field_schema_revision: str
    activation_reason: SourceActivationReason
    started_at_utc_ns: int
    ended_at_utc_ns: int | None = None
    end_reason: str | None = None

    def __post_init__(self) -> None:
        _required_text(self.source_id, "source_id")
        _required_text(self.source_profile_ref, "source_profile_ref")
        _required_text(self.source_session_id, "source_session_id")
        _required_text(self.owner_instance_id, "owner_instance_id")
        _required_text(self.owner_lease_id, "owner_lease_id")
        _require_sha256(self.subscription_manifest_hash, "subscription_manifest_hash")
        _required_text(self.source_sdk_release, "source_sdk_release")
        _required_text(self.source_field_schema_revision, "source_field_schema_revision")
        if not isinstance(self.activation_reason, SourceActivationReason):
            raise ControlPlaneError("activation_reason must be a SourceActivationReason")
        if not isinstance(self.source_generation, int) or self.source_generation <= 0:
            raise ControlPlaneError("source_generation must be a positive integer")
        if not isinstance(self.catalog_revision, int) or self.catalog_revision <= 0:
            raise ControlPlaneError("catalog_revision must be a positive integer")
        if not isinstance(self.started_at_utc_ns, int) or self.started_at_utc_ns < 0:
            raise ControlPlaneError("started_at_utc_ns must be a non-negative integer")
        if self.ended_at_utc_ns is None:
            if self.end_reason is not None:
                raise ControlPlaneError("active source session cannot have an end_reason")
            return
        if self.ended_at_utc_ns < self.started_at_utc_ns:
            raise ControlPlaneError("source session cannot end before it starts")
        _required_text(self.end_reason, "end_reason")


_SENSITIVE_AUDIT_KEYS = frozenset({"credential", "password", "secret", "token", "access_key"})


@dataclass(frozen=True)
class AuditEvent:
    """Structured audit event deliberately limited to safe identifiers and metadata."""

    event_type: str
    source_id: str
    source_profile_ref: str
    actor: str
    occurred_at_utc_ns: int
    correlation_id: str
    metadata: Mapping[str, str | int | float | bool | None] = field(default_factory=dict)

    def __post_init__(self) -> None:
        _required_text(self.event_type, "event_type")
        _required_text(self.source_id, "source_id")
        _required_text(self.source_profile_ref, "source_profile_ref")
        _required_text(self.actor, "actor")
        _required_text(self.correlation_id, "correlation_id")
        if not isinstance(self.occurred_at_utc_ns, int) or self.occurred_at_utc_ns < 0:
            raise ControlPlaneError("occurred_at_utc_ns must be a non-negative integer")
        unsafe_keys = {
            str(key) for key in self.metadata if any(part in str(key).lower() for part in _SENSITIVE_AUDIT_KEYS)
        }
        if unsafe_keys:
            raise ControlPlaneError("audit metadata must not contain credential material")
