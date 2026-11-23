"""Stable owner-facing call surface retained for future real market SDK bindings.

Acceptance tests replace this transport with ``WsTestSourceRegistry`` and never
invoke a vendor SDK.  A production-only QMT or EMT package may implement this
protocol later without changing callback, raw, fitting, or consumer contracts.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from realtime.streaming.contracts import FeedKind


@dataclass(frozen=True)
class SdkSubscription:
    """An immutable, already-approved subscription passed from owner to an SDK binding."""

    manifest_hash: str
    symbols: tuple[str, ...]
    feeds: tuple[FeedKind, ...]
    depth: int

    def __post_init__(self) -> None:
        if (
            len(self.manifest_hash) != 64
            or any(
                character not in "0123456789abcdef"
                for character in self.manifest_hash.lower()
            )
        ):
            raise ValueError("SDK subscription manifest_hash must be SHA-256")
        if not self.symbols or any(not symbol for symbol in self.symbols):
            raise ValueError("SDK subscription symbols must be non-empty")
        if not self.feeds or self.depth <= 0:
            raise ValueError("SDK subscription feeds and positive depth are required")


@dataclass(frozen=True)
class SdkSessionDescriptor:
    """Non-secret facts returned after a real SDK connection is established."""

    sdk_session_ref: str
    sdk_release: str
    field_schema_revision: str

    def __post_init__(self) -> None:
        if (
            not self.sdk_session_ref
            or not self.sdk_release
            or not self.field_schema_revision
        ):
            raise ValueError("SDK session descriptor fields must be non-empty")


@runtime_checkable
class SourceSdkClient(Protocol):
    """The only real-SDK methods retained by the source-owner boundary."""

    @property
    def source_id(self) -> str:
        """Return the fixed catalog source identity implemented by this client."""

    def connect(self, *, source_profile_ref: str) -> SdkSessionDescriptor:
        """Open one SDK session using a server-managed profile reference."""

    def subscribe(self, session: SdkSessionDescriptor, subscription: SdkSubscription) -> None:
        """Install exactly one pre-approved immutable subscription manifest."""

    def unsubscribe(self, session: SdkSessionDescriptor, subscription: SdkSubscription) -> None:
        """Remove that exact approved subscription without accepting consumer parameters."""

    def close(self, session: SdkSessionDescriptor) -> None:
        """Close the SDK session and release provider resources."""


__all__ = ["SdkSessionDescriptor", "SdkSubscription", "SourceSdkClient"]
