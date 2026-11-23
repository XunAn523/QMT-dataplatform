"""Bootstrap an SDK-free real-time service from one immutable control-plane view."""

from __future__ import annotations

from dataclasses import dataclass

from realtime.control_plane.models import (
    IMPLEMENTED_REALTIME_SOURCE_IDS,
    CatalogSnapshot,
    ControlPlaneError,
)
from realtime.control_plane.store import ControlPlaneStore
from realtime.streaming.service import RealtimeService


@dataclass(frozen=True)
class RealtimeServiceBootstrap:
    """Bind the service to the exact catalog snapshot used for its decisions.

    Refresh is intentionally not implicit.  A new approved control-plane snapshot
    requires a controlled runtime replacement so a running owner, fit worker, bar
    worker, and gateway never disagree about the permitted source surface.
    """

    snapshot: CatalogSnapshot
    service: RealtimeService


def bootstrap_realtime_service(
    store: ControlPlaneStore,
    *,
    subscription_capacity: int = 1_024,
) -> RealtimeServiceBootstrap:
    """Load one snapshot once and construct the data-plane service from it."""
    snapshot = store.load_snapshot()
    unsupported = sorted(
        source.source_id
        for source in snapshot.sources
        if source.owner_enabled and source.source_id not in IMPLEMENTED_REALTIME_SOURCE_IDS
    )
    if unsupported:
        raise ControlPlaneError(
            "enabled source_id is outside the current QMT-only implementation scope: "
            + ", ".join(unsupported)
        )
    return RealtimeServiceBootstrap(
        snapshot=snapshot,
        service=RealtimeService(
            catalog=snapshot.to_streaming_catalog(),
            subscription_capacity=subscription_capacity,
        ),
    )
