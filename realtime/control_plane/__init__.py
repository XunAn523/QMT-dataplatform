"""Persistent source-control contracts, leases, and PostgreSQL access.

This package intentionally contains no market SDK imports.  Provider owners use
its lease controller before opening an SDK session; WS-facing code consumes the
same immutable catalog snapshot for authorization decisions.
"""

from realtime.control_plane.models import (
    IMPLEMENTED_REALTIME_SOURCE_IDS,
    AuditEvent,
    BarInputPolicy,
    CatalogSnapshot,
    ControlPlaneError,
    OwnerLease,
    SourceDefinition,
    SourceScope,
    SourceSessionRecord,
    SourceStatus,
    WsVisibility,
)
from realtime.control_plane.bootstrap import RealtimeServiceBootstrap, bootstrap_realtime_service
from realtime.control_plane.owner import SourceOwnerLeaseController
from realtime.control_plane.owner_probe import OwnerGuardSnapshot, probe_owner_guard
from realtime.control_plane.postgres import PostgresControlPlaneStore, psycopg_connection_factory
from realtime.control_plane.store import ControlPlaneStore, InMemoryControlPlaneStore

__all__ = [
    "AuditEvent",
    "BarInputPolicy",
    "bootstrap_realtime_service",
    "CatalogSnapshot",
    "ControlPlaneError",
    "ControlPlaneStore",
    "InMemoryControlPlaneStore",
    "IMPLEMENTED_REALTIME_SOURCE_IDS",
    "OwnerLease",
    "PostgresControlPlaneStore",
    "RealtimeServiceBootstrap",
    "SourceDefinition",
    "SourceOwnerLeaseController",
    "OwnerGuardSnapshot",
    "probe_owner_guard",
    "SourceScope",
    "SourceSessionRecord",
    "SourceStatus",
    "WsVisibility",
    "psycopg_connection_factory",
]
