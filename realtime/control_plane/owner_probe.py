"""Read-only deployment probe for the cross-runtime QMT owner fence."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

from realtime.control_plane.models import ControlPlaneError


@dataclass(frozen=True)
class OwnerGuardSnapshot:
    source_id: str
    source_profile_ref: str
    catalog_status: str
    owner_instance_id: str | None
    lease_id: str | None
    lease_valid: bool
    lease_remaining_ms: int
    active_session_id: str | None
    source_generation: int | None

    @property
    def free(self) -> bool:
        return not self.lease_valid and self.active_session_id is None


def probe_owner_guard(
    connection_factory: Callable[[], Any],
    *,
    source_id: str,
    source_profile_ref: str,
) -> OwnerGuardSnapshot:
    """Read one server-clock-consistent lease/session view without taking a lock."""
    query = """
        SELECT catalog.status,
               owner.owner_instance_id,
               owner.lease_id,
               COALESCE(owner.expires_at > clock_timestamp(), FALSE),
               COALESCE(
                   GREATEST(
                       0,
                       FLOOR(EXTRACT(EPOCH FROM (owner.expires_at - clock_timestamp())) * 1000)
                   )::bigint,
                   0
               ),
               session.source_session_id,
               session.source_generation
          FROM realtime_control.realtime_source_catalog AS catalog
          LEFT JOIN realtime_control.realtime_owner_lease AS owner
            ON owner.source_id = catalog.source_id
           AND owner.source_profile_ref = catalog.source_profile_ref
          LEFT JOIN realtime_control.realtime_source_session AS session
            ON session.source_id = catalog.source_id
           AND session.source_profile_ref = catalog.source_profile_ref
           AND session.ended_at IS NULL
         WHERE catalog.source_id = %s
           AND catalog.source_profile_ref = %s
    """
    with connection_factory() as connection, connection.cursor() as cursor:
        cursor.execute("SET TRANSACTION READ ONLY")
        cursor.execute(query, (source_id, source_profile_ref))
        row = cursor.fetchone()
    if row is None:
        raise ControlPlaneError("owner guard source profile is not published")
    return OwnerGuardSnapshot(
        source_id=source_id,
        source_profile_ref=source_profile_ref,
        catalog_status=str(row[0]),
        owner_instance_id=str(row[1]) if row[1] is not None else None,
        lease_id=str(row[2]) if row[2] is not None else None,
        lease_valid=bool(row[3]),
        lease_remaining_ms=int(row[4]),
        active_session_id=str(row[5]) if row[5] is not None else None,
        source_generation=int(row[6]) if row[6] is not None else None,
    )


__all__ = ["OwnerGuardSnapshot", "probe_owner_guard"]
