from __future__ import annotations

from uuid import uuid4

import pytest

from realtime.control_plane import ControlPlaneError, probe_owner_guard


class Cursor:
    def __init__(self, row: tuple[object, ...] | None) -> None:
        self.row = row
        self.executed: list[tuple[str, object | None]] = []

    def __enter__(self) -> "Cursor":
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def execute(self, query: str, values: object | None = None) -> None:
        self.executed.append((query, values))

    def fetchone(self) -> tuple[object, ...] | None:
        return self.row


class Connection:
    def __init__(self, cursor: Cursor) -> None:
        self._cursor = cursor

    def __enter__(self) -> "Connection":
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def cursor(self) -> Cursor:
        return self._cursor


def test_owner_probe_is_read_only_and_uses_database_clock() -> None:
    cursor = Cursor(("enabled", "windows:123", uuid4(), True, 8_500, uuid4(), 42))
    snapshot = probe_owner_guard(
        lambda: Connection(cursor),
        source_id="qmt",
        source_profile_ref="qmt-prod-v1",
    )
    assert not snapshot.free
    assert snapshot.owner_instance_id == "windows:123"
    assert snapshot.source_generation == 42
    assert cursor.executed[0] == ("SET TRANSACTION READ ONLY", None)
    assert "clock_timestamp()" in cursor.executed[1][0]
    assert cursor.executed[1][1] == ("qmt", "qmt-prod-v1")
    assert all(
        keyword not in cursor.executed[1][0].upper()
        for keyword in ("INSERT ", "UPDATE ", "DELETE ")
    )


def test_owner_probe_reports_clean_free_state() -> None:
    cursor = Cursor(("enabled", None, None, False, 0, None, None))
    snapshot = probe_owner_guard(
        lambda: Connection(cursor),
        source_id="qmt",
        source_profile_ref="qmt-prod-v1",
    )
    assert snapshot.free
    assert snapshot.lease_remaining_ms == 0


def test_owner_probe_fails_closed_for_unknown_profile() -> None:
    cursor = Cursor(None)
    with pytest.raises(ControlPlaneError, match="not published"):
        probe_owner_guard(
            lambda: Connection(cursor),
            source_id="qmt",
            source_profile_ref="missing",
        )
