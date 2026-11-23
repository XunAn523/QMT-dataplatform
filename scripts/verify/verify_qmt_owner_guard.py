"""Read-only production preflight for the shared QMT owner guard."""

from __future__ import annotations

import argparse
from pathlib import Path

from realtime.control_plane import (
    ControlPlaneError,
    probe_owner_guard,
    psycopg_connection_factory,
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dsn-file", type=Path, required=True)
    parser.add_argument("--source-profile-ref", required=True)
    expected = parser.add_mutually_exclusive_group(required=True)
    expected.add_argument("--expect-free", action="store_true")
    expected.add_argument("--expect-owner")
    expected.add_argument("--expect-active", action="store_true")
    args = parser.parse_args(argv)
    try:
        dsn = _secret_text(args.dsn_file)
        snapshot = probe_owner_guard(
            psycopg_connection_factory(dsn),
            source_id="qmt",
            source_profile_ref=args.source_profile_ref,
        )
        if snapshot.catalog_status != "enabled":
            raise ControlPlaneError("QMT source catalog is not enabled")
        if args.expect_free and not snapshot.free:
            raise ControlPlaneError("QMT owner guard is not free")
        if args.expect_owner:
            if (
                not snapshot.lease_valid
                or snapshot.owner_instance_id != args.expect_owner
                or snapshot.active_session_id is None
            ):
                raise ControlPlaneError("QMT owner guard does not match the expected owner")
        if args.expect_active and (
            not snapshot.lease_valid
            or snapshot.owner_instance_id is None
            or snapshot.active_session_id is None
        ):
            raise ControlPlaneError("QMT owner guard has no active fenced session")
    except (OSError, UnicodeError, ControlPlaneError) as error:
        print(f"QMT_OWNER_GUARD=FAIL reason={error}")
        return 1
    state = "free" if snapshot.free else "active"
    print(
        "QMT_OWNER_GUARD=PASS "
        f"state={state} owner={snapshot.owner_instance_id or '-'} "
        f"generation={snapshot.source_generation or 0} "
        f"lease_remaining_ms={snapshot.lease_remaining_ms}"
    )
    return 0


def _secret_text(path: Path) -> str:
    if not path.is_absolute() or not path.is_file():
        raise ControlPlaneError("control-plane DSN file must be an existing absolute file")
    value = path.read_text(encoding="utf-8").strip()
    if not value or "\x00" in value or "\n" in value or "\r" in value:
        raise ControlPlaneError("control-plane DSN file is invalid")
    return value


if __name__ == "__main__":
    raise SystemExit(main())
