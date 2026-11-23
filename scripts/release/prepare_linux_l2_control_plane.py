"""Migrate and publish the approved Linux L2 control plane without exposing secrets."""

from __future__ import annotations

import argparse
import hashlib
import re
import time
from pathlib import Path

from realtime.control_plane import (
    BarInputPolicy,
    CatalogSnapshot,
    ControlPlaneError,
    PostgresControlPlaneStore,
    SourceDefinition,
    SourceScope,
    SourceStatus,
    WsVisibility,
    psycopg_connection_factory,
)
from realtime.poller_owner.replay_callback_adapter import (
    canonical_json_bytes,
    load_subscription_parity_manifest,
    sha256_file,
)
from realtime.streaming import FeedKind


APPROVAL_PREFIX = "APPROVE_LINUX_L2_CONTROL_PLANE_V1"
MIGRATIONS = (
    "20260902_realtime_control_plane.sql",
    "20260902_02_realtime_source_session.sql",
)
LANE_TO_FEED = {
    "l1tick": FeedKind.L1_TICK,
    "l2quote": FeedKind.L2_QUOTE,
    "l2order": FeedKind.L2_ORDER,
    "l2transaction": FeedKind.L2_TRANSACTION,
}


class LinuxL2ControlPlaneError(RuntimeError):
    pass


def _secret_text(path: Path) -> str:
    if not path.is_absolute() or not path.is_file():
        raise LinuxL2ControlPlaneError("DSN file must be an existing absolute file")
    value = path.read_text(encoding="utf-8").strip()
    if not value or any(character in value for character in ("\x00", "\n", "\r")):
        raise LinuxL2ControlPlaneError("DSN file is invalid")
    return value


def build_snapshot(
    *,
    manifest_path: Path,
    expected_commit: str,
    source_profile_ref: str,
    sdk_release: str,
    field_revision: str,
    revision: int,
    approval_ref: str,
) -> tuple[CatalogSnapshot, str]:
    if not re.fullmatch(r"[0-9a-f]{40}", expected_commit):
        raise LinuxL2ControlPlaneError("expected commit must be a full Git SHA-1")
    if (
        not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", source_profile_ref)
        or revision <= 0
        or any(
        not value.strip()
        for value in (source_profile_ref, sdk_release, field_revision, approval_ref)
        )
    ):
        raise LinuxL2ControlPlaneError("control-plane source identity is incomplete")
    manifest = load_subscription_parity_manifest(manifest_path)
    manifest_sha = sha256_file(manifest_path)
    feeds = frozenset(LANE_TO_FEED[str(item["lane"])] for item in manifest["subscriptions"])
    if feeds != frozenset(FeedKind):
        raise LinuxL2ControlPlaneError("production manifest must cover all four QMT feeds")
    symbols = frozenset(
        str(symbol)
        for item in manifest["subscriptions"]
        for symbol in item["symbols"]
    )
    markets = frozenset(
        str(market)
        for item in manifest["subscriptions"]
        for market in item["markets"]
    )
    max_depth = max(int(item["options"]["depth"]) for item in manifest["subscriptions"])
    config_hash = hashlib.sha256(
        canonical_json_bytes(
            {
                "adapter_release": expected_commit,
                "field_revision": field_revision,
                "manifest_sha256": manifest_sha,
                "sdk_release": sdk_release,
                "source_profile_ref": source_profile_ref,
            }
        )
    ).hexdigest()
    source = SourceDefinition(
        source_id="qmt",
        source_profile_ref=source_profile_ref,
        status=SourceStatus.ENABLED,
        ws_visibility=WsVisibility.INTERNAL,
        config_hash=config_hash,
        adapter_release=expected_commit,
        sdk_release=sdk_release,
        revision=revision,
        scope=SourceScope(
            feeds=feeds,
            markets=markets,
            asset_classes=frozenset({"stock"}),
            allowed_symbols=symbols,
            max_depth=max_depth,
            bar_periods=frozenset({"1m", "5m", "15m", "30m", "60m"}),
            bar_input_policy=BarInputPolicy.L2_TRANSACTION,
            field_schema_revision=field_revision,
        ),
        approval_ref=approval_ref,
    )
    return (
        CatalogSnapshot(
            snapshot_id=f"linux-l2-{expected_commit}-{revision}",
            published_at_utc_ns=time.time_ns(),
            sources=(source,),
        ),
        manifest_sha,
    )


def _migrate(connection_factory, runtime_role: str) -> None:
    if not re.fullmatch(r"[a-z_][a-z0-9_]*", runtime_role):
        raise LinuxL2ControlPlaneError("runtime role is not a safe PostgreSQL identifier")
    root = Path(__file__).resolve().parents[2]
    with connection_factory() as connection, connection.cursor() as cursor:
        for name in MIGRATIONS:
            cursor.execute((root / "realtime" / "migrations" / "postgresql" / name).read_text(encoding="utf-8"))
        try:
            from psycopg import sql
        except ImportError as error:  # pragma: no cover - deployment dependency
            raise LinuxL2ControlPlaneError("psycopg is not installed") from error
        role = sql.Identifier(runtime_role)
        cursor.execute(sql.SQL("GRANT USAGE ON SCHEMA realtime_control TO {}").format(role))
        cursor.execute(
            sql.SQL(
                "GRANT SELECT ON ALL TABLES IN SCHEMA realtime_control TO {}"
            ).format(role)
        )
        for privileges, table in (
            ("INSERT, UPDATE, DELETE", "realtime_owner_lease"),
            ("INSERT, UPDATE", "realtime_source_session"),
            ("INSERT", "realtime_audit_event"),
        ):
            cursor.execute(
                sql.SQL("GRANT " + privileges + " ON realtime_control.{} TO {}").format(
                    sql.Identifier(table), role
                )
            )
        cursor.execute(
            sql.SQL(
                "GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA realtime_control TO {}"
            ).format(role)
        )


def _same_source(left: SourceDefinition, right: SourceDefinition) -> bool:
    return left == right


def _publish_references(
    connection_factory,
    *,
    source: SourceDefinition,
    manifest_path: Path,
    manifest_sha: str,
    approved_by: str,
) -> None:
    manifest = load_subscription_parity_manifest(manifest_path)
    profile_hash = hashlib.sha256(source.source_profile_ref.encode()).hexdigest()
    with connection_factory() as connection, connection.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO realtime_control.realtime_source_profile_ref (
                source_id, profile_ref_hash, secret_locator
            ) VALUES (%s, %s, %s)
            ON CONFLICT (source_id) DO UPDATE SET
                profile_ref_hash = EXCLUDED.profile_ref_hash,
                secret_locator = EXCLUDED.secret_locator,
                updated_at = clock_timestamp()
            """,
            ("qmt", profile_hash, "systemd-credential:qmt-token"),
        )
        cursor.execute(
            """
            INSERT INTO realtime_control.realtime_subscription_manifest (
                manifest_hash, source_id, catalog_revision, manifest, approved_by
            ) VALUES (%s, %s, %s, %s::jsonb, %s)
            ON CONFLICT (manifest_hash) DO NOTHING
            """,
            (
                manifest_sha,
                "qmt",
                source.revision,
                canonical_json_bytes(manifest).decode("utf-8"),
                approved_by,
            ),
        )
        cursor.execute(
            """
            SELECT profile_ref_hash, secret_locator
              FROM realtime_control.realtime_source_profile_ref
             WHERE source_id = 'qmt'
            """
        )
        if cursor.fetchone() != (profile_hash, "systemd-credential:qmt-token"):
            raise LinuxL2ControlPlaneError("QMT profile reference did not round-trip")
        cursor.execute(
            """
            SELECT catalog_revision
              FROM realtime_control.realtime_subscription_manifest
             WHERE manifest_hash = %s AND source_id = 'qmt'
            """,
            (manifest_sha,),
        )
        row = cursor.fetchone()
        if row is None or int(row[0]) > source.revision:
            raise LinuxL2ControlPlaneError("QMT manifest reference did not round-trip")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--expected-commit", required=True)
    parser.add_argument("--source-profile-ref", required=True)
    parser.add_argument("--sdk-release", required=True)
    parser.add_argument("--field-revision", required=True)
    parser.add_argument("--revision", type=int, required=True)
    parser.add_argument("--approval-ref", required=True)
    parser.add_argument("--approval-file", type=Path, required=True)
    parser.add_argument("--migrator-dsn-file", type=Path, required=True)
    parser.add_argument("--runtime-dsn-file", type=Path, required=True)
    parser.add_argument("--runtime-role", required=True)
    args = parser.parse_args(argv)
    try:
        snapshot, manifest_sha = build_snapshot(
            manifest_path=args.manifest,
            expected_commit=args.expected_commit,
            source_profile_ref=args.source_profile_ref,
            sdk_release=args.sdk_release,
            field_revision=args.field_revision,
            revision=args.revision,
            approval_ref=args.approval_ref,
        )
        expected_approval = (
            f"{APPROVAL_PREFIX} {args.expected_commit} {args.source_profile_ref} "
            f"{manifest_sha} {args.revision} {args.runtime_role}\n"
        )
        if (
            not args.approval_file.is_absolute()
            or not args.approval_file.is_file()
            or args.approval_file.read_text(encoding="utf-8") != expected_approval
        ):
            raise LinuxL2ControlPlaneError("exact control-plane approval is missing or stale")
        migrator_factory = psycopg_connection_factory(
            _secret_text(args.migrator_dsn_file), assume_role="owner_data_platform"
        )
        _migrate(migrator_factory, args.runtime_role)
        migrator = PostgresControlPlaneStore(migrator_factory)
        try:
            current = migrator.load_snapshot().source("qmt")
        except ControlPlaneError as error:
            if "no published sources" not in str(error):
                raise
            current = None
        desired = snapshot.source("qmt")
        if current is not None and current.revision >= desired.revision:
            if not _same_source(current, desired):
                raise LinuxL2ControlPlaneError(
                    "catalog revision is not newer or does not match the approved source"
                )
        else:
            migrator.publish_snapshot(
                snapshot,
                actor="linux-l2-production-release",
                now_utc_ns=time.time_ns(),
            )
        _publish_references(
            migrator_factory,
            source=desired,
            manifest_path=args.manifest,
            manifest_sha=manifest_sha,
            approved_by=args.approval_ref,
        )
        runtime = PostgresControlPlaneStore(
            psycopg_connection_factory(_secret_text(args.runtime_dsn_file))
        )
        if not _same_source(runtime.load_snapshot().source("qmt"), desired):
            raise LinuxL2ControlPlaneError("runtime role cannot read the approved QMT catalog")
    except (
        OSError,
        UnicodeError,
        ValueError,
        ControlPlaneError,
        LinuxL2ControlPlaneError,
    ) as error:
        print(f"LINUX_L2_CONTROL_PLANE=FAIL reason={error}")
        return 1
    except Exception as error:  # pragma: no cover - database driver boundary
        print(
            "LINUX_L2_CONTROL_PLANE=FAIL "
            f"reason=database-{type(error).__name__}"
        )
        return 1
    print(
        "LINUX_L2_CONTROL_PLANE=PASS "
        f"profile={args.source_profile_ref} revision={args.revision} visibility=internal"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
