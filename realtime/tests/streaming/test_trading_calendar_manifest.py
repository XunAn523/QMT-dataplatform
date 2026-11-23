from __future__ import annotations

import hashlib
import json
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from jsonschema import Draft202012Validator

from realtime.streaming import (
    FeedKind,
    L2Update,
    PriceLevel,
    RawInput,
    SourceCapability,
    SourceCatalog,
    TRADING_CALENDAR_MANIFEST_VERSION,
    TradingCalendarError,
    china_a_share_calendar,
    load_trading_calendar_manifest,
)
from realtime.runtime import QmtPipelineError, QmtRuntimePaths, build_qmt_production_runtime
from realtime.ws_gateway import PublicWsSecurityPolicy


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PRODUCTION_CALENDAR_SHA256 = (
    "7e64d5d48ddc51bc8a9e1197409364547f204ec5aa77ec27fac459b05f196da5"
)


def canonical_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def manifest() -> tuple[dict[str, object], str]:
    body: dict[str, object] = {
        "version": TRADING_CALENDAR_MANIFEST_VERSION,
        "market_key": "CN_A",
        "timezone_name": "Asia/Shanghai",
        "revision": "cn-a-approved-2026-09",
        "valid_from": "2026-09-01",
        "valid_through": "2026-09-30",
        "sessions": [
            {"name": "continuous_am", "start": "09:30", "end": "11:30"},
            {"name": "continuous_pm", "start": "13:00", "end": "15:00"},
        ],
        "closed_dates": ["2026-09-14"],
        "approval_ref": "calendar-approval-2026-09",
    }
    checksum = hashlib.sha256(canonical_bytes(body)).hexdigest()
    return {**body, "manifest_sha256": checksum}, checksum


def write_manifest(path: Path, document: dict[str, object]) -> None:
    path.write_text(
        json.dumps(document, ensure_ascii=False, sort_keys=True), encoding="utf-8"
    )


def shanghai_ns(day: int, hour: int, minute: int, *, month: int = 9) -> int:
    value = datetime(2026, month, day, hour, minute, tzinfo=ZoneInfo("Asia/Shanghai"))
    return int(value.timestamp()) * 1_000_000_000


def test_manifest_schema_and_pinned_loader_produce_production_calendar(
    tmp_path: Path,
) -> None:
    document, checksum = manifest()
    schema = json.loads(
        (
            REPOSITORY_ROOT
            / "contracts"
            / "realtime"
            / "trading_calendar_manifest.v1.schema.json"
        ).read_text(encoding="utf-8")
    )
    Draft202012Validator.check_schema(schema)
    Draft202012Validator(schema).validate(document)
    path = tmp_path / "calendar.json"
    write_manifest(path, document)

    calendar = load_trading_calendar_manifest(
        path,
        expected_market_key="CN_A",
        expected_manifest_sha256=checksum,
    )
    assert calendar.approved_for_production
    assert calendar.approval_ref == "calendar-approval-2026-09"
    assert calendar.bucket(event_time_ns=shanghai_ns(11, 9, 45), period_seconds=60)
    assert calendar.bucket(event_time_ns=shanghai_ns(14, 9, 45), period_seconds=60) is None
    with pytest.raises(TradingCalendarError, match="outside approved calendar coverage"):
        calendar.bucket(
            event_time_ns=shanghai_ns(31, 9, 45, month=8), period_seconds=60
        )


def test_manifest_tamper_or_unpinned_hash_fails_closed(tmp_path: Path) -> None:
    document, checksum = manifest()
    path = tmp_path / "calendar.json"
    tampered = dict(document)
    tampered["revision"] = "unapproved-change"
    write_manifest(path, tampered)
    with pytest.raises(TradingCalendarError, match="SHA-256"):
        load_trading_calendar_manifest(
            path,
            expected_market_key="CN_A",
            expected_manifest_sha256=checksum,
        )

    write_manifest(path, document)
    with pytest.raises(TradingCalendarError, match="SHA-256"):
        load_trading_calendar_manifest(
            path,
            expected_market_key="CN_A",
            expected_manifest_sha256="f" * 64,
        )


def test_manifest_rejects_overlapping_sessions_and_out_of_coverage_closure(
    tmp_path: Path,
) -> None:
    document, _ = manifest()
    body = {key: value for key, value in document.items() if key != "manifest_sha256"}
    body["sessions"] = [
        {"name": "one", "start": "09:30", "end": "11:30"},
        {"name": "two", "start": "11:00", "end": "12:00"},
    ]
    checksum = hashlib.sha256(canonical_bytes(body)).hexdigest()
    path = tmp_path / "calendar.json"
    write_manifest(path, {**body, "manifest_sha256": checksum})
    with pytest.raises(TradingCalendarError, match="overlap"):
        load_trading_calendar_manifest(
            path,
            expected_market_key="CN_A",
            expected_manifest_sha256=checksum,
        )

    body["sessions"] = [
        {"name": "continuous_am", "start": "09:30", "end": "11:30"}
    ]
    body["closed_dates"] = ["2026-10-01"]
    checksum = hashlib.sha256(canonical_bytes(body)).hexdigest()
    write_manifest(path, {**body, "manifest_sha256": checksum})
    with pytest.raises(TradingCalendarError, match="outside calendar coverage"):
        load_trading_calendar_manifest(
            path,
            expected_market_key="CN_A",
            expected_manifest_sha256=checksum,
        )


def test_production_runtime_rejects_development_calendar_before_sdk_owner(
    tmp_path: Path,
) -> None:
    catalog = SourceCatalog(
        (SourceCapability("qmt", True, frozenset({FeedKind.L2_QUOTE}), 10),)
    )
    paths = QmtRuntimePaths(
        raw_wal=tmp_path / "wal",
        l2_checkpoints=tmp_path / "l2",
        bar_checkpoints=tmp_path / "bars",
        derived_offset=tmp_path / "derived-offset",
    )
    with pytest.raises(QmtPipelineError, match="approved trading calendar"):
        build_qmt_production_runtime(
            catalog=catalog,
            paths=paths,
            sdk_client=object(),  # type: ignore[arg-type]
            security_policy=PublicWsSecurityPolicy(
                bearer_token="fixture", tls_terminated=True
            ),
            trading_calendar=china_a_share_calendar(),
            owner_guard_passed=True,
        )
    assert not paths.raw_wal.exists()


def test_production_runtime_publishes_before_async_persistence(tmp_path: Path) -> None:
    class Client:
        source_id = "qmt"

    calendar = load_trading_calendar_manifest(
        REPOSITORY_ROOT / "deploy" / "realtime" / "calendar" / "cn_a_2026.json",
        expected_market_key="CN_A",
        expected_manifest_sha256=PRODUCTION_CALENDAR_SHA256,
    )
    runtime_paths = QmtRuntimePaths(
        raw_wal=tmp_path / "wal",
        l2_checkpoints=tmp_path / "l2",
        bar_checkpoints=tmp_path / "bars",
        derived_offset=tmp_path / "derived-offset",
    )
    runtime = build_qmt_production_runtime(
        catalog=SourceCatalog(
            (SourceCapability("qmt", True, frozenset({FeedKind.L2_QUOTE}), 10),)
        ),
        paths=runtime_paths,
        sdk_client=Client(),  # type: ignore[arg-type]
        security_policy=PublicWsSecurityPolicy(
            bearer_token="fixture", tls_terminated=True
        ),
        trading_calendar=calendar,
        owner_guard_passed=True,
        lane_capacity=8,
    )
    event_time = shanghai_ns(11, 9, 31)
    raw = RawInput(
        source_id="qmt",
        source_session_id="session-1",
        source_generation=1,
        source_sequence=1,
        feed_sequence=1,
        feed_kind=FeedKind.L2_QUOTE,
        symbol="600000.SH",
        exchange="SSE",
        received_at_utc_ns=event_time,
        payload_encoding="qmt-json-lossless",
        raw_payload=b'{"snapshot":1}',
        source_sdk_release="real-sdk",
        source_field_schema_revision="qmt-callback-envelope-v1",
        l2_update=L2Update(
            operation="snapshot",
            event_time_ns=event_time,
            bids=(PriceLevel(10.0, 1),),
            asks=(PriceLevel(10.1, 1),),
        ),
    )
    try:
        stored = runtime.service.publish_raw(raw)
        runtime.derived_offset_store.advance(stored)
        assert stored.journal_sequence == 1
        assert runtime.derived_offset_store.offset.journal_sequence == 1
        assert runtime.persistence.raw.flush(timeout_seconds=2)
        assert runtime.persistence.l2.flush(timeout_seconds=2)
        assert runtime.persistence.derived.flush(timeout_seconds=2)
        assert runtime.persistence.raw.snapshot().durable_sequence == 1
        assert runtime.persistence.derived.snapshot().durable_sequence == 1
        assert list(runtime_paths.raw_wal.rglob("*.wal.jsonl"))
        assert list(runtime_paths.l2_checkpoints.rglob("checkpoint.json"))
    finally:
        runtime.persistence.close()


def test_repository_2026_calendar_is_pinned_and_covers_official_closures() -> None:
    calendar = load_trading_calendar_manifest(
        REPOSITORY_ROOT / "deploy" / "realtime" / "calendar" / "cn_a_2026.json",
        expected_market_key="CN_A",
        expected_manifest_sha256=PRODUCTION_CALENDAR_SHA256,
    )
    assert calendar.approved_for_production
    closed_and_reopen = (
        ((2, 1), (5, 1)),
        ((23, 2), (24, 2)),
        ((6, 4), (7, 4)),
        ((5, 5), (6, 5)),
        ((19, 6), (22, 6)),
        ((25, 9), (28, 9)),
        ((7, 10), (8, 10)),
    )
    for (closed_day, closed_month), (open_day, open_month) in closed_and_reopen:
        assert (
            calendar.bucket(
                event_time_ns=shanghai_ns(
                    closed_day, 9, 45, month=closed_month
                ),
                period_seconds=60,
            )
            is None
        )
        assert calendar.bucket(
            event_time_ns=shanghai_ns(open_day, 9, 45, month=open_month),
            period_seconds=60,
        )
