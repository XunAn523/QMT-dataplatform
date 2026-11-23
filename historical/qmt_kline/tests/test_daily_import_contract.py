from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timezone

import pytest

from historical.qmt_kline.contracts import daily_import_contract as contract

from historical.qmt_kline.contracts.daily_import_contract import (
    ADJUSTMENT_TO_QMT,
    PERIODS,
    RAW_COLUMNS,
    IngestState,
    LedgerEvent,
    PublishEvidence,
    RawAudit,
    RawRoute,
    PhysicalRowAction,
    RevisionReason,
    StoredRevision,
    VersionAction,
    canonical_source_row_bytes,
    decide_revision,
    map_qmt_row_to_raw,
    next_ledger_event,
    source_row_hash,
    validate_publish_gate,
    validate_revision_claim,
    validate_state_history,
    universe_snapshot_id,
)


@pytest.mark.parametrize("value, canonical", [
    (date(2026, 8, 31), "20260831"),
    ("2026-08-31", "20260831"),
    ("20260831", "20260831"),
    ("2024-02-29", "20240229"),
    (date(1, 1, 1), "00010101"),
])
def test_normalize_target_date_identity_legal_boundaries(value, canonical):
    assert contract.normalize_target_date_identity(value) == canonical


@pytest.mark.parametrize("value", [
    "", "2026-8-31", "2026831", "2026/08/31", "2026-02-29", "20260230",
    "2026-08-31T00:00:00", "2026-08-31 00:00:00", " 20260831", "20260831\n",
    "２０２６０８３１", "00000000", "not-a-date", None, 20260831,
    datetime(2026, 8, 31),
])
def test_normalize_target_date_identity_rejects_malformed_values(value):
    with pytest.raises(ValueError, match="target_date"):
        contract.normalize_target_date_identity(value)


def source_row(**changes: object) -> dict[str, object]:
    value: dict[str, object] = {
        "qmt_symbol": "688449.SH",
        "qmt_index": "20260828150000",
        "amount": "6256783",
        "close": "68.10",
        "high": "68.20",
        "low": "67.90",
        "open": "68.00",
        "openInterest": "0",
        "preClose": "67.80",
        "settelementPrice": "0",
        "stime": "20260828150000",
        "suspendFlag": "0",
        "time": "1787900400000",
        "volume": "919",
    }
    value.update(changes)
    return value


def audit(**changes: object) -> RawAudit:
    value = {
        "run_id": "daily-test",
        "universe_snapshot_id": "qmt-universe-v1:20260828:" + "a" * 64,
        "manifest_sha256": "b" * 64,
        "source_file": "1m_none_part_00001.parquet",
        "source_file_sha256": "c" * 64,
        "collected_at": datetime(2026, 8, 28, 8, 0, tzinfo=timezone.utc),
        "ingested_at": datetime(2026, 8, 28, 8, 5, tzinfo=timezone.utc),
        "revision": 1,
    }
    value.update(changes)
    return RawAudit(**value)


def test_qmt_row_maps_to_exact_raw_33_columns() -> None:
    row = map_qmt_row_to_raw(
        source_row(), RawRoute("1m", "none", date(2026, 8, 28)), audit()
    )

    assert tuple(row) == RAW_COLUMNS
    assert len(row) == 33
    assert row["settlement_price"] == 0
    assert "settelementPrice" not in row
    assert row["qmt_stime"] == "20260828150000"
    assert row["qmt_time_ms"] == 1787900400000
    assert row["bar_time"].isoformat() == "2026-08-28T15:00:00+08:00"
    assert row["trade_date"] == date(2026, 8, 28)
    assert row["qmt_dividend_type"] == ADJUSTMENT_TO_QMT["none"]
    assert universe_snapshot_id(date(2026, 8, 28), "a" * 64) == (
        "qmt-universe-v1:20260828:" + "a" * 64
    )


def test_1d_bar_time_is_midnight_and_text_time_must_agree() -> None:
    daily = source_row(
        qmt_index="20260828",
        stime="20260828",
        time="1787846400000",
    )
    row = map_qmt_row_to_raw(
        daily, RawRoute("1d", "qfq", date(2026, 8, 28)), audit()
    )
    assert row["bar_time"].isoformat() == "2026-08-28T00:00:00+08:00"
    assert row["qmt_dividend_type"] == "front"

    with pytest.raises(ValueError, match="00:00:00"):
        map_qmt_row_to_raw(
            {**daily, "time": "1787900400000"},
            RawRoute("1d", "qfq", date(2026, 8, 28)),
            audit(),
        )


def test_canonical_hash_fixed_vector_and_ignores_audit_fields() -> None:
    route = RawRoute("1m", "none", date(2026, 8, 28))
    first = map_qmt_row_to_raw(source_row(), route, audit())
    replay = map_qmt_row_to_raw(
        source_row(),
        route,
        audit(
            run_id="different-run",
            ingested_at=datetime(2026, 8, 29, tzinfo=timezone.utc),
            source_file="renamed.parquet",
            revision=7,
        ),
    )
    expected_canonical = (
        '["qmt_daily_source_row_v1","688449.SH","688449.SH","SH","1m",'
        '"none","none","2026-08-28","2026-08-28T15:00:00+08:00",'
        '"1787900400000","20260828150000","20260828150000",'
        '"68.0000000000000000","68.2000000000000000","67.9000000000000000",'
        '"68.1000000000000000","67.8000000000000000","919",'
        '"6256783.000000","0","0.0000000000000000","0","1","valid","1"]'
    )
    assert canonical_source_row_bytes(first).decode("utf-8") == expected_canonical
    assert source_row_hash(first) == (
        "396b74b9856bdee0564b553c061940bd15267f6ebe07924ff73c0ed3666a0d8e"
    )
    assert replay["source_row_hash"] == first["source_row_hash"]


def test_lineage_first_version_and_same_run_replay() -> None:
    hash_a, hash_b = "a" * 64, "b" * 64
    first = decide_revision([], [], hash_a)
    assert (first.revision, first.version_action, first.row_action) == (
        1,
        VersionAction.NEW_REVISION,
        PhysicalRowAction.INSERT,
    )
    assert first.reason is RevisionReason.FIRST_VERSION

    replay = decide_revision(
        [StoredRevision(1, hash_a)], [StoredRevision(1, hash_a)], hash_a
    )
    assert (replay.revision, replay.version_action, replay.row_action) == (
        1,
        VersionAction.REUSE_REVISION,
        PhysicalRowAction.SKIP,
    )
    assert replay.reason is RevisionReason.CURRENT_RUN_ROW_EXISTS


def test_failed_retry_inserts_only_audit_rows_missing_from_current_run() -> None:
    hash_a = "a" * 64
    existing = [StoredRevision(1, hash_a)]

    already_written = decide_revision(existing, existing, hash_a)
    assert already_written.row_action is PhysicalRowAction.SKIP

    missing = decide_revision(existing, [], hash_a)
    assert (missing.revision, missing.version_action, missing.row_action) == (
        1,
        VersionAction.REUSE_REVISION,
        PhysicalRowAction.INSERT,
    )


def test_different_run_reuses_revision_but_inserts_audit_row() -> None:
    hash_a = "a" * 64
    decision = decide_revision([StoredRevision(1, hash_a)], [], hash_a)
    assert (decision.revision, decision.version_action, decision.row_action) == (
        1,
        VersionAction.REUSE_REVISION,
        PhysicalRowAction.INSERT,
    )
    assert decision.reason is RevisionReason.EXISTING_VERSION_NEW_RUN_ROW


def test_different_run_changed_content_allocates_new_revision() -> None:
    hash_a, hash_b = "a" * 64, "b" * 64
    changed = decide_revision([StoredRevision(1, hash_a)], [], hash_b)
    assert (changed.revision, changed.version_action, changed.row_action) == (
        2,
        VersionAction.NEW_REVISION,
        PhysicalRowAction.INSERT,
    )
    assert changed.reason is RevisionReason.NEW_CONTENT

    with pytest.raises(ValueError, match="revision claim conflicts"):
        validate_revision_claim([StoredRevision(1, hash_a)], [], 1, hash_b)


def test_lineage_rejects_non_bijective_version_history() -> None:
    hash_a, hash_b = "a" * 64, "b" * 64
    with pytest.raises(ValueError, match="same revision"):
        decide_revision(
            [StoredRevision(1, hash_a), StoredRevision(1, hash_b)], [], "c" * 64
        )
    with pytest.raises(ValueError, match="same source_row_hash"):
        decide_revision(
            [StoredRevision(1, hash_a), StoredRevision(2, hash_a)], [], "c" * 64
        )


def test_multiple_runs_may_share_one_business_version() -> None:
    hash_a = "a" * 64
    existing = [StoredRevision(1, hash_a)] * 3
    decision = decide_revision(existing, [], hash_a)
    assert (decision.revision, decision.version_action, decision.row_action) == (
        1,
        VersionAction.REUSE_REVISION,
        PhysicalRowAction.INSERT,
    )


def test_duplicate_current_run_audit_row_is_rejected() -> None:
    hash_a = "a" * 64
    row = StoredRevision(1, hash_a)
    with pytest.raises(ValueError, match="duplicate current-run audit row"):
        decide_revision([row, row], [row, row], hash_a)


def test_state_version_and_transitions_are_strict() -> None:
    history: list[LedgerEvent] = []
    for state in (
        IngestState.RECEIVED,
        IngestState.VALIDATED,
        IngestState.LOADING,
        IngestState.LOADED,
        IngestState.PUBLISHED,
    ):
        history.append(next_ledger_event(history, state))
    assert [event.state_version for event in history] == [1, 2, 3, 4, 5]

    with pytest.raises(ValueError, match="increase by exactly 1"):
        validate_state_history(
            [
                LedgerEvent(1, IngestState.RECEIVED),
                LedgerEvent(1, IngestState.VALIDATED),
            ]
        )
    with pytest.raises(ValueError, match="increase by exactly 1"):
        validate_state_history(
            [
                LedgerEvent(1, IngestState.RECEIVED),
                LedgerEvent(0, IngestState.VALIDATED),
            ]
        )
    with pytest.raises(ValueError, match="illegal state transition"):
        next_ledger_event(
            [LedgerEvent(1, IngestState.RECEIVED)], IngestState.LOADING
        )
    with pytest.raises(ValueError, match="illegal state transition"):
        next_ledger_event(history, IngestState.FAILED)

    retry = [
        LedgerEvent(1, IngestState.RECEIVED),
        LedgerEvent(2, IngestState.FAILED),
    ]
    assert next_ledger_event(retry, IngestState.RECEIVED) == LedgerEvent(
        3, IngestState.RECEIVED
    )


def publish_evidence() -> PublishEvidence:
    routes = frozenset(
        f"{period}/{adjustment}"
        for period in PERIODS
        for adjustment in ADJUSTMENT_TO_QMT
    )
    route_rows = {route: 1 for route in routes}
    return PublishEvidence(
        state=IngestState.LOADED,
        run_id="daily-test",
        manifest_sha256="a" * 64,
        universe_snapshot_id="qmt-universe-v1:20260828:" + "b" * 64,
        universe_sha256="b" * 64,
        routes=routes,
        file_count=18,
        row_count=18,
        route_rows=route_rows,
        duplicate_business_keys=0,
    )


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"routes": frozenset({"1m/none"})}, "route inventory"),
        ({"file_count": 17}, "file count"),
        ({"row_count": 17}, "total row count"),
        ({"route_rows": {"1m/none": 1}}, "route row count"),
        ({"duplicate_business_keys": 1}, "duplicate business keys"),
        ({"manifest_sha256": "c" * 64}, "manifest_sha256"),
        ({"state": IngestState.LOADING}, "only LOADED"),
    ],
)
def test_publish_gate_rejects_partial_or_mismatched_runs(
    change: dict[str, object], message: str
) -> None:
    expected = publish_evidence()
    with pytest.raises(ValueError, match=message):
        validate_publish_gate(expected, replace(expected, **change))
