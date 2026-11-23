from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from historical.qmt_kline.importer.clickhouse_daily_adapter import (
    ClickHouseConfig,
    ClickHouseDailyAdapter,
    ClickHouseTransportError,
    DeliveryFileChanged,
    ExpectedSignatureSpool,
    FakeClickHouseTransport,
    HttpxClickHouseTransport,
    ReconcileError,
    RunIdentityConflict,
    SingleWriterBusy,
    SingleWriterGuard,
    StableDeliveryInput,
    UniverseSnapshotConflict,
    serialize_json_each_row,
)
from historical.qmt_kline.contracts.common import read_json
from historical.qmt_kline.delivery.delivery_v2 import build_delivery_v3_from_frames
from historical.qmt_kline.contracts.parquet_backend import PyArrowParquetBackend
from .test_delivery_v2 import (
    FakeParquetBackend,
    frames,
    reseal_manifest,
    source_manifest,
    source_universe,
)


NOW = datetime(2026, 8, 31, 1, 2, 3, 456000, tzinfo=timezone.utc)


class HttpJsonLedgerFake(FakeClickHouseTransport):
    """Round-trip ledger through the real JSONEachRow parser, without network."""

    def query_rows(self, sql, params):
        rows = super().query_rows(sql, params)
        if "/* qmt:ledger */" not in sql:
            return rows
        response = SimpleNamespace(
            status_code=200, text=serialize_json_each_row(rows).decode("utf-8")
        )
        client = SimpleNamespace(post=lambda *_args, **_kwargs: response)
        transport = HttpxClickHouseTransport(ClickHouseConfig(), client=client)
        return transport.query_rows(sql, params)


def adapter(tmp_path, transport=None, batch_rows=2):
    transport = transport or FakeClickHouseTransport()
    config = ClickHouseConfig(
        insert_batch_rows=batch_rows,
        single_writer_lock_path=tmp_path / "qmt-daily.lock",
    )
    return ClickHouseDailyAdapter(
        config, transport, backend=FakeParquetBackend(), clock=lambda: NOW
    ), transport


def stable_entry(path):
    from historical.qmt_kline.contracts.common import sha256_file

    return {
        "file": path.name,
        "bytes": path.stat().st_size,
        "sha256": sha256_file(path),
    }


def test_stable_delivery_input_reads_and_rechecks_same_handle(tmp_path):
    path = tmp_path / "route.parquet"
    path.write_bytes(b"sealed-route")

    with StableDeliveryInput(tmp_path, stable_entry(path)) as handle:
        assert handle.read() == b"sealed-route"


def test_stable_delivery_input_rejects_content_changed_before_open(tmp_path):
    path = tmp_path / "route.parquet"
    path.write_bytes(b"sealed-route")
    entry = stable_entry(path)
    path.write_bytes(b"change-route")

    with pytest.raises(DeliveryFileChanged, match="SHA changed before consumption"):
        with StableDeliveryInput(tmp_path, entry):
            pass


def test_stable_delivery_input_rejects_in_place_change_during_read(tmp_path):
    path = tmp_path / "route.parquet"
    path.write_bytes(b"sealed-route")
    entry = stable_entry(path)

    with pytest.raises(DeliveryFileChanged, match="SHA changed during consumption"):
        with StableDeliveryInput(tmp_path, entry) as handle:
            assert handle.read() == b"sealed-route"
            with path.open("r+b") as writer:
                writer.write(b"change-route")


def test_stable_delivery_input_rejects_path_identity_change(tmp_path):
    path = tmp_path / "route.parquet"
    path.write_bytes(b"sealed-route")
    stable = StableDeliveryInput(tmp_path, stable_entry(path))

    with pytest.raises(DeliveryFileChanged, match="identity changed during consumption"):
        with stable as handle:
            assert handle.read() == b"sealed-route"
            current = stable._path_stat()
            stable._path_stat = lambda: SimpleNamespace(
                st_mode=current.st_mode,
                st_dev=current.st_dev,
                st_ino=current.st_ino + 1,
                st_size=current.st_size,
            )


def test_stable_delivery_input_rejects_symbolic_link(tmp_path):
    target = tmp_path / "target.parquet"
    link = tmp_path / "route.parquet"
    target.write_bytes(b"sealed-route")
    try:
        link.symlink_to(target)
    except OSError:
        pytest.skip("symbolic links are unavailable for this test account")

    with pytest.raises((DeliveryFileChanged, OSError)):
        with StableDeliveryInput(tmp_path, stable_entry(target) | {"file": link.name}):
            pass


def test_raw_history_query_batches_large_symbol_sets(tmp_path):
    service, transport = adapter(tmp_path, batch_rows=10_000)
    symbol_batches = []

    def query_rows(sql, params):
        assert "/* qmt:raw-read */" in sql
        symbol_batches.append(list(params["symbols"]))
        return []

    transport.query_rows = query_rows
    symbols = ["{:06d}.SZ".format(index) for index in range(1, 1202)]

    assert service._read_raw("1d", date(2026, 8, 31), "none", symbols) == []
    assert [len(batch) for batch in symbol_batches] == [500, 500, 201]
    assert [symbol for batch in symbol_batches for symbol in batch] == symbols


def build_run(
    tmp_path, run_id, *, mutate=None, manifest_mutate=None, backend=None, backfill=False
):
    values = frames()
    for (period, _adjustment), frame in values.items():
        daily = period == "1d"
        labels = ["20260828", "20260828"] if daily else list(frame["qmt_index"])
        frame["qmt_index"] = labels
        frame["stime"] = labels
        frame["time"] = [1787846400000 if daily else 1787900400000] * 2
        frame["preClose"] = [1.2, 2.2]
        frame["openInterest"] = [0, 0]
        frame["settelementPrice"] = [0, 0]
        frame["suspendFlag"] = [0, 0]
    if mutate:
        mutate(values)
    manifest = {**source_manifest(), "run_id": run_id}
    if manifest_mutate:
        manifest_mutate(manifest)
    universe = source_universe()
    if backfill:
        universe.update(source="backfill", sources=[{"name":"BACKFILL_SYMBOLS", "count":2}])
    return build_delivery_v3_from_frames(
        frames=values,
        source_manifest=manifest,
        source_manifest_sha256="a" * 64,
        source_universe=universe,
        task_kind="BACKFILL" if backfill else "DAILY",
        delivery_root=tmp_path / run_id,
        backend=backend or FakeParquetBackend(),
    )


def test_happy_path_publishes_18_routes_and_is_same_run_idempotent(tmp_path):
    delivery = build_run(tmp_path, "daily-v2-fixture")
    service, fake = adapter(tmp_path)

    result = service.execute(delivery)
    assert result.state == "PUBLISHED" and result.ack_eligible
    assert [row["state"] for row in fake.ledger_rows(result.run_id)] == [
        "RECEIVED", "VALIDATED", "LOADING", "LOADED", "PUBLISHED"
    ]
    ledger = fake.ledger_rows(result.run_id)
    assert ledger[0]["validation_result"] == "NOT_RUN"
    assert (ledger[0]["nonempty_symbol_count"], ledger[0]["empty_symbol_count"],
            ledger[0]["missing_symbol_count"]) == (0, 0, 0)
    assert '"coverage_counts_status":"NOT_VALIDATED"' in ledger[0]["validation_details"]
    assert all(row["validation_result"] == "PASS" for row in ledger[1:])
    assert all(row["nonempty_symbol_count"] == 2 for row in ledger[1:])
    assert all(row["empty_symbol_count"] == row["missing_symbol_count"] == 0
               for row in ledger[1:])
    assert len(fake.raw_for_run(result.run_id)) == 36
    assert len(fake.universe_rows) == 2
    assert all(call["settings"] == {"async_insert": 0, "wait_for_async_insert": 1}
               for call in fake.insert_calls)

    replay = service.execute(delivery)
    assert replay.ack_eligible
    assert len(fake.raw_for_run(result.run_id)) == 36
    assert len(fake.ledger_rows(result.run_id)) == 5


def test_missing_symbol_evidence_imports_actual_rows_and_preserves_universe(tmp_path):
    missing_symbol = "600000.SH"

    def remove_missing(values):
        for frame in values.values():
            frame.drop(frame[frame["qmt_symbol"] == missing_symbol].index,
                       inplace=True)

    def record_missing(manifest):
        for route in manifest["routes"]:
            route["missing_symbols"] = [missing_symbol]

    delivery = build_run(
        tmp_path, "missing-symbol-run", mutate=remove_missing,
        manifest_mutate=record_missing)
    service, fake = adapter(tmp_path)
    result = service.execute(delivery)
    assert result.state == "PUBLISHED"
    assert len(fake.raw_for_run(result.run_id)) == 18
    assert {row["symbol"] for row in fake.raw_for_run(result.run_id)} == {"688449.SH"}
    assert {row["symbol"] for row in fake.universe_rows} == {
        "600000.SH", "688449.SH"}
    assert fake.ledger_rows(result.run_id)[-1]["missing_symbol_count"] == 1


def test_failed_partial_batch_retry_skips_written_rows_and_completes(tmp_path):
    delivery = build_run(tmp_path, "daily-v2-fixture")
    fake = FakeClickHouseTransport(fail_insert_number=8)
    service, _ = adapter(tmp_path, fake, batch_rows=1)

    with pytest.raises(Exception, match="injected insert failure"):
        service.execute(delivery)
    run_id = read_json(delivery / "manifest.json")["run_id"]
    assert fake.ledger_rows(run_id)[-1]["state"] == "FAILED"
    assert fake.ledger_rows(run_id)[-1]["validation_result"] == "PASS"
    assert '"failure_stage":"LOADING"' in fake.ledger_rows(run_id)[-1]["validation_details"]
    assert not any(row["state"] in {"LOADED", "PUBLISHED"}
                   for row in fake.ledger_rows(run_id))
    written = len(fake.raw_for_run(run_id))
    assert 0 < written < 36

    fake.fail_insert_number = None
    result = service.execute(delivery)
    assert result.state == "PUBLISHED"
    assert len(fake.raw_for_run(run_id)) == 36
    assert len(fake.raw_for_run(run_id)) > written
    assert [row["state"] for row in fake.ledger_rows(run_id)][-6:] == [
        "FAILED", "RECEIVED", "VALIDATED", "LOADING", "LOADED", "PUBLISHED"
    ]
    assert fake.ledger_rows(run_id)[-5]["validation_result"] == "NOT_RUN"
    assert fake.ledger_rows(run_id)[-4]["validation_result"] == "PASS"


def test_validation_failure_records_not_run_then_fail(tmp_path):
    delivery = build_run(tmp_path, "invalid-coverage")
    reseal_manifest(
        delivery,
        lambda value: value["coverage"]["routes"][0].update(
            expected_symbol_count=999
        ),
    )
    service, fake = adapter(tmp_path)
    with pytest.raises(ValueError, match="coverage count"):
        service.execute(delivery)
    ledger = fake.ledger_rows("invalid-coverage")
    assert [row["state"] for row in ledger] == ["RECEIVED", "FAILED"]
    assert [row["validation_result"] for row in ledger] == ["NOT_RUN", "FAIL"]
    assert '"failure_stage":"VALIDATION"' in ledger[-1]["validation_details"]
    assert all(row["nonempty_symbol_count"] == 0 for row in ledger)


def test_cross_run_same_content_reuses_revision_and_inserts_audit_rows(tmp_path):
    first = build_run(tmp_path, "run-A")
    second = build_run(tmp_path, "run-B")
    service, fake = adapter(tmp_path)
    service.execute(first)
    service.execute(second)

    a = fake.raw_for_run("run-A")
    b = fake.raw_for_run("run-B")
    assert len(a) == len(b) == 36
    a_versions = {(row["symbol"], row["period"], row["adjustment"],
                   row["bar_time"], row["revision"], row["source_row_hash"])
                  for row in a}
    b_versions = {(row["symbol"], row["period"], row["adjustment"],
                   row["bar_time"], row["revision"], row["source_row_hash"])
                  for row in b}
    assert a_versions == b_versions
    assert {row["revision"] for row in b} == {1}
    assert len(fake.universe_rows) == 2
    assert {row["source_sector"] for row in fake.universe_rows} == {"沪深A股"}
    assert {row["exchange"] for row in fake.universe_rows} == {"SH"}
    assert {row["is_active"] for row in fake.universe_rows} == {1}


def test_cross_run_changed_content_allocates_revision_two(tmp_path):
    first = build_run(tmp_path, "run-A")

    def change(values):
        values[("1m", "none")].loc[0, "close"] = 9.99

    changed = build_run(tmp_path, "run-C", mutate=change)
    service, fake = adapter(tmp_path)
    service.execute(first)
    service.execute(changed)
    rows = [row for row in fake.raw_for_run("run-C")
            if row["period"] == "1m" and row["adjustment"] == "none"
            and row["symbol"] == "688449.SH"]
    assert len(rows) == 1 and rows[0]["revision"] == 2


def test_corrupt_revision_history_and_universe_conflict_fail(tmp_path):
    delivery = build_run(tmp_path, "daily-v2-fixture")
    service, fake = adapter(tmp_path)
    service.execute(delivery)
    corrupt = dict(fake.raw_rows[0])
    corrupt["source_row_hash"] = "f" * 64
    fake.raw_rows.append(corrupt)
    another = build_run(tmp_path, "corrupt-run")
    with pytest.raises(ValueError, match="same revision"):
        service.execute(another)

    other_fake = FakeClickHouseTransport()
    other_service, _ = adapter(tmp_path / "other", other_fake)
    universe = read_json(delivery / "universe.json")
    other_fake.universe_rows.append({
        "universe_snapshot_id": universe["universe_snapshot_id"],
        "effective_date": universe["effective_date"],
        "generated_at": universe["generated_at"],
        "source_sector": "conflict",
        "symbol": "000001.SZ",
        "exchange": "SZ",
        "universe_sha256": universe["universe_sha256"],
        "is_active": 1,
    })
    with pytest.raises(UniverseSnapshotConflict):
        other_service.execute(delivery)


@pytest.mark.parametrize("mutator", [
    lambda rows: rows[:-1],
    lambda rows: rows + [dict(rows[0])],
    lambda rows: [{**row, "manifest_sha256": "f" * 64} if index == 0 else row
                  for index, row in enumerate(rows)],
    lambda rows: [{**row, "source_file_sha256": "e" * 64} if index == 0 else row
                  for index, row in enumerate(rows)],
    lambda rows: [{**row, "revision": 99} if index == 0 else row
                  for index, row in enumerate(rows)],
])
def test_reconcile_mismatch_never_loads_or_publishes(tmp_path, mutator):
    delivery = build_run(tmp_path, "daily-v2-fixture")
    fake = FakeClickHouseTransport(reconcile_mutator=mutator)
    service, _ = adapter(tmp_path, fake)
    with pytest.raises(ReconcileError):
        service.execute(delivery)
    run_id = read_json(delivery / "manifest.json")["run_id"]
    states = [row["state"] for row in fake.ledger_rows(run_id)]
    assert states[-1] == "FAILED"
    assert "LOADED" not in states and "PUBLISHED" not in states


def test_dry_run_is_read_only_and_reports_route_decisions(tmp_path):
    delivery = build_run(tmp_path, "daily-v2-fixture")
    service, fake = adapter(tmp_path)
    plan = service.dry_run(delivery)
    assert len(plan["routes"]) == 18
    assert sum(item["input_rows"] for item in plan["routes"]) == 36
    assert sum(item["insert_rows"] for item in plan["routes"]) == 36
    assert plan["universe_action"] == "INSERT"
    assert plan["planned_state_transitions"] == [
        "RECEIVED", "VALIDATED", "LOADING", "LOADED", "PUBLISHED"
    ]
    assert not fake.raw_rows and not fake.universe_rows and not fake.ledger


def test_preflight_classifies_runs_without_writing(tmp_path):
    delivery = build_run(tmp_path, "preflight-run")
    service, fake = adapter(tmp_path)

    plan = service.preflight(delivery)
    assert plan["run_classification"] == "NEW_RUN"
    assert plan["ledger_latest_state"] is None
    assert plan["current_state_version"] == 0
    assert plan["universe_action"] == "INSERT"
    assert len(plan["routes"]) == 18
    assert sum(item["insert_rows"] for item in plan["routes"]) == 36
    assert not fake.raw_rows and not fake.universe_rows and not fake.ledger

    service.execute(delivery)
    replay = service.preflight(delivery)
    assert replay["run_classification"] == "ALREADY_PUBLISHED"
    assert replay["ledger_latest_state"] == "PUBLISHED"
    assert replay["current_state_version"] == 5
    assert len(fake.ledger_rows("preflight-run")) == 5


def test_preflight_classifies_failed_retry_without_writing(tmp_path):
    delivery = build_run(tmp_path, "preflight-failed")
    fake = FakeClickHouseTransport(fail_insert_number=8)
    service, _ = adapter(tmp_path, fake, batch_rows=1)
    with pytest.raises(Exception, match="injected insert failure"):
        service.execute(delivery)
    before = len(fake.ledger_rows("preflight-failed"))

    plan = service.preflight(delivery)
    assert plan["run_classification"] == "FAILED_RETRY"
    assert plan["ledger_latest_state"] == "FAILED"
    assert len(fake.ledger_rows("preflight-failed")) == before


def test_execute_progress_is_structured_and_contains_no_rows(tmp_path):
    delivery = build_run(tmp_path, "progress-run")
    events = []
    fake = FakeClickHouseTransport()
    config = ClickHouseConfig(
        insert_batch_rows=2,
        single_writer_lock_path=tmp_path / "progress.lock",
    )
    service = ClickHouseDailyAdapter(
        config, fake, backend=FakeParquetBackend(), clock=lambda: NOW,
        progress=events.append,
    )
    service.execute(delivery)
    assert [item["state"] for item in events if item["event"] == "STATE"] == [
        "RECEIVED", "VALIDATED", "LOADING", "LOADED", "PUBLISHED"
    ]
    routes = [item for item in events if item["event"] == "ROUTE_PROGRESS"]
    assert len(routes) == 18
    assert routes[-1]["current_route"] == routes[-1]["route_count"] == 18
    assert all("route_input_rows" in item and "batch" in item for item in routes)
    assert all(item["stage"] == "EXECUTE" for item in routes)
    assert routes[-1]["overall_progress_percent"] == 100.0
    assert routes[-1]["estimated_remaining_seconds"] == 0.0
    assert all("rows" not in item and "password" not in item for item in events)
    assert [item["event"] for item in events if item["event"].startswith(
        "RECONCILE_"
    )] == ["RECONCILE_START", "RECONCILE_COMPLETE"]
    assert all("rows_per_second" in item and "processed_rows" in item
               for item in routes)
    inserts = [item for item in events if item["event"] == "INSERT_BATCH_COMPLETE"]
    assert len(inserts) == 18
    assert all(item["batch_rows"] == 2 and item["duration_seconds"] >= 0
               for item in inserts)


def test_preflight_and_audit_emit_route_progress(tmp_path):
    delivery = build_run(tmp_path, "read-progress-run")
    events = []
    service, _ = adapter(tmp_path)
    service.progress = events.append

    service.preflight(delivery)
    preflight = [item for item in events if item["event"] == "ROUTE_PROGRESS"]
    assert len(preflight) == 18
    assert {item["stage"] for item in preflight} == {"PREFLIGHT"}
    assert preflight[-1]["overall_progress_percent"] == 100.0

    events.clear()
    service.execute(delivery)
    events.clear()
    service.audit(delivery)
    audit = [item for item in events if item["event"] == "ROUTE_PROGRESS"]
    assert len(audit) == 18
    assert {item["stage"] for item in audit} == {"AUDIT"}
    assert [item["event"] for item in events if item["event"].startswith(
        "AUDIT_RECONCILE_"
    )] == ["AUDIT_RECONCILE_START", "AUDIT_RECONCILE_COMPLETE"]


def test_incremental_path_plans_and_reconciles_exactly_once(tmp_path):
    delivery = build_run(tmp_path, "incremental-run")
    service, _ = adapter(tmp_path)
    load_calls = 0
    plan_calls = 0
    reconcile_calls = 0
    original_load = service._load_delivery
    original_plan = service._plan_routes
    original_reconcile = service._reconcile

    def load_once(path):
        nonlocal load_calls
        load_calls += 1
        return original_load(path)

    def plan_once(*args, **kwargs):
        nonlocal plan_calls
        plan_calls += 1
        return original_plan(*args, **kwargs)

    def reconcile_once(*args, **kwargs):
        nonlocal reconcile_calls
        reconcile_calls += 1
        return original_reconcile(*args, **kwargs)

    sealed = original_load(delivery)
    service._load_delivery = load_once
    service._plan_routes = plan_once
    service._reconcile = reconcile_once
    preflight, sealed = service.safety_preflight(
        delivery, validated_delivery=sealed
    )
    assert preflight["planning_mode"] == "SAFETY_ONLY"
    assert "routes" not in preflight and "raw_plan_totals" not in preflight
    assert plan_calls == 0 and load_calls == 0

    result = service.execute(
        delivery,
        require_new_run=True,
        approved_manifest_sha256=read_json_sha(delivery),
        validated_delivery=sealed,
    )
    assert result.state == "PUBLISHED"
    assert plan_calls == reconcile_calls == 1
    assert load_calls == 0

    report = service.lightweight_audit(
        delivery, result.reconciliation, validated_delivery=sealed
    )
    assert report["audit_profile"] == "INCREMENTAL_LIGHTWEIGHT"
    assert report["ack_state"] == "ACK_READY"
    assert plan_calls == reconcile_calls == 1
    assert load_calls == 0


def test_lightweight_audit_rejects_invalid_persisted_reconcile(tmp_path):
    delivery = build_run(tmp_path, "incremental-evidence")
    service, _ = adapter(tmp_path)
    preflight, sealed = service.safety_preflight(delivery)
    assert preflight["run_classification"] == "NEW_RUN"
    result = service.execute(
        delivery,
        require_new_run=True,
        approved_manifest_sha256=read_json_sha(delivery),
        validated_delivery=sealed,
    )
    invalid = {
        **result.reconciliation,
        "exact_signature_diff": {"expected_only": 1, "actual_only": 0},
    }
    with pytest.raises(ReconcileError, match="exact reconcile evidence"):
        service.lightweight_audit(
            delivery, invalid, validated_delivery=sealed
        )


def test_execute_rechecks_prevalidated_metadata_under_writer_lock(tmp_path):
    delivery = build_run(tmp_path, "incremental-metadata-change")
    service, fake = adapter(tmp_path)
    preflight, sealed = service.safety_preflight(delivery)
    assert preflight["run_classification"] == "NEW_RUN"
    manifest_path = delivery / "manifest.json"
    original = manifest_path.read_bytes()
    manifest_path.write_bytes(original + b" ")

    with pytest.raises(DeliveryFileChanged, match="sealed metadata changed"):
        service.execute(
            delivery,
            require_new_run=True,
            approved_manifest_sha256=read_json_sha(delivery),
            validated_delivery=sealed,
        )
    assert not fake.ledger and not fake.raw_rows


def test_route_planner_uses_record_batches_and_spools_bounded_signatures(tmp_path):
    class StreamingBackend(FakeParquetBackend):
        def __init__(self):
            self.read_calls = 0
            self.iter_calls = 0

        def read(self, path):
            self.read_calls += 1
            return super().read(path)

        def iter_records(self, path, batch_size):
            self.iter_calls += 1
            assert hasattr(path, "read") and hasattr(path, "seek")
            frame = FakeParquetBackend.read(self, path)
            records = frame.to_dict("records")
            for start in range(0, len(records), batch_size):
                yield records[start:start + batch_size]

    delivery = build_run(tmp_path, "streaming-plan")
    backend = StreamingBackend()
    config = ClickHouseConfig(
        insert_batch_rows=1,
        single_writer_lock_path=tmp_path / "streaming.lock",
    )
    service = ClickHouseDailyAdapter(
        config, FakeClickHouseTransport(), backend=backend, clock=lambda: NOW
    )
    validation, manifest, _ = service._load_delivery(delivery)
    backend.read_calls = 0
    spool = ExpectedSignatureSpool(tmp_path)
    try:
        routes = service._plan_routes(
            delivery, manifest, validation, write=False, signature_spool=spool
        )
        spool.finish()
        assert len(routes) == 18
        assert spool.row_count == 36
        assert sum(1 for line in spool.path.read_text(encoding="utf-8").splitlines()
                   if line) == 36
    finally:
        spool.cleanup()
    assert backend.iter_calls == 18
    assert backend.read_calls == 0


def test_real_pyarrow_record_batches_preserve_adapter_mapping(tmp_path):
    pytest.importorskip("pyarrow")
    backend = PyArrowParquetBackend()
    delivery = build_run(tmp_path, "real-pyarrow-plan", backend=backend)
    fake = FakeClickHouseTransport()
    service = ClickHouseDailyAdapter(
        ClickHouseConfig(
            insert_batch_rows=1,
            single_writer_lock_path=tmp_path / "real-pyarrow.lock",
        ),
        fake,
        backend=backend,
        clock=lambda: NOW,
    )

    result = service.execute(delivery)
    assert result.state == "PUBLISHED"
    assert len(fake.raw_for_run("real-pyarrow-plan")) == 36


def test_orphan_raw_is_conflict_and_first_real_never_writes(tmp_path):
    delivery = build_run(tmp_path, "orphan-run")
    service, fake = adapter(tmp_path)
    service.execute(delivery)
    fake.ledger.clear()
    count_before = fake.insert_count
    assert service.preflight(delivery)["run_classification"] == "CONFLICT"
    with pytest.raises(Exception, match="NEW_RUN under writer lock"):
        service.execute(delivery, require_new_run=True,
                        approved_manifest_sha256=read_json_sha(delivery))
    assert fake.insert_count == count_before


def read_json_sha(delivery):
    return (delivery / "manifest.sha256").read_text(encoding="ascii").strip()


def test_first_real_rechecks_identity_and_state_under_lock(tmp_path):
    delivery = build_run(tmp_path, "first-real")
    service, fake = adapter(tmp_path)
    assert service.preflight(delivery)["run_classification"] == "NEW_RUN"
    with pytest.raises(Exception, match="approved manifest SHA"):
        service.execute(delivery, require_new_run=True, approved_manifest_sha256="f" * 64)
    assert fake.insert_count == 0
    service.execute(delivery, require_new_run=True,
                    approved_manifest_sha256=read_json_sha(delivery))
    before = fake.insert_count
    with pytest.raises(Exception, match="NEW_RUN under writer lock"):
        service.execute(delivery, require_new_run=True,
                        approved_manifest_sha256=read_json_sha(delivery))
    assert fake.insert_count == before


def test_published_audit_is_read_only_and_detects_raw_ledger_universe_tampering(tmp_path):
    delivery = build_run(tmp_path, "audit-run")
    service, fake = adapter(tmp_path)
    service.execute(delivery)
    before = fake.insert_count
    report = service.audit(delivery)
    assert report["ack_state"] == "ACK_READY"
    assert report["reconciliation"]["row_count"] == 36
    assert len(report["ledger"]) == 5
    assert fake.insert_count == before
    fake.ledger["audit-run"][-1]["nonempty_symbol_count"] = 0
    with pytest.raises(ReconcileError, match="coverage"):
        service.audit(delivery)
    fake.ledger["audit-run"][-1]["nonempty_symbol_count"] = 2
    fake.universe_rows[0]["source_sector"] = "wrong"
    with pytest.raises(UniverseSnapshotConflict, match="member mapping"):
        service.audit(delivery)
    fake.universe_rows[0]["source_sector"] = "沪深A股"
    fake.raw_rows.pop()
    with pytest.raises(ReconcileError):
        service.audit(delivery)
    assert fake.insert_count == before


@pytest.mark.parametrize("ledger_date", [date(2026, 8, 31), "2026-08-31", "20260831"])
@pytest.mark.parametrize("manifest_date", ["20260831", "2026-08-31", date(2026, 8, 31)])
def test_target_date_identity_accepts_python_and_http_json_dates(
    tmp_path, ledger_date, manifest_date
):
    from historical.qmt_kline.delivery.delivery_v2 import EXPECTED_ROUTE_NAMES

    service, _ = adapter(tmp_path)
    manifest = {
        "target_trade_date": manifest_date, "universe_snapshot_id": "snapshot",
        "schema_version": 3,
    }
    validation = {"manifest_sha256": "a" * 64}
    row = {
        "target_date": ledger_date, "task_kind": "DAILY", "frequency": "DAILY",
        "manifest_sha256": "a" * 64, "universe_snapshot_id": "snapshot",
        "schema_version": 3, "expected_routes": list(EXPECTED_ROUTE_NAMES),
    }
    service._validate_identity([row], manifest, validation)
    row["target_date"] = "2026-08-30"
    with pytest.raises(RunIdentityConflict, match="target_date"):
        service._validate_identity([row], manifest, validation)
    for invalid in ("2026-02-30", "2026/08/31", "2026-08-31T00:00:00"):
        row["target_date"] = invalid
        with pytest.raises(ValueError, match="target_date"):
            service._validate_identity([row], manifest, validation)
    manifest["target_trade_date"] = row["target_date"] = "not-a-date"
    with pytest.raises(ValueError, match="target_date"):
        service._validate_identity([row], manifest, validation)


def test_http_json_ledger_published_audit_and_preflight(tmp_path):
    delivery = build_run(tmp_path, "http-published")
    fake = HttpJsonLedgerFake()
    service, _ = adapter(tmp_path, fake)
    service.execute(delivery)
    history = service._ledger_rows("http-published")
    assert [row["state"] for row in history] == [
        "RECEIVED", "VALIDATED", "LOADING", "LOADED", "PUBLISHED"
    ]
    assert all(row["target_date"] == "2026-08-28" for row in history)
    before = fake.insert_count
    assert service.audit(delivery)["status"] == "PASS"
    assert service.preflight(delivery)["run_classification"] == "ALREADY_PUBLISHED"
    assert fake.insert_count == before


def test_http_json_ledger_failed_retry_preflight(tmp_path):
    delivery = build_run(tmp_path, "http-failed")
    fake = HttpJsonLedgerFake(fail_insert_number=8)
    service, _ = adapter(tmp_path, fake, batch_rows=1)
    with pytest.raises(Exception, match="injected insert failure"):
        service.execute(delivery)
    history = service._ledger_rows("http-failed")
    assert history[-1]["state"] == "FAILED"
    assert all(row["target_date"] == "2026-08-28" for row in history)
    before = fake.insert_count
    result = service.preflight(delivery)
    assert result["run_classification"] == "FAILED_RETRY"
    assert result["current_state_version"] == history[-1]["state_version"]
    assert fake.insert_count == before


def test_json_each_row_preserves_decimal_datetime_and_untrusted_text():
    malicious = "'; DROP TABLE qmt_history_dev.qmt_kline_1m_raw; --"
    payload = serialize_json_each_row([{
        "price": Decimal("12345.1234567890123456"),
        "amount": Decimal("999999999999.999999"),
        "when": NOW,
        "source_file": malicious,
    }])
    assert b'"12345.1234567890123456"' in payload
    assert b'"999999999999.999999"' in payload
    assert b'"2026-08-31 01:02:03.456"' in payload
    assert malicious.encode() in payload

    shanghai = datetime.fromisoformat("2026-08-28T15:00:00+08:00")
    assert b'"bar_time":"2026-08-28 15:00:00"' in serialize_json_each_row(
        [{"bar_time": shanghai}]
    )


def test_single_writer_guard_competes_and_releases(tmp_path):
    path = tmp_path / "writer.lock"
    first = SingleWriterGuard(path)
    second = SingleWriterGuard(path)
    with first:
        with pytest.raises(SingleWriterBusy):
            second.__enter__()
    with second:
        assert path.exists()


def test_run_identity_is_immutable(tmp_path):
    delivery = build_run(tmp_path, "identity-run")
    service, fake = adapter(tmp_path)
    service.execute(delivery)
    fake.ledger["identity-run"][0]["manifest_sha256"] = "f" * 64
    with pytest.raises(Exception, match="sealed run identity mismatch"):
        service.execute(delivery)


def test_http_transport_uses_parameters_explicit_columns_and_sync_settings():
    class Response:
        status_code = 200
        text = '{"value":1,"price":123456.1234567890123456}\n'

    class Client:
        def __init__(self):
            self.calls = []

        def post(self, url, **kwargs):
            self.calls.append((url, kwargs))
            return Response()

    client = Client()
    transport = HttpxClickHouseTransport(ClickHouseConfig(), client=client)
    malicious = "'; DROP TABLE x; --"
    rows = transport.query_rows(
        "SELECT value WHERE run_id={run_id:String} FORMAT JSONEachRow",
        {"run_id": malicious},
    )
    assert rows == [{"value": 1, "price": Decimal("123456.1234567890123456")}]
    assert malicious not in client.calls[0][1]["params"]["query"]
    assert client.calls[0][1]["params"]["param_run_id"] == malicious

    transport.insert_rows(
        "qmt_history_dev.qmt_kline_1m_raw",
        ("source_file", "amount"),
        ({"source_file": malicious, "amount": Decimal("1.000001")},),
        settings={"async_insert": 0, "wait_for_async_insert": 1},
    )
    params = client.calls[1][1]["params"]
    assert params["query"].startswith(
        "INSERT INTO qmt_history_dev.qmt_kline_1m_raw (source_file, amount)"
    )
    assert params["async_insert"] == "0" and params["wait_for_async_insert"] == "1"
    assert malicious.encode() in client.calls[1][1]["content"]


def test_http_transport_encodes_array_string_parameters_for_clickhouse():
    class Response:
        status_code = 200
        text = ""

    class Client:
        def __init__(self):
            self.calls = []

        def post(self, url, **kwargs):
            self.calls.append((url, kwargs))
            return Response()

    client = Client()
    transport = HttpxClickHouseTransport(ClickHouseConfig(), client=client)
    transport.query_rows(
        "SELECT name WHERE name IN {tables:Array(String)} FORMAT JSONEachRow",
        {"tables": ["plain", "qmt_'\\table"]},
    )

    assert client.calls[0][1]["params"]["param_tables"] == (
        "['plain','qmt_\\'\\\\table']"
    )


def test_http_exact_reconcile_streams_external_table_file(tmp_path):
    class Response:
        status_code = 200
        text = '{"expected_only":0,"actual_only":0}\n'

    class Client:
        def __init__(self):
            self.calls = []

        def post(self, url, **kwargs):
            uploaded = kwargs["files"]["expected_signatures"][1].read()
            kwargs["uploaded"] = uploaded
            self.calls.append((url, kwargs))
            return Response()

    expected = tmp_path / "expected.jsonl"
    expected.write_text('{"symbol":"688449.SH"}\n', encoding="utf-8")
    client = Client()
    transport = HttpxClickHouseTransport(ClickHouseConfig(), client=client)

    assert transport.exact_signature_diff(
        ("qmt_history_dev.qmt_kline_1m_raw",), "sealed-run", expected
    ) == {"expected_only": 0, "actual_only": 0}
    call = client.calls[0][1]
    assert "EXCEPT ALL" in call["data"]["query"]
    assert call["data"]["param_run_id"] == "sealed-run"
    assert call["data"]["expected_signatures_format"] == "JSONEachRow"
    assert call["uploaded"] == expected.read_bytes()


def test_http_current_reconcile_scopes_actual_rows_by_trade_date(tmp_path):
    class Response:
        status_code = 200
        text = '{"expected_only":0,"actual_only":0}\n'

    class Client:
        def __init__(self):
            self.calls = []

        def post(self, url, **kwargs):
            self.calls.append((url, kwargs))
            return Response()

    expected = tmp_path / "expected.jsonl"
    expected.write_text('{"symbol":"688449.SH"}\n', encoding="utf-8")
    client = Client()
    transport = HttpxClickHouseTransport(ClickHouseConfig(), client=client)

    assert transport.current_signature_diff(
        ("qmt_history_dev.qmt_kline_1m_raw",), "2026-08-31", expected
    ) == {"expected_only": 0, "actual_only": 0}
    call = client.calls[0][1]
    assert "trade_date = {target_date:Date}" in call["data"]["query"]
    assert " IN (SELECT symbol" not in call["data"]["query"]
    assert call["data"]["param_target_date"] == "2026-08-31"
    assert "param_run_id" not in call["data"]


def test_http_current_reconcile_falls_back_to_trade_date_stream(tmp_path):
    signature = {
        "symbol": "688449.SH", "period": "1d", "adjustment": "none",
        "bar_time": "2026-08-31 00:00:00", "revision": 1,
        "source_row_hash": "a" * 64, "source_file": "1d_none.parquet",
        "source_file_sha256": "b" * 64, "manifest_sha256": "c" * 64,
        "universe_snapshot_id": "snapshot",
    }

    class ExternalFailure:
        status_code = 400
        text = "external table unsupported"

    class SignatureStream:
        status_code = 200

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def iter_lines(self):
            yield serialize_json_each_row([signature]).decode("utf-8").strip()

    class Client:
        def __init__(self):
            self.stream_call = None

        def post(self, *_args, **_kwargs):
            return ExternalFailure()

        def stream(self, method, url, **kwargs):
            self.stream_call = (method, url, kwargs)
            return SignatureStream()

    expected = tmp_path / "expected.jsonl"
    expected.write_bytes(serialize_json_each_row([signature]))
    client = Client()
    transport = HttpxClickHouseTransport(ClickHouseConfig(), client=client)

    assert transport.current_signature_diff(
        ("qmt_history_dev.qmt_kline_1d_raw",), "2026-08-31", expected
    ) == {"expected_only": 0, "actual_only": 0}
    params = client.stream_call[2]["params"]
    assert "trade_date = {target_date:Date}" in params["query"]
    assert "{{target_date:Date}}" not in params["query"]
    assert params["param_target_date"] == "2026-08-31"
    assert "param_run_id" not in params


def test_http_exact_reconcile_falls_back_to_sorted_signature_stream(tmp_path):
    signature = {
        "symbol": "688449.SH", "period": "1d", "adjustment": "none",
        "bar_time": "2026-08-28 00:00:00", "revision": 1,
        "source_row_hash": "a" * 64, "source_file": "1d_none.parquet",
        "source_file_sha256": "b" * 64, "manifest_sha256": "c" * 64,
        "universe_snapshot_id": "snapshot",
    }

    class ExternalFailure:
        status_code = 400
        text = "external table unsupported"

    class SignatureStream:
        status_code = 200

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def iter_lines(self):
            yield serialize_json_each_row([signature]).decode("utf-8").strip()

    class Client:
        def post(self, *_args, **_kwargs):
            return ExternalFailure()

        def stream(self, *_args, **_kwargs):
            return SignatureStream()

    expected = tmp_path / "expected.jsonl"
    expected.write_bytes(serialize_json_each_row([signature]))
    transport = HttpxClickHouseTransport(ClickHouseConfig(), client=Client())

    assert transport.exact_signature_diff(
        ("qmt_history_dev.qmt_kline_1d_raw",), "sealed-run", expected
    ) == {"expected_only": 0, "actual_only": 0}

    expected.write_bytes(serialize_json_each_row([signature, signature]))
    assert transport.exact_signature_diff(
        ("qmt_history_dev.qmt_kline_1d_raw",), "sealed-run", expected
    ) == {"expected_only": 1, "actual_only": 0}


def test_external_reconcile_transport_failure_does_not_start_second_query(tmp_path):
    class Client:
        stream_called = False

        def post(self, *_args, **_kwargs):
            raise OSError("response outcome unknown")

        def stream(self, *_args, **_kwargs):
            self.stream_called = True
            raise AssertionError("fallback must not start after ambiguous transport failure")

    expected = tmp_path / "expected.jsonl"
    expected.write_text("", encoding="utf-8")
    client = Client()
    transport = HttpxClickHouseTransport(ClickHouseConfig(), client=client)

    with pytest.raises(ClickHouseTransportError, match="outcome unknown"):
        transport.exact_signature_diff(
            ("qmt_history_dev.qmt_kline_1d_raw",), "sealed-run", expected
        )
    assert not client.stream_called
