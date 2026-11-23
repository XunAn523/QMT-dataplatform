from __future__ import annotations

import json
import pandas as pd
import pytest

from historical.qmt_kline.contracts.common import (
    ADJUSTMENTS,
    CONTRACT_V1,
    CONTRACT_V2,
    CONTRACT_V3,
    PERIODS,
    read_json,
    sha256_file,
)
from historical.qmt_kline.delivery.delivery_v2 import (
    _frame_route_evidence,
    _numeric_summary_matches,
    _stream_route_evidence,
    build_delivery_v3_from_frames,
    build_universe_snapshot,
    canonical_universe_bytes,
    canonical_universe_sha256,
    utc_milliseconds,
    validate_delivery_v3,
)
from historical.qmt_kline.importer.linux_delivery import validate_received
from historical.qmt_kline.delivery.windows_delivery import build_delivery_from_frames, validate_delivery


class FakeParquetBackend:
    engine = "fake-test-double"

    def write(self, frame, path):
        frame.to_pickle(path)

    def read(self, path):
        return pd.read_pickle(path)

    def metadata(self, path):
        return {"row_groups": 1, "parquet_rows": len(self.read(path)),
                "compression": ["ZSTD"]}


class StreamingFakeParquetBackend(FakeParquetBackend):
    def __init__(self, *, duplicate_first_route=False):
        self.duplicate_first_route = duplicate_first_route
        self.iter_calls = 0
        self.read_calls = 0

    def read(self, path):
        self.read_calls += 1
        raise AssertionError("streaming validator must not call backend.read")

    def metadata(self, path):
        frame = pd.read_pickle(path)
        return {"row_groups": 1, "parquet_rows": len(frame),
                "compression": ["ZSTD"]}

    def iter_frames(self, path, batch_size):
        self.iter_calls += 1
        frame = pd.read_pickle(path)
        if self.duplicate_first_route and self.iter_calls == 1:
            yield frame.iloc[[0]].copy()
            yield frame.iloc[[0]].copy()
            return
        for start in range(0, len(frame), 1):
            yield frame.iloc[start:start + 1].copy()


def frames():
    result = {}
    for period in PERIODS:
        for adjustment in ADJUSTMENTS:
            result[(period, adjustment)] = pd.DataFrame({
                "qmt_symbol": pd.Series(
                    ["688449.SH", "600000.SH"], dtype="string"
                ),
                "qmt_index": pd.Series(
                    ["20260828150000", "20260828150000"], dtype="string"
                ),
                "open": [1.25, 2.25], "high": [1.5, 2.5],
                "low": [1.0, 2.0], "close": [1.4, 2.4],
                "volume": [100, 200], "amount": [140.0, 480.0],
            })
    return result


def source_manifest():
    symbols = ["688449.SH", "600000.SH"]
    return {
        "run_id": "daily-v2-fixture",
        "target_trade_date": "20260828",
        "collection_completed_at": "2026-08-28T16:32:12.345",
        "universe_count": 2,
        "universe_sha256": canonical_universe_sha256(symbols),
        "acceptance_smoke": False,
        "routes": [
            {"period": period, "adjustment": adjustment,
             "empty_symbols": [], "missing_symbols": []}
            for period in PERIODS for adjustment in ADJUSTMENTS
        ],
    }


def source_universe():
    symbols = ["688449.SH", "600000.SH"]
    return {
        "schema_version": 1,
        "source": "sector",
        "sources": [{"name": "沪深A股", "count": 2},
                    {"name": "京市A股", "count": 0}],
        "generated_at": "2026-08-28T08:00:00.123",
        "selected_count": 2,
        "sha256": canonical_universe_sha256(symbols),
        "symbols": symbols,
        "acceptance_smoke": False,
    }


def make_v2(tmp_path):
    return build_delivery_v3_from_frames(
        frames=frames(), source_manifest=source_manifest(),
        source_manifest_sha256="a" * 64, source_universe=source_universe(),
        delivery_root=tmp_path / "delivery", backend=FakeParquetBackend())


def reseal_manifest(delivery, mutate):
    path = delivery / "manifest.json"
    value = read_json(path)
    mutate(value)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True),
                    encoding="utf-8")
    (delivery / "manifest.sha256").write_text(
        sha256_file(path) + "\n", encoding="ascii"
    )


def test_version_dispatch_v1_v2_and_unknown(tmp_path) -> None:
    v2 = make_v2(tmp_path / "v2")
    result = validate_delivery(v2, backend=FakeParquetBackend())
    assert result["delivery_version"] == CONTRACT_V3
    assert result["clickhouse_import_eligibility"] == (
        "ELIGIBLE_FOR_CLICKHOUSE_DAILY_IMPORT"
    )

    v1 = build_delivery_from_frames(
        frames=frames(), source_manifest=source_manifest(),
        source_manifest_sha256="b" * 64,
        delivery_root=tmp_path / "v1", backend=FakeParquetBackend())
    result = validate_delivery(v1, backend=FakeParquetBackend())
    assert result["delivery_version"] == CONTRACT_V1
    assert result["clickhouse_import_eligibility"] == (
        "NOT_ELIGIBLE_FOR_CLICKHOUSE_DAILY_IMPORT"
    )
    with pytest.raises(ValueError, match="not eligible"):
        validate_received(v1, backend=FakeParquetBackend())

    reseal_manifest(v1, lambda value: value.update(contract="unknown-v9"))
    with pytest.raises(ValueError, match="unsupported delivery contract version"):
        validate_delivery(v1, backend=FakeParquetBackend())


def test_delivery_v3_streaming_validation_matches_existing_contract(tmp_path) -> None:
    delivery = make_v2(tmp_path)
    expected = validate_delivery(delivery, backend=FakeParquetBackend())
    backend = StreamingFakeParquetBackend()

    actual = validate_delivery(delivery, backend=backend)

    assert actual == expected
    assert backend.iter_calls == 18
    assert backend.read_calls == 0


def test_delivery_v3_streaming_detects_duplicate_key_across_batches(tmp_path) -> None:
    delivery = make_v2(tmp_path)
    backend = StreamingFakeParquetBackend(duplicate_first_route=True)

    with pytest.raises(ValueError, match="duplicate business key"):
        validate_delivery(delivery, backend=backend)
    assert backend.read_calls == 0


def test_backfill_delivery_accepts_complete_period_subset_but_daily_refuses(tmp_path) -> None:
    selected = {route: frame for route, frame in frames().items() if route[0] == '1m'}
    source = source_manifest()
    source['routes'] = [route for route in source['routes'] if route['period'] == '1m']
    delivery = build_delivery_v3_from_frames(
        frames=selected, source_manifest=source, source_manifest_sha256='c' * 64,
        source_universe={**source_universe(), 'source': 'backfill',
                         'sources': [{'name': 'BACKFILL_SYMBOLS', 'count': 2}]},
        delivery_root=tmp_path / 'backfill', backend=FakeParquetBackend(),
        task_kind='BACKFILL')
    assert validate_delivery_v3(
        delivery, backend=FakeParquetBackend(), expected_task_kind='BACKFILL')['route_count'] == 3
    with pytest.raises(ValueError, match='exactly 18'):
        build_delivery_v3_from_frames(
            frames=selected, source_manifest=source, source_manifest_sha256='d' * 64,
            source_universe=source_universe(), delivery_root=tmp_path / 'daily',
            backend=FakeParquetBackend(), task_kind='DAILY')


def test_backfill_preserves_duplicate_rows_and_seals_current_row_count(tmp_path) -> None:
    selected = {route: frame for route, frame in frames().items() if route[0] == "1m"}
    for route, frame in selected.items():
        duplicate = frame.iloc[[0]].copy()
        duplicate.loc[:, "close"] = 9.99
        selected[route] = pd.concat([frame, duplicate], ignore_index=True)
    source = source_manifest()
    source["routes"] = [
        route for route in source["routes"] if route["period"] == "1m"
    ]
    delivery = build_delivery_v3_from_frames(
        frames=selected,
        source_manifest=source,
        source_manifest_sha256="e" * 64,
        source_universe={
            **source_universe(),
            "source": "backfill",
            "sources": [{"name": "BACKFILL_SYMBOLS", "count": 2}],
        },
        delivery_root=tmp_path / "backfill-duplicates",
        backend=FakeParquetBackend(),
        task_kind="BACKFILL",
    )

    validation = validate_delivery_v3(
        delivery, backend=FakeParquetBackend(), expected_task_kind="BACKFILL"
    )
    manifest = read_json(delivery / "manifest.json")
    assert validation["row_count"] == 9
    assert validation["current_row_count"] == 6
    assert validation["duplicate_business_keys"] == 3
    assert manifest["duplicate_business_keys"] == 3
    assert manifest["current_row_count"] == 6
    assert all(entry["row_count"] == 3 for entry in manifest["files"])
    assert all(entry["current_row_count"] == 2 for entry in manifest["files"])
    assert all(len(FakeParquetBackend().read(delivery / entry["file"])) == 3
               for entry in manifest["files"])


def test_streaming_numeric_and_range_evidence_matches_full_frame(tmp_path) -> None:
    count = 100_001
    values = pd.Series(range(count), dtype="float64") * 0.1
    frame = pd.DataFrame({
        "qmt_symbol": pd.Series(["688449.SH"] * count, dtype="string"),
        "qmt_index": pd.Series(
            ["20260828{:06d}".format(index) for index in range(count)],
            dtype="string",
        ),
        "open": values,
        "high": values + 1,
        "low": values - 1,
        "close": values + 0.5,
        "volume": pd.Series(range(count), dtype="int64"),
        "amount": values * 100,
    })

    class Backend:
        def iter_frames(self, _path, batch_size):
            for start in range(0, len(frame), batch_size):
                yield frame.iloc[start:start + batch_size].copy()

    assert _stream_route_evidence(
        Backend(), tmp_path / "unused.parquet", "fixture.parquet"
    ) == _frame_route_evidence(frame, "fixture.parquet")


def test_numeric_summary_accepts_bounded_runtime_ulp_but_rejects_change() -> None:
    sealed = {
        "close": {"non_null": 10, "sum": 37960910.8,
                  "min": 0.77, "max": 2456.0}
    }
    one_ulp = {
        "close": {**sealed["close"], "sum": 37960910.800000004}
    }
    six_ulp = {
        "close": {**sealed["close"], "sum": 37960910.80000004}
    }
    changed = {
        "close": {**sealed["close"], "sum": 37960910.81}
    }

    assert _numeric_summary_matches(one_ulp, sealed)
    assert _numeric_summary_matches(six_ulp, sealed)
    assert not _numeric_summary_matches(changed, sealed)


def test_delivery_rejects_material_numeric_summary_change(tmp_path) -> None:
    delivery = make_v2(tmp_path)

    def change_summary(manifest):
        summary = manifest["files"][0]["numeric_summary"]["close"]
        summary["sum"] += 0.01

    reseal_manifest(delivery, change_summary)
    with pytest.raises(ValueError, match="numeric summary mismatch"):
        validate_delivery(delivery, backend=FakeParquetBackend())


def test_universe_canonical_hash_and_snapshot_fixed_vector() -> None:
    first = ["688449.SH", "600000.SH"]
    second = ["600000.SH", "688449.SH"]
    expected_hash = "7dcc16f55ef8e62bb9ec3d58152166f0803d5823bc6a9804a8f77d3a37f426e5"
    assert canonical_universe_bytes(first) == b"600000.SH\n688449.SH\n"
    assert canonical_universe_sha256(first) == expected_hash
    assert canonical_universe_sha256(second) == expected_hash

    compact = json.loads('{"symbols":["688449.SH","600000.SH"]}')
    pretty = json.loads(json.dumps({"symbols": second}, indent=4))
    assert canonical_universe_sha256(compact["symbols"]) == (
        canonical_universe_sha256(pretty["symbols"])
    )
    snapshot = build_universe_snapshot(source_universe(), "20260828")
    assert snapshot["universe_snapshot_id"] == (
        "qmt-universe-v1:20260828:" + expected_hash
    )


def test_collection_completed_at_cross_timezone_and_milliseconds() -> None:
    expected = "2026-08-28T08:32:12.345Z"
    assert utc_milliseconds(
        "2026-08-28T16:32:12.345", "collection_completed_at"
    ) == expected
    assert utc_milliseconds(
        "2026-08-28T16:32:12.345+08:00", "collection_completed_at"
    ) == expected
    with pytest.raises(ValueError, match="millisecond precision"):
        utc_milliseconds(
            "2026-08-28T16:32:12.345678", "collection_completed_at"
        )


def test_builder_rejects_universe_not_bound_to_source_manifest(tmp_path) -> None:
    manifest = {**source_manifest(), "universe_sha256": "f" * 64}
    with pytest.raises(ValueError, match="source manifest and universe SHA mismatch"):
        build_delivery_v3_from_frames(
            frames=frames(), source_manifest=manifest,
            source_manifest_sha256="a" * 64,
            source_universe=source_universe(),
            delivery_root=tmp_path / "delivery", backend=FakeParquetBackend())


def test_route_coverage_is_sealed_and_empty_is_not_missing(tmp_path) -> None:
    symbols = ["600000.SH", "688449.SH", "920000.BJ"]
    manifest = {
        **source_manifest(),
        "universe_count": 3,
        "universe_sha256": canonical_universe_sha256(symbols),
        "routes": [
            {"period": period, "adjustment": adjustment,
             "empty_symbols": ["920000.BJ"], "missing_symbols": []}
            for period in PERIODS for adjustment in ADJUSTMENTS
        ],
    }
    universe = {
        **source_universe(), "selected_count": 3,
        "sha256": canonical_universe_sha256(symbols), "symbols": symbols,
        "sources": [{"name": "沪深A股", "count": 2},
                    {"name": "京市A股", "count": 1}],
    }
    delivery = build_delivery_v3_from_frames(
        frames=frames(), source_manifest=manifest,
        source_manifest_sha256="a" * 64, source_universe=universe,
        delivery_root=tmp_path / "delivery", backend=FakeParquetBackend(),
    )
    result = validate_delivery(delivery, backend=FakeParquetBackend())
    assert result["coverage"]["nonempty_symbol_count"] == 2
    assert result["coverage"]["empty_symbol_count"] == 1
    assert result["coverage"]["missing_symbol_count"] == 0
    sealed = read_json(delivery / "manifest.json")
    assert len(sealed["coverage"]["routes"]) == 18

    before = sha256_file(delivery / "manifest.json")
    sealed["coverage"]["routes"][0]["empty_symbols"] = []
    (delivery / "manifest.json").write_text(
        json.dumps(sealed, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8"
    )
    assert sha256_file(delivery / "manifest.json") != before
    with pytest.raises(ValueError, match="manifest SHA mismatch"):
        validate_delivery(delivery, backend=FakeParquetBackend())


def test_missing_coverage_is_sealed_and_old_v2_is_not_import_eligible(tmp_path) -> None:
    delivery = make_v2(tmp_path / "old")
    def make_legacy_v2(value):
        value.pop("coverage")
        value.update(schema_version=2, contract=CONTRACT_V2,
                     delivery_schema_version=CONTRACT_V2)

    reseal_manifest(delivery, make_legacy_v2)
    legacy = validate_delivery(delivery, backend=FakeParquetBackend())
    assert legacy["clickhouse_import_eligibility"] == (
        "NOT_ELIGIBLE_FOR_CLICKHOUSE_DAILY_IMPORT"
    )
    with pytest.raises(ValueError, match="not eligible"):
        validate_received(delivery, backend=FakeParquetBackend())

    manifest = source_manifest()
    manifest["routes"][0]["missing_symbols"] = ["600000.SH"]
    changed = frames()
    first = (PERIODS[0], ADJUSTMENTS[0])
    changed[first] = changed[first][changed[first]["qmt_symbol"] != "600000.SH"]
    missing = build_delivery_v3_from_frames(
        frames=changed, source_manifest=manifest,
        source_manifest_sha256="a" * 64, source_universe=source_universe(),
        delivery_root=tmp_path / "missing", backend=FakeParquetBackend(),
    )
    result = validate_delivery(missing, backend=FakeParquetBackend())
    assert result["coverage"]["missing_symbol_count"] == 1
    assert result["clickhouse_import_eligibility"] == (
        "ELIGIBLE_FOR_CLICKHOUSE_DAILY_IMPORT")


def test_universe_source_contract_is_strict(tmp_path) -> None:
    bad = {**source_universe(), "source": "manual"}
    with pytest.raises(ValueError, match="source mode"):
        build_delivery_v3_from_frames(
            frames=frames(), source_manifest=source_manifest(),
            source_manifest_sha256="a" * 64, source_universe=bad,
            delivery_root=tmp_path / "delivery", backend=FakeParquetBackend(),
        )


@pytest.mark.parametrize(
    ("mutation", "message"),
    [
        (lambda value: value.update(universe_snapshot_id="wrong"),
         "snapshot ID mismatch"),
        (lambda value: value.update(universe_sha256="f" * 64),
         "manifest universe SHA mismatch"),
    ],
)
def test_manifest_universe_reference_mismatch_fails(
    tmp_path, mutation, message
) -> None:
    delivery = make_v2(tmp_path)
    reseal_manifest(delivery, mutation)
    with pytest.raises(ValueError, match=message):
        validate_delivery(delivery, backend=FakeParquetBackend())


def test_universe_content_hash_mismatch_fails(tmp_path) -> None:
    delivery = make_v2(tmp_path)
    path = delivery / "universe.json"
    value = read_json(path)
    value["universe_sha256"] = "f" * 64
    path.write_text(json.dumps(value), encoding="utf-8")
    with pytest.raises(ValueError, match="universe SHA mismatch"):
        validate_delivery(delivery, backend=FakeParquetBackend())


def test_manifest_self_hash_mismatch_fails(tmp_path) -> None:
    delivery = make_v2(tmp_path)
    (delivery / "manifest.sha256").write_text("f" * 64 + "\n", encoding="ascii")
    with pytest.raises(ValueError, match="manifest SHA mismatch"):
        validate_delivery(delivery, backend=FakeParquetBackend())


@pytest.mark.parametrize(
    ("mutation", "message"),
    [
        (lambda value: value["files"].pop(), "exactly 18"),
        (lambda value: value["files"][-1].update(
            period=value["files"][0]["period"],
            adjustment=value["files"][0]["adjustment"]), "duplicate route"),
        (lambda value: value["files"][-1].update(period="1w"), "route set"),
        (lambda value: value["files"][-1].update(
            file=value["files"][0]["file"]), "multiple routes"),
    ],
)
def test_route_inventory_rejects_missing_duplicate_and_unknown(
    tmp_path, mutation, message
) -> None:
    delivery = make_v2(tmp_path)
    reseal_manifest(delivery, mutation)
    with pytest.raises(ValueError, match=message):
        validate_delivery(delivery, backend=FakeParquetBackend())


@pytest.mark.parametrize(
    ("field", "replacement", "message"),
    [
        ("sha256", "f" * 64, "file SHA mismatch"),
        ("row_count", 99, "row count mismatch"),
        ("bytes", 99, "byte count mismatch"),
    ],
)
def test_file_metadata_mismatch_fails(
    tmp_path, field, replacement, message
) -> None:
    delivery = make_v2(tmp_path)
    reseal_manifest(
        delivery, lambda value: value["files"][0].update({field: replacement})
    )
    with pytest.raises(ValueError, match=message):
        validate_delivery(delivery, backend=FakeParquetBackend())


def test_missing_route_file_and_missing_universe_are_not_sealed(tmp_path) -> None:
    delivery = make_v2(tmp_path / "file")
    first = read_json(delivery / "manifest.json")["files"][0]["file"]
    (delivery / first).unlink()
    with pytest.raises(ValueError, match="file inventory mismatch"):
        validate_delivery(delivery, backend=FakeParquetBackend())

    delivery = make_v2(tmp_path / "universe")
    (delivery / "universe.json").unlink()
    with pytest.raises(ValueError, match="universe.json is missing"):
        validate_delivery(delivery, backend=FakeParquetBackend())


@pytest.mark.parametrize("unsafe", ["../escape", r"C:\data\file.parquet", "/tmp/file.parquet"])
def test_route_paths_must_be_plain_delivery_relative_names(
    tmp_path, unsafe
) -> None:
    delivery = make_v2(tmp_path)
    reseal_manifest(
        delivery, lambda value: value["files"][0].update(file=unsafe)
    )
    with pytest.raises(ValueError, match="delivery-relative"):
        validate_delivery(delivery, backend=FakeParquetBackend())
