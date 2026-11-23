from __future__ import annotations

import json
import posixpath
import shutil
from pathlib import Path

import pandas as pd
import pytest

from historical.qmt_kline.contracts.common import (ADJUSTMENTS, CONTRACT_V3, PERIODS, read_json,
                     sha256_file)
from historical.qmt_kline.contracts.daily_import_contract import QMT_SOURCE_COLUMNS
from historical.qmt_kline.delivery.delivery_v2 import (build_delivery_v3_from_frames,
                          canonical_universe_sha256)
from historical.qmt_kline.importer.linux_delivery import (ClickHouseLoader, RunLedger, accept_ack_on_windows,
                             expected_reconciliation, process_delivery,
                             validate_received)
from historical.qmt_kline.delivery.sftp_transport import SftpPublisher
from historical.qmt_kline.delivery.windows_delivery import (build_delivery_from_completed_csv,
                               validate_delivery)
from historical.qmt_kline.contracts.parquet_backend import PyArrowParquetBackend


SMOKE_RUN = Path(
    r"D:\projects\pro\data-platform\artifacts\historical\qmt_kline\runtime\source\acceptance_smoke"
    r"\completed\trade_date=20260828"
    r"\acceptance_daily_20260828_20260829T163723_55d23a908c"
)


class FakeParquetBackend:
    engine = "fake-test-double"

    def write(self, frame, path):
        frame.to_pickle(path)

    def read(self, path):
        return pd.read_pickle(path)

    def metadata(self, path):
        return {"row_groups": 1, "parquet_rows": len(self.read(path)),
                "compression": ["ZSTD"]}


class MemoryLoader(ClickHouseLoader):
    def __init__(self, bad_reconciliation=False):
        self.loaded = {}
        self.bad_reconciliation = bad_reconciliation

    def load_idempotent(self, delivery_dir, manifest):
        identity = (manifest["run_id"], sha256_file(Path(delivery_dir) / "manifest.json"))
        self.loaded.setdefault(identity, expected_reconciliation(manifest))

    def reconcile(self, run_id, manifest_sha256):
        result = dict(self.loaded[(run_id, manifest_sha256)])
        if self.bad_reconciliation:
            result["row_count"] -= 1
        return result


class FakeSftp:
    def __init__(self, root):
        self.root = Path(root)
        self.operations = []

    def local(self, remote):
        return self.root / remote.lstrip("/")

    def stat(self, remote):
        return self.local(remote).stat()

    def mkdir(self, remote):
        self.operations.append(("mkdir", remote))
        self.local(remote).mkdir(parents=True)

    def put(self, local, remote):
        self.operations.append(("put", remote))
        shutil.copyfile(local, self.local(remote))

    def open(self, remote, mode):
        return self.local(remote).open(mode)

    def rename(self, source, target):
        self.operations.append(("rename", source, target))
        self.local(target).parent.mkdir(parents=True, exist_ok=True)
        self.local(source).rename(self.local(target))


def frames():
    result = {}
    for period in PERIODS:
        for adjustment in ADJUSTMENTS:
            result[(period, adjustment)] = pd.DataFrame({
                "qmt_symbol": pd.Series(["688449.SH"], dtype="string"),
                "qmt_index": pd.Series(["20260828150000"], dtype="string"),
                "open": [1.25], "high": [1.5], "low": [1.0],
                "close": [1.4], "volume": [100], "amount": [140.0]})
    return result


def source_manifest():
    symbols = ["688449.SH"]
    return {"run_id": "acceptance_test_run", "target_trade_date": "20260828",
            "collection_completed_at": "2026-08-28T16:32:12.345",
            "universe_count": 1,
            "universe_sha256": canonical_universe_sha256(symbols),
            "acceptance_smoke": True,
            "routes": [
                {"period": period, "adjustment": adjustment,
                 "empty_symbols": [], "missing_symbols": []}
                for period in PERIODS for adjustment in ADJUSTMENTS
            ]}


def source_universe():
    symbols = ["688449.SH"]
    return {"schema_version": 1, "source": "acceptance_smoke",
            "sources": [{"name": "ACCEPTANCE_SYMBOLS", "count": 1}],
            "generated_at": "2026-08-28T08:00:00.123",
            "selected_count": 1,
            "sha256": canonical_universe_sha256(symbols),
            "symbols": symbols, "acceptance_smoke": True}


def make_delivery(tmp_path):
    return build_delivery_v3_from_frames(
        frames=frames(), source_manifest=source_manifest(),
        source_manifest_sha256="a" * 64, source_universe=source_universe(),
        delivery_root=tmp_path / "delivery", backend=FakeParquetBackend())


def test_windows_external_dataframe_delivery_contract(tmp_path):
    ready = make_delivery(tmp_path)
    manifest = read_json(ready / "manifest.json")
    result = validate_delivery(ready, backend=FakeParquetBackend())
    assert result["validation_status"] == "VALIDATION_PASS"
    assert result["delivery_version"] == CONTRACT_V3
    assert result["run_id"] == "acceptance_test_run"
    assert result["manifest_sha256"] == sha256_file(ready / "manifest.json")
    assert result["row_count"] == 18 and result["file_count"] == 18
    assert manifest["format"] == "parquet"
    assert manifest["compression"] == "zstd"
    assert manifest["qmt_direct_parquet_status"] == "UNSUPPORTED_CURRENT_ENVIRONMENT"
    assert manifest["qmt_direct_parquet_evidence"] == "ModuleNotFoundError: No module named 'pyarrow'"
    assert manifest["production_source_boundary"] == "qmt_completed_raw_batch"
    assert manifest["conversion_runtime"] == "windows_external_python"
    assert manifest["source_format_for_this_delivery"] == "qmt_completed_raw_batch"
    assert all(item["conversion_check"] == "PASS" for item in manifest["files"])
    assert {(item["period"], item["adjustment"]) for item in manifest["files"]} == {
        (period, adjustment) for period in PERIODS for adjustment in ADJUSTMENTS}


def test_existing_smoke_csv_is_read_only_adapter(tmp_path):
    if not SMOKE_RUN.is_dir():
        pytest.skip("local validated smoke artifact is unavailable")
    before = {path.name: (path.stat().st_size, sha256_file(path))
              for path in SMOKE_RUN.iterdir() if path.is_file()}
    ready = build_delivery_from_completed_csv(SMOKE_RUN, tmp_path / "delivery",
                                               backend=FakeParquetBackend())
    manifest = read_json(ready / "manifest.json")
    after = {path.name: (path.stat().st_size, sha256_file(path))
             for path in SMOKE_RUN.iterdir() if path.is_file()}
    assert before == after
    assert manifest["run_id"] == "acceptance_daily_20260828_20260829T163723_55d23a908c"
    assert manifest["totals"]["rows"] == 954
    assert manifest["totals"]["files"] == 18
    assert manifest["source_format_for_this_delivery"] == "sealed_csv_evidence"
    assert manifest["production_source_boundary"] == "qmt_completed_raw_batch"
    assert manifest["conversion_runtime"] == "windows_external_python"
    assert manifest["qmt_direct_parquet_status"] == "UNSUPPORTED_CURRENT_ENVIRONMENT"


def test_completed_source_with_empty_routes_keeps_qmt_source_schema(tmp_path):
    run_dir = tmp_path / "completed" / "empty_routes_run"
    run_dir.mkdir(parents=True)
    universe = source_universe()
    source = source_manifest()
    source["universe_file"] = "universe.json"
    for route in source["routes"]:
        route.update({"files": [], "schema": None,
                      "empty_symbols": ["688449.SH"]})
    (run_dir / "universe.json").write_text(
        json.dumps(universe), encoding="utf-8"
    )
    (run_dir / "manifest.json").write_text(
        json.dumps(source), encoding="utf-8"
    )
    manifest_sha = sha256_file(run_dir / "manifest.json")
    (run_dir / "manifest.sha256").write_text(
        manifest_sha + "\n", encoding="ascii"
    )
    (run_dir / "SUCCESS").write_text(
        json.dumps({"manifest_sha256": manifest_sha}), encoding="utf-8"
    )
    (run_dir / "validation.json").write_text(
        json.dumps({"status": "VALIDATION_PASS",
                    "metrics": {"run_id": source["run_id"]}}),
        encoding="utf-8",
    )

    ready = build_delivery_from_completed_csv(
        run_dir, tmp_path / "delivery", backend=FakeParquetBackend()
    )

    manifest = read_json(ready / "manifest.json")
    assert manifest["totals"]["rows"] == 0
    assert len(manifest["files"]) == 18
    for entry in manifest["files"]:
        assert [column["name"] for column in entry["schema"]] == list(
            QMT_SOURCE_COLUMNS
        )


def test_real_pyarrow_zstd_roundtrip_when_dependency_is_available(tmp_path):
    pytest.importorskip("pyarrow")
    ready = build_delivery_v3_from_frames(
        frames=frames(), source_manifest=source_manifest(),
        source_manifest_sha256="a" * 64, source_universe=source_universe(),
        delivery_root=tmp_path / "real-delivery", backend=PyArrowParquetBackend())
    result = validate_delivery(ready, backend=PyArrowParquetBackend())
    assert result["validation_status"] == "VALIDATION_PASS"
    assert result["row_count"] == 18


def test_real_pyarrow_iter_frames_preserves_empty_schema(tmp_path):
    pytest.importorskip("pyarrow")
    backend = PyArrowParquetBackend()
    frame = pd.DataFrame({
        "qmt_symbol": pd.Series([], dtype="string"),
        "qmt_index": pd.Series([], dtype="string"),
        "volume": pd.Series([], dtype="int64"),
    })
    path = tmp_path / "empty.parquet"
    backend.write(frame, path)

    batches = list(backend.iter_frames(path, 100))

    assert len(batches) == 1
    assert list(batches[0].columns) == list(frame.columns)
    assert batches[0].empty


def test_sftp_partial_and_manifest_last(tmp_path):
    ready = make_delivery(tmp_path)
    client = FakeSftp(tmp_path / "remote")
    remote = SftpPublisher(client, "/incoming/qmt").publish(
        ready, backend=FakeParquetBackend())
    assert remote == "/incoming/qmt/acceptance_test_run"
    assert client.local(remote).is_dir()
    assert not client.local(remote + ".partial").exists()
    put_targets = [entry[1] for entry in client.operations if entry[0] == "put"]
    assert any(target.endswith("universe.json.partial") for target in put_targets)
    assert put_targets[-1].endswith("manifest.json.partial")
    assert not list(client.local(remote).rglob("*.partial"))
    operation_count = len(client.operations)
    assert SftpPublisher(client, "/incoming/qmt").publish(
        ready, backend=FakeParquetBackend()) == remote
    assert len(client.operations) == operation_count


def test_sftp_same_run_id_different_manifest_is_rejected(tmp_path):
    first = make_delivery(tmp_path / "first")
    second = build_delivery_v3_from_frames(
        frames=frames(), source_manifest=source_manifest(),
        source_manifest_sha256="b" * 64,
        source_universe=source_universe(),
        delivery_root=tmp_path / "second" / "delivery",
        backend=FakeParquetBackend())
    client = FakeSftp(tmp_path / "remote")
    publisher = SftpPublisher(client, "/incoming/qmt")
    publisher.publish(first, backend=FakeParquetBackend())
    operation_count = len(client.operations)

    with pytest.raises(ValueError, match="conflicting manifest SHA"):
        publisher.publish(second, backend=FakeParquetBackend())

    assert len(client.operations) == operation_count


def test_linux_state_machine_publishes_then_ack_and_windows_confirms(tmp_path):
    ready = make_delivery(tmp_path)
    loader = MemoryLoader()
    ack = process_delivery(ready, tmp_path / "linux-state", tmp_path / "ack",
                           loader, backend=FakeParquetBackend())
    manifest_sha = sha256_file(ready / "manifest.json")
    ledger = RunLedger(tmp_path / "linux-state").load("acceptance_test_run")
    assert [item["status"] for item in ledger["history"]] == [
        "RECEIVED", "VALIDATED", "LOADING", "LOADED", "PUBLISHED"]
    assert [item["state_version"] for item in ledger["history"]] == [1, 2, 3, 4, 5]
    assert ledger["state_version"] == 5
    assert read_json(ack)["status"] == "PUBLISHED"
    assert read_json(ack)["manifest_sha256"] == manifest_sha
    status = accept_ack_on_windows(ack, ready, tmp_path / "windows-state")
    assert read_json(status)["status"] == "DELIVERY_CONFIRMED"
    assert read_json(status)["source_retention"] == "KEEP_NO_AUTOMATIC_DELETE"
    assert process_delivery(ready, tmp_path / "linux-state", tmp_path / "ack",
                            loader, backend=FakeParquetBackend()) == ack


def test_reconciliation_failure_never_publishes_or_acks(tmp_path):
    ready = make_delivery(tmp_path)
    with pytest.raises(ValueError, match="reconciliation mismatch"):
        process_delivery(ready, tmp_path / "linux-state", tmp_path / "ack",
                         MemoryLoader(bad_reconciliation=True),
                         backend=FakeParquetBackend())
    ledger = RunLedger(tmp_path / "linux-state").load("acceptance_test_run")
    assert ledger["status"] == "FAILED"
    assert "LOADED" not in [item["status"] for item in ledger["history"]]
    assert "PUBLISHED" not in [item["status"] for item in ledger["history"]]
    assert not (tmp_path / "ack" / "acceptance_test_run" / "ack.json").exists()


def test_published_run_can_recover_missing_ack_without_reloading(tmp_path):
    ready = make_delivery(tmp_path)
    loader = MemoryLoader()
    ack = process_delivery(ready, tmp_path / "linux-state", tmp_path / "ack",
                           loader, backend=FakeParquetBackend())
    ack.unlink()
    (ack.parent / "ack.sha256").unlink()
    recreated = process_delivery(ready, tmp_path / "linux-state", tmp_path / "ack",
                                 loader, backend=FakeParquetBackend())
    assert recreated.is_file()
    assert len(loader.loaded) == 1


def test_sha_partial_and_ack_tamper_are_rejected(tmp_path):
    ready = make_delivery(tmp_path)
    first_file = ready / read_json(ready / "manifest.json")["files"][0]["file"]
    first_file.write_bytes(first_file.read_bytes() + b"tamper")
    with pytest.raises(ValueError, match="SHA mismatch"):
        validate_received(ready, backend=FakeParquetBackend())

    second = build_delivery_v3_from_frames(frames=frames(),
        source_manifest={**source_manifest(), "run_id": "second"},
        source_manifest_sha256="b" * 64, source_universe=source_universe(),
        delivery_root=tmp_path / "delivery2",
        backend=FakeParquetBackend())
    renamed = second.with_name(second.name + ".partial")
    second.rename(renamed)
    with pytest.raises(ValueError, match="partial run"):
        validate_received(renamed, backend=FakeParquetBackend())


def test_tampered_ack_reconciliation_is_rejected(tmp_path):
    ready = make_delivery(tmp_path)
    ack = process_delivery(ready, tmp_path / "linux-state", tmp_path / "ack",
                           MemoryLoader(), backend=FakeParquetBackend())
    value = read_json(ack)
    value["reconciliation"]["row_count"] -= 1
    ack.write_text(json.dumps(value), encoding="utf-8")
    (ack.parent / "ack.sha256").write_text(sha256_file(ack) + "\n", encoding="ascii")
    with pytest.raises(ValueError, match="reconciliation mismatch"):
        accept_ack_on_windows(ack, ready, tmp_path / "windows-state")


def test_qmt_capability_probe_is_ascii_and_does_not_collect():
    path = (Path(__file__).resolve().parent.parent / "validation" /
            "qmt_parquet_capability_probe.py")
    text = path.read_bytes().decode("ascii")
    assert text.startswith("#coding:gbk")
    assert "to_parquet" in text and 'compression="zstd"' in text
    assert "range(20)" in text
    assert "get_market_data_ex" not in text
    assert "download_history_data" not in text
