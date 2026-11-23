from __future__ import annotations

import csv
import hashlib
import json
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from historical.qmt_kline.validation.profile_fields import EXPECTED_COLUMNS, profile_run


def _write_csv(path: Path, adjustment: str) -> tuple[int, str]:
    epoch_0931 = int(datetime(2026, 8, 28, 9, 31, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    epoch_0932 = epoch_0931 + 60_000
    rows = [
        ["000001.SZ", "20260828093100", "1000.50", "10.2", "10.3", "10.0", "10.1",
         "0", "10", "0", "20260828093100", "0", str(epoch_0931), "100"],
        ["000001.SZ", "20260828093200", "0", "10.3", "10.4", "10.1", "10.2",
         "0", "10.2", "0", "20260828093200", "1", str(epoch_0932), "0"],
    ]
    if adjustment == "hfq":
        for row in rows:
            for index in (3, 4, 5, 6, 8):
                row[index] = str(float(row[index]) * 2)
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(EXPECTED_COLUMNS)
        writer.writerows(rows)
    return path.stat().st_size, hashlib.sha256(path.read_bytes()).hexdigest()


def _fixture(root: Path) -> Path:
    root.mkdir()
    route_summaries = []
    for adjustment in ("none", "qfq", "hfq"):
        name = f"1m_{adjustment}_batch_00001.csv"
        size, digest = _write_csv(root / name, adjustment)
        batch = {"file": name, "fields": EXPECTED_COLUMNS, "rows": 2, "bytes": size,
                 "sha256": digest, "period": "1m", "adjustment": adjustment}
        route_summaries.append({"period": "1m", "adjustment": adjustment, "rows": 2,
                                "bytes": size, "columns": EXPECTED_COLUMNS, "batches": [batch],
                                "nonempty_symbols": 1, "empty_symbols": [], "missing_symbols": [],
                                "final_failures": []})
    universe = {"selected_count": 1, "sha256": "universe-hash", "source": "test", "symbols": ["000001.SZ"]}
    summary = {"run_label": "daily_full_test", "task_kind": "DAILY",
               "run_status": "PROTOTYPE_RUN_COMPLETE", "target_end_date": "20260828",
               "routes": route_summaries}
    validation = {"status": "VALIDATION_PASS"}
    for name, value in (("summary.json", summary), ("universe.json", universe), ("validation.json", validation)):
        (root / name).write_text(json.dumps(value), encoding="utf-8")
    return root


def test_streaming_profile_distinguishes_source_dtype_and_semantics(tmp_path: Path):
    run = _fixture(tmp_path / "run")
    profile = profile_run(run, tmp_path / "out", distinct_limit=2)

    assert profile["input"]["file_count"] == 3
    assert profile["input"]["rows"] == 6
    assert profile["input"]["bytes"] == sum(path.stat().st_size for path in run.glob("*.csv"))
    assert profile["routes"][0]["fields"]["amount"]["source_in_memory_dtype"] == "QMT_IN_MEMORY_DTYPE_NOT_CAPTURED"
    assert profile["routes"][0]["fields"]["amount"]["max_business_decimal_places"] == 1
    assert profile["routes"][0]["fields"]["volume"]["non_integer_valued"] == 0
    assert profile["routes"][0]["time_semantics"]["epoch_ms_mismatches_qmt_index"] == 0
    assert profile["routes"][0]["duplicate_keys"]["count"] == 0
    assert profile["adjustment_comparison"]["1m"]["field_different_rows"]["close"]["none_vs_hfq"] == 2
    assert profile["adjustment_comparison"]["1m"]["field_different_rows"]["volume"]["none_vs_hfq"] == 0
    assert profile["coverage"]["WEEKLY"]["status"] == "NOT_YET_PROFILED"
    assert profile["schema"]["summary_batch_csv_three_way_consistent"] is True
    assert profile["anomalies"]["duplicate_business_keys"] == 0
    assert (tmp_path / "out" / "qmt_field_profile.json").is_file()
    assert (tmp_path / "out" / "qmt_field_profile.md").is_file()


def test_rejects_unvalidated_input(tmp_path: Path):
    run = _fixture(tmp_path / "run")
    (run / "validation.json").write_text('{"status":"VALIDATION_FAIL"}', encoding="utf-8")
    try:
        profile_run(run, tmp_path / "out")
    except ValueError as exc:
        assert "VALIDATION_PASS" in str(exc)
    else:
        raise AssertionError("unvalidated input must be rejected")
