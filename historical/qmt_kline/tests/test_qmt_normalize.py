from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone

from historical.eastmoney_kline.domain.kline_schema import ADJUSTMENTS, PERIODS
from historical.qmt_kline.validation.normalize import normalize_probe_directory


CSV_HEADER = (
    "qmt_index,amount,close,high,low,open,openInterest,preClose,"
    "settelementPrice,stime,suspendFlag,time,volume\n"
)
CSV_ROW = (
    "20260821150000,6256783,68.10,68.20,67.90,68.00,0,67.80,0,"
    "20260821150000,0,1787295600000,919\n"
)


def test_probe_directory_normalizes_all_24_routes(tmp_path) -> None:
    combinations = []
    payload = (CSV_HEADER + CSV_ROW).encode("utf-8")
    for period, _table_period in PERIODS:
        for adjustment in ADJUSTMENTS:
            file_period = "1mo" if period == "1M" else period
            file_name = f"688449_SH_{file_period}_{adjustment}.csv"
            (tmp_path / file_name).write_bytes(payload)
            combinations.append(
                {
                    "period": period,
                    "adjustment": adjustment,
                    "status": "ok",
                    "file": file_name,
                    "row_count": 1,
                    "sha256": hashlib.sha256(payload).hexdigest(),
                }
            )

    manifest = {
        "source": "qmt_builtin",
        "symbol": "688449.SH",
        "start": "20260821",
        "end": "20260821",
        "combinations": combinations,
    }
    (tmp_path / "manifest.json").write_text(
        json.dumps(manifest), encoding="utf-8"
    )

    batches = normalize_probe_directory(
        tmp_path,
        fetched_at=datetime(2026, 8, 21, 10, 30, tzinfo=timezone.utc),
        ingested_at=datetime(2026, 8, 21, 10, 40, tzinfo=timezone.utc),
        is_final=True,
    )

    assert len(batches) == 24
    assert sum(map(len, batches.values())) == 24
    minute = batches["m1_eastmoney.stock_kline_1m_none"][0]
    assert minute["symbol"] == "688449.SH"
    assert minute["provider_bar_time"] == "20260821150000"
    assert minute["volume_unit"] == "lot"
    assert minute["amount_unit"] == "CNY"
    assert minute["volume"] == 919
    assert minute["amount"] == 6256783
