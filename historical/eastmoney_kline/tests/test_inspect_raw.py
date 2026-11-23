from __future__ import annotations

import json

import pytest

from historical.eastmoney_kline.inspect_raw import inspect_raw_file, main


def test_inspector_reports_source_positions_types_and_samples(tmp_path) -> None:
    raw_file = tmp_path / "1m_none.json"
    raw_file.write_text(
        json.dumps(
            {
                "rc": 0,
                "rt": 17,
                "data": {
                    "code": "688449",
                    "market": 1,
                    "name": "联芸科技",
                    "klines": [
                        "2026-08-20 09:31,41.10,41.20,41.25,41.01,1234,50789.50,0.58,0.24,0.10,1.20",
                        "2026-08-20 09:32,41.20,41.18,41.22,41.15,800,32950.00,0.17,-0.05,-0.02,0.78",
                    ],
                },
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    report = inspect_raw_file(raw_file)

    assert report["row_count"] == 2
    assert report["column_count"] == 11
    assert report["root_fields"] == {"data": "object", "rc": "integer", "rt": "integer"}
    assert report["data_fields"] == {
        "code": "string",
        "market": "integer",
        "name": "string",
    }
    assert report["columns"][0] == {
        "position": 1,
        "source_field": "f51",
        "observed_types": ["datetime_text"],
        "empty_count": 0,
        "sample_values": ["2026-08-20 09:31", "2026-08-20 09:32"],
    }
    assert report["columns"][1]["observed_types"] == ["decimal_text"]
    assert report["columns"][5]["observed_types"] == ["integer_text"]


def test_inspector_rejects_wrong_kline_width(tmp_path) -> None:
    raw_file = tmp_path / "broken.json"
    raw_file.write_text(json.dumps({"data": {"klines": ["2026-08-20,1,2"]}}))

    with pytest.raises(ValueError, match="3 columns; expected 11"):
        inspect_raw_file(raw_file)


def test_cli_rejects_missing_klines_without_writing(tmp_path, capsys) -> None:
    raw_file = tmp_path / "empty.json"
    raw_file.write_text(json.dumps({"rc": 0, "data": {"klines": []}}))

    assert main([str(raw_file)]) == 2
    assert "must be a non-empty list" in capsys.readouterr().err
    assert list(tmp_path.iterdir()) == [raw_file]
