from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from historical.eastmoney_kline.domain.kline_write_contract import validate_write_row
from historical.eastmoney_kline.normalize import normalize_archived_response


def _evidence():
    payload = json.dumps(
        {
            "rc": 0,
            "data": {
                "code": "688449",
                "market": 1,
                "preKPrice": 68.2,
                "klines": [
                    "2026-08-20 15:00,68.00,68.20,68.30,67.90,100,681000.00,0.59,0.30,0.20,0.01",
                    "2026-08-21 09:31,67.89,68.64,69.08,67.50,2686,18403345.00,2.32,0.65,0.44,0.09",
                    "2026-08-21 14:58,68.18,68.18,68.18,68.18,0,0.00,0.00,0.00,0.00,0.00",
                ],
            },
        },
        separators=(",", ":"),
    ).encode()
    manifest = {
        "source": "eastmoney",
        "symbol": "688449.SH",
        "secid": "1.688449",
        "trade_date": "2026-08-21",
        "period": "1m",
        "adjustment": "none",
        "fetched_at": "2026-08-21T07:41:53.447301+00:00",
        "response_sha256": hashlib.sha256(payload).hexdigest(),
        "target_row_count": 2,
    }
    return payload, manifest


def test_normalizer_maps_real_field_order_and_filters_to_target_date() -> None:
    payload, manifest = _evidence()

    rows = normalize_archived_response(
        raw_payload=payload,
        manifest_entry=manifest,
        ingested_at=datetime(2026, 8, 21, 8, tzinfo=timezone.utc),
        volume_unit="lot",
        amount_unit="CNY",
        is_final=True,
    )

    assert len(rows) == 2
    first = rows[0]
    assert first["provider_bar_time"] == "2026-08-21 09:31"
    assert first["open"] == Decimal("67.89")
    assert first["close"] == Decimal("68.64")
    assert first["high"] == Decimal("69.08")
    assert first["low"] == Decimal("67.50")
    assert first["volume"] == Decimal("2686")
    assert first["amount"] == Decimal("18403345.00")
    assert first["pre_close"] == Decimal("68.2")
    assert validate_write_row(first) == "m1_eastmoney.stock_kline_1m_none"
    assert rows[1]["volume"] == 0
    assert rows[1]["amount"] == 0


def test_normalizer_is_deterministic_for_replay() -> None:
    payload, manifest = _evidence()
    arguments = {
        "raw_payload": payload,
        "manifest_entry": manifest,
        "ingested_at": datetime(2026, 8, 21, 8, tzinfo=timezone.utc),
        "volume_unit": "lot",
        "amount_unit": "CNY",
        "is_final": True,
    }

    assert normalize_archived_response(**arguments) == normalize_archived_response(**arguments)


def test_normalizer_refuses_tampered_raw_payload() -> None:
    payload, manifest = _evidence()

    with pytest.raises(ValueError, match="SHA-256"):
        normalize_archived_response(
            raw_payload=payload + b" ",
            manifest_entry=manifest,
            ingested_at=datetime(2026, 8, 21, 8, tzinfo=timezone.utc),
            volume_unit="lot",
            amount_unit="CNY",
            is_final=True,
        )


def test_normalizer_refuses_manifest_count_mismatch() -> None:
    payload, manifest = _evidence()
    manifest["target_row_count"] = 3

    with pytest.raises(ValueError, match="row count"):
        normalize_archived_response(
            raw_payload=payload,
            manifest_entry=manifest,
            ingested_at=datetime(2026, 8, 21, 8, tzinfo=timezone.utc),
            volume_unit="lot",
            amount_unit="CNY",
            is_final=True,
        )

