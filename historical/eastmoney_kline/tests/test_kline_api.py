from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import datetime

from fastapi.testclient import TestClient

from historical.eastmoney_kline.api.app import create_app


class FakeReader:
    def __init__(self) -> None:
        self.arguments: dict[str, object] = {}

    async def open_rows(self, **arguments: object) -> AsyncIterator[bytes]:
        self.arguments = arguments

        async def rows() -> AsyncIterator[bytes]:
            yield b'{"symbol":"688449.SH","bar_period":"1m"}\n'
            yield b'{"symbol":"688449.SH","bar_period":"1m"}\n'

        return rows()


def test_endpoint_streams_one_ndjson_contract_for_all_result_sizes() -> None:
    reader = FakeReader()
    response = TestClient(create_app(reader)).get(
        "/api/v1/historical/klines",
        params={
            "source": "eastmoney",
            "symbol": "688449.SH",
            "start": "2026-08-21T09:30:00+08:00",
            "end": "2026-08-21T15:01:00+08:00",
            "period": "1m",
            "adjustment": "none",
        },
    )

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/x-ndjson")
    assert response.text.count("\n") == 2
    assert reader.arguments["source"] == "eastmoney"
    assert reader.arguments["symbol"] == "688449.SH"
    assert isinstance(reader.arguments["start"], datetime)


def test_endpoint_rejects_unsupported_source() -> None:
    response = TestClient(create_app(FakeReader())).get(
        "/api/v1/historical/klines",
        params={
            "source": "qmt",
            "symbol": "688449.SH",
            "start": "2026-08-21T09:30:00+08:00",
            "end": "2026-08-21T15:01:00+08:00",
            "period": "1m",
            "adjustment": "none",
        },
    )

    assert response.status_code == 422


def test_endpoint_requires_timezone_and_increasing_range() -> None:
    client = TestClient(create_app(FakeReader()))
    base = {
        "source": "eastmoney",
        "symbol": "688449.SH",
        "period": "1m",
        "adjustment": "none",
    }

    naive = client.get(
        "/api/v1/historical/klines",
        params={**base, "start": "2026-08-21T09:30:00", "end": "2026-08-21T15:01:00"},
    )
    reversed_range = client.get(
        "/api/v1/historical/klines",
        params={
            **base,
            "start": "2026-08-21T15:01:00+08:00",
            "end": "2026-08-21T09:30:00+08:00",
        },
    )

    assert naive.status_code == 422
    assert reversed_range.status_code == 422
