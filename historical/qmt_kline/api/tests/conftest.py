import hashlib
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient

from historical.qmt_kline.api.clickhouse import ClickHouseConfig
from historical.qmt_kline.api.fields import PUBLIC_COLUMNS
from historical.qmt_kline.api.service import PERIOD_TABLES, create_app


def make_row(index: int, *, symbol: str = "600000.SH") -> dict[str, object]:
    minute = index + 31
    return {
        "symbol": symbol, "provider_symbol": symbol, "exchange": "SH",
        "period": "1m", "adjustment": "none", "trade_date": "2026-09-07",
        "bar_time": f"2026-09-07 09:{minute:02d}:00",
        "open": Decimal("10.0000000000000001") + index,
        "high": Decimal("10.1000000000000001") + index,
        "low": Decimal("9.9000000000000001") + index,
        "close": Decimal("10.0500000000000001") + index,
        "pre_close": Decimal("9.8000000000000000"), "volume": 100 + index,
        "amount": Decimal("12345678901234567890.1234567890123456"),
        "open_interest": 0, "settlement_price": Decimal("0"),
        "suspend_flag": 0, "is_final": 1, "quality_status": "PASS",
        "revision": 1, "source_row_hash": f"{index:064x}", "run_id": "run-a",
    }


class FakeClickHouse:
    def __init__(self):
        self.rows = [make_row(index) for index in range(5)]
        self.closed = False

    def query(self, statement, params):
        if "preflight-tables" in statement:
            return [{"name": name, "engine": "MergeTree", "comment": "qmt_current_state_v1"}
                    for name in PERIOD_TABLES.values()]
        if "preflight-columns" in statement:
            return [{"table": table, "name": name,
                     "type": "Decimal(38, 16)" if name == "amount" else "String"}
                    for table in PERIOD_TABLES.values() for name in PUBLIC_COLUMNS]
        rows = [row for row in self.rows
                if row["symbol"] == params["symbol"]
                and row["adjustment"] == params["adjustment"]]
        if "snapshot" in statement:
            grouped = {}
            for row in rows:
                digest = int.from_bytes(hashlib.sha256(
                    (str(row["bar_time"]) + str(row["revision"]) + str(row["source_row_hash"])
                     + str(row["run_id"])).encode()).digest()[:8], "big")
                item = grouped.setdefault(row["trade_date"], [0, 0, 0])
                item[0] += 1
                item[1] = (item[1] + digest) % 2**64
                item[2] ^= digest
            return [{"trade_date_text": day, "row_count": values[0],
                     "hash_sum": values[1], "hash_xor": values[2]}
                    for day, values in sorted(grouped.items())]
        if "detail" in statement:
            return [{name: row[name] for name in PUBLIC_COLUMNS} for row in rows
                    if row["bar_time"] == params["bar_time"]][:2]
        if params.get("last"):
            rows = [row for row in rows if row["bar_time"] > params["last"]]
        return [{name: row[name] for name in PUBLIC_COLUMNS}
                for row in sorted(rows, key=lambda item: item["bar_time"])][:int(params["limit"])]

    def close(self):
        self.closed = True


@pytest.fixture
def fake():
    return FakeClickHouse()


@pytest.fixture
def client(fake):
    config = ClickHouseConfig("http://127.0.0.1:8123", "qmt_history_dev", "reader", "secret")
    with TestClient(create_app(config, client=fake), raise_server_exceptions=False) as value:
        assert value.get("/health/ready").status_code == 200
        yield value
