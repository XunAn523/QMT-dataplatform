import datetime as dt
import logging
import time

import pytest
from fastapi.testclient import TestClient

from historical.qmt_kline.api.__main__ import configure_logging, validate_host
from historical.qmt_kline.api.clickhouse import ClickHouseConfig
from historical.qmt_kline.api.fields import PUBLIC_COLUMNS
from historical.qmt_kline.api.service import PREFIX, coverage_query, create_app


PARAMS = {"period": "1m", "adjustment": "none",
          "date_from": "2026-09-07", "date_to": "2026-09-07"}


def query(client, symbol="600000.SH", **params):
    return client.get(f"{PREFIX}/symbols/{symbol}/bars", params={**PARAMS, **params})


def test_routes_and_lossless_bar(client):
    routes = client.get(PREFIX + "/routes").json()["items"]
    assert len(routes) == 18
    response = query(client)
    assert response.status_code == 200
    row = response.json()["items"][0]
    assert set(row) == set(PUBLIC_COLUMNS)
    assert row["open"] == "10.0000000000000001"
    assert row["amount"] == "12345678901234567890.1234567890123456"
    assert row["bar_time"] == "2026-09-07T09:31:00+08:00"
    assert response.json()["coverage"] == [{"trade_date": "2026-09-07", "row_count": 5}]
    assert response.headers["cache-control"] == "no-store"
    assert response.headers["x-request-id"] == response.json()["meta"]["request_id"]


def test_keyset_pagination_and_cursor_binding(client):
    response = query(client, limit=2).json()
    seen = response["items"][:]
    token = response["meta"]["next_cursor"]
    assert query(client, limit=3, cursor=token).json()["error"]["code"] == "CURSOR_MISMATCH"
    while response["meta"]["next_cursor"]:
        response = query(client, limit=2, cursor=response["meta"]["next_cursor"]).json()
        seen.extend(response["items"])
    assert len(seen) == 5
    assert [row["bar_time"] for row in seen] == sorted(row["bar_time"] for row in seen)


def test_detail(client):
    params = {"period": "1m", "adjustment": "none",
              "bar_time": "2026-09-07T09:31:00+08:00"}
    response = client.get(PREFIX + "/symbols/600000.SH/bars/detail", params=params)
    assert response.status_code == 200
    assert response.json()["item"]["volume"] == 100
    params["bar_time"] = "2026-09-07T10:31:00+08:00"
    assert client.get(PREFIX + "/symbols/600000.SH/bars/detail", params=params).status_code == 404


@pytest.mark.parametrize("params", [
    {"limit": "0"}, {"limit": "1001"}, {"limit": "1.5"},
    {"period": "2m"}, {"adjustment": "forward"},
    {"date_from": "20260907"}, {"date_to": "2027-09-08"}, {"extra": "x"},
])
def test_invalid_parameters(client, params):
    response = query(client, **params)
    assert response.status_code == 400, response.text
    assert response.json()["error"]["code"] == "INVALID_ARGUMENT"


def test_duplicates_methods_and_injection(client):
    path = PREFIX + "/symbols/600000.SH/bars"
    assert client.get(path).status_code == 400
    assert client.get(path, params=list(PARAMS.items()) + [("limit", "1"), ("limit", "2")]).status_code == 400
    assert query(client, symbol="';DROP_TABLE").status_code == 400
    assert client.post(path).status_code == 405


def test_snapshot_invalidation(client, fake):
    first = query(client, limit=1).json()
    fake.rows[0]["revision"] = 2
    response = query(client, limit=1, cursor=first["meta"]["next_cursor"])
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "SNAPSHOT_INVALIDATED"


def test_expiration_capacity_and_overload(fake):
    config = ClickHouseConfig("http://127.0.0.1:8123", "qmt_history_dev", "reader", "secret")
    with TestClient(create_app(config, client=fake, token_ttl=0.02)) as client:
        token = query(client).json()["meta"]["snapshot_token"]
        time.sleep(0.03)
        assert query(client, snapshot_token=token).status_code == 410
    fake.closed = False
    with TestClient(create_app(config, client=fake, token_capacity=1)) as client:
        assert query(client).status_code == 200
        assert query(client).status_code == 503


def test_openapi(client):
    spec = client.get("/openapi.json").json()
    operation = spec["paths"][PREFIX + "/symbols/{symbol}/bars"]["get"]
    names = {parameter["name"] for parameter in operation["parameters"]}
    assert names >= {"symbol", "period", "adjustment", "date_from", "date_to", "limit", "cursor"}
    assert "422" not in operation["responses"]
    assert {"400", "409", "410", "429", "503"} <= operation["responses"].keys()


@pytest.mark.parametrize("host", ["0.0.0.0", "8.8.8.8", "::", "example.org", "169.254.1.1"])
def test_reject_public_or_wildcard_bind(host):
    with pytest.raises(ValueError):
        validate_host(host)


@pytest.mark.parametrize("host", ["127.0.0.1", "192.168.1.10", "10.0.0.2", "172.16.0.2"])
def test_allow_private_bind(host):
    assert validate_host(host) == host


def test_clickhouse_request_urls_are_not_info_logged():
    configure_logging()
    assert logging.getLogger("httpx").getEffectiveLevel() >= logging.WARNING
    assert logging.getLogger("httpcore").getEffectiveLevel() >= logging.WARNING


def test_snapshot_alias_does_not_shadow_date_filter():
    class CapturingClient:
        statement = ""

        def query(self, statement, params):
            self.statement = statement
            return [{"trade_date_text": "2026-09-04", "row_count": 241,
                     "hash_sum": 1, "hash_xor": 1}]

    client = CapturingClient()
    result = coverage_query(client, "qmt_history_dev", "qmt_kline_1m_raw",
                            "600584.SH", "none",
                            dt.date(2026, 9, 4), dt.date(2026, 9, 4))
    assert "toString(trade_date) AS trade_date_text" in client.statement
    assert result[0][:2] == ("2026-09-04", 241)
