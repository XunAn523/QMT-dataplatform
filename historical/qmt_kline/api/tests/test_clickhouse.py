import json

import httpx

from historical.qmt_kline.api.clickhouse import ClickHouseClient, ClickHouseConfig


def test_http_client_forces_readonly_and_binds_parameters():
    captured = {}

    def handler(request):
        captured.update(dict(request.url.params))
        return httpx.Response(200, text=json.dumps({"value": "ok"}) + "\n")

    config = ClickHouseConfig("http://127.0.0.1:8123", "qmt_history_dev", "reader", "secret")
    raw = httpx.Client(transport=httpx.MockTransport(handler))
    client = ClickHouseClient(config, raw)
    assert client.query("SELECT {value:String} AS value FORMAT JSONEachRow",
                        {"value": "'; DROP TABLE x; --"}) == [{"value": "ok"}]
    assert captured["readonly"] == "1"
    assert captured["param_value"] == "'; DROP TABLE x; --"
    assert "DROP TABLE" not in captured["query"]


def test_rejects_unsafe_clickhouse_configuration():
    for url in ("http://8.8.8.8:8123", "ftp://127.0.0.1", "http://user:pass@127.0.0.1"):
        try:
            ClickHouseConfig(url, "qmt_history_dev", "reader", "secret")
        except ValueError:
            pass
        else:
            raise AssertionError(url)
