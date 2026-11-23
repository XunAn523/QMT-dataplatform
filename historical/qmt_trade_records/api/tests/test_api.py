import time

import psycopg
import pytest
from fastapi.testclient import TestClient

from historical.qmt_trade_records.api.__main__ import validate_host
from historical.qmt_trade_records.api.fields import COLUMNS, encode
from historical.qmt_trade_records.api.service import PREFIX, ApiError, TokenStore, create_app
from .conftest import seed_batch

DATES = {"date_from": "2026-09-07", "date_to": "2026-09-07"}


def query(client, table="trades", account="demo-a", **params):
    return client.get(f"{PREFIX}/accounts/{account}/{table}", params={**DATES, **params})


def test_accounts_and_lossless_fields(client):
    assert client.get(PREFIX + "/accounts").json()["items"] == [
        {"account_id": "demo-a"}, {"account_id": "demo-b"}, {"account_id": "demo-empty"}]
    response = query(client)
    assert response.status_code == 200, response.text
    row = response.json()["items"][0]
    assert set(row) == set(COLUMNS["trades"]) | {"fee_basis"}
    assert row["trade_amount"] == "12345678901234567890.123456789"
    assert row["price"] == "10.000000000001"
    assert row["instrument_id"] == "000001"
    assert row["price_type"] is None and row["remark"] == ""
    assert row["fee_basis"] == "RECALCULATED"
    assert row["trade_time"] == "14:30:00" and row["imported_at"].endswith("Z")
    assert response.headers["cache-control"] == "no-store"
    assert response.headers["x-request-id"] == response.json()["meta"]["request_id"]
    order = query(client, "orders").json()["items"][0]
    assert set(order) == set(COLUMNS["orders"]) | {"fee_basis"}
    assert order["order_status"] == 999 and order["remark"] == "中文原文_不截断"
    assert order["limit_price"] == "10.000000000001"


@pytest.mark.parametrize("table", ["orders", "trades"])
def test_keyset_pages_and_replay(client, table):
    response = query(client, table, limit=1).json()
    seen = response["items"][:]
    while response["meta"]["next_cursor"]:
        token = response["meta"]["next_cursor"]
        response = query(client, table, limit=1, cursor=token).json()
        assert query(client, table, limit=1, cursor=token).json()["items"] == response["items"]
        seen.extend(response["items"])
    key = "order_sys_id" if table == "orders" else "trade_id"
    assert len(seen) == len({(r["trade_date"], r["exchange_id"], r[key]) for r in seen}) == 5
    assert [(r["exchange_id"], r[key]) for r in seen] == [("SH", "1"), ("SH", "3"), ("SZ", "0"), ("SZ", "2"), ("SZ", "4")]
    assert all(r["account_id"] == "demo-a" for r in seen)


def test_filters_details_and_empty_states(client):
    assert len(query(client, exchange_id="SZ", instrument_id="000001", offset_flag=49).json()["items"]) == 3
    assert query(client, exchange_id="SZ", instrument_id="000002").json()["items"] == []
    empty = query(client, account="demo-empty").json()
    assert empty["items"] == [] and empty["coverage"][0]["trade_rows"] == 0
    missing = query(client, account="never-imported").json()
    assert missing["coverage"][0]["state"] == "NOT_IMPORTED"
    detail = {"trade_date": "2026-09-07", "exchange_id": "SZ", "order_sys_id": "0"}
    path = PREFIX + "/accounts/demo-a/orders/detail"
    assert client.get(path, params=detail).json()["item"]["order_sys_id"] == "0"
    assert client.get(path, params={**detail, "order_sys_id": "missing"}).status_code == 404
    assert client.get(path, params={**detail, "trade_date": "2026-09-08"}).json()["error"]["code"] == "DATA_NOT_IMPORTED"
    assert query(client, order_sys_id="0", exchange_id="SZ").json()["meta"]["returned"] == 1


def test_fee_basis(client, populated):
    assert query(client, account="demo-b").json()["items"][0]["fee_basis"] == "LEGACY"
    old = query(client, "orders", "demo-b").json()["items"][0]
    assert old["commission"] is None and old["stamp_tax"] is None
    with psycopg.connect(populated[0]) as conn:
        conn.execute("UPDATE qmt_trade_records.trades SET stamp_tax=NULL WHERE account_id='demo-a'")
    assert query(client).json()["items"][0]["fee_basis"] == "UNKNOWN"


@pytest.mark.parametrize("params", [
    {"limit": "0"}, {"limit": "1001"}, {"limit": "1.5"}, {"limit": ""},
    {"date_to": "2026-10-08"}, {"date_from": "2026-09-08"}, {"date_to": "2026-02-30"},
    {"date_from": "20260907"}, {"instrument_id": "000001"}, {"offset_flag": "2147483648"},
    {"direction": "NaN"}, {"foo": "bar"}, {"order_status": "1"}, {"order_ref": "x"*257},
])
def test_invalid_parameters(client, params):
    response = query(client, **params)
    assert response.status_code == 400, response.text
    assert response.json()["error"]["code"] == "INVALID_ARGUMENT"


def test_duplicates_injection_and_methods(client):
    path = PREFIX + "/accounts/demo-a/trades"
    assert client.get(path).status_code == 400
    assert client.get(path, params=list(DATES.items()) + [("limit", "1"), ("limit", "2")]).status_code == 400
    assert query(client, order_ref="'; DROP TABLE qmt_trade_records.trades; --").json()["items"] == []
    assert len(query(client).json()["items"]) == 5
    assert client.post(path).status_code == 405
    assert client.get(path, params={**DATES, "order_ref": "x"*17000}).status_code == 414


def test_cursor_binding_and_optional_snapshot(client):
    first = query(client, limit=1).json()["meta"]
    token = first["next_cursor"]
    assert query(client, limit=1, cursor=token).status_code == 200
    assert query(client, limit=1, cursor=token, snapshot_token=first["snapshot_token"]).status_code == 200
    for args in ({"limit": 2}, {"account": "demo-b", "limit": 1}, {"table": "orders", "limit": 1}, {"limit": 1, "offset_flag": 49}):
        assert query(client, cursor=token, **args).json()["error"]["code"] == "CURSOR_MISMATCH"
    assert query(client, account="demo-b", snapshot_token=first["snapshot_token"]).status_code == 400
    assert query(client, cursor="not-a-token").status_code == 410


def test_late_commit_not_in_existing_snapshot(client, populated):
    with psycopg.connect(populated[0]) as writer:
        seed_batch(writer, day="2026-09-08", count=1)
        # Batch has an old imported_at but is not committed at the first HTTP read.
        first = query(client, date_to="2026-09-08", limit=1).json()
        writer.commit()
    token = first["meta"]["snapshot_token"]
    old = query(client, date_to="2026-09-08", snapshot_token=token).json()
    assert len(old["items"]) == 5
    assert old["coverage"][1]["state"] == "NOT_IMPORTED"
    fresh = query(client, date_to="2026-09-08").json()
    assert len(fresh["items"]) == 6 and fresh["coverage"][1]["state"] == "IMPORTED"
    assert query(client, "orders", date_to="2026-09-08", snapshot_token=token).status_code == 200


def test_rollback_conflict_and_invalidation(client, populated):
    token = query(client).json()["meta"]["snapshot_token"]
    with psycopg.connect(populated[0]) as writer:
        seed_batch(writer, day="2026-09-08", count=1)
        writer.rollback()
        assert query(client, date_to="2026-09-08").json()["coverage"][1]["state"] == "NOT_IMPORTED"
        seed_batch(writer, count=0, run="conflicting-run")
    assert query(client).json()["error"]["code"] == "DATA_CONFLICT"
    assert query(client, "coverage").json()["coverage"][0]["state"] == "CONFLICT"
    assert query(client, snapshot_token=token).json()["error"]["code"] == "SNAPSHOT_INVALIDATED"


def test_expiration_capacity_and_overload(populated):
    with TestClient(create_app(populated[1], token_ttl=0.03)) as client:
        token = query(client).json()["meta"]["snapshot_token"]
        time.sleep(0.04)
        assert query(client, snapshot_token=token).status_code == 410
    with TestClient(create_app(populated[1], token_capacity=1)) as client:
        assert query(client).status_code == 200
        assert query(client).status_code == 503
        db = client.app.state.database
        for _ in range(8):
            db.slots.acquire()
        try:
            response = query(client)
            assert response.status_code == 429 and response.headers["retry-after"] == "2"
        finally:
            for _ in range(8):
                db.slots.release()


def test_readonly_role_and_preflight(populated):
    with psycopg.connect(populated[1], autocommit=True) as reader:
        for statement in ("DELETE FROM qmt_trade_records.trades", "SELECT raw_json FROM qmt_trade_records.trades",
                          "SELECT * FROM qmt_trade_records.fee_rules", "CREATE TABLE qmt_trade_records.nope(id int)"):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                reader.execute(statement)
    with TestClient(create_app(populated[0])) as client:
        assert client.get("/health/live").status_code == 200
        assert client.get("/health/ready").status_code == 200
        assert query(client).status_code == 200
        assert "raw_json" not in query(client).json()["items"][0]
        db = client.app.state.database
        with db.read() as conn:
            assert conn.execute("SHOW transaction_read_only").fetchone()["transaction_read_only"] == "on"
        for statement in ("UPDATE qmt_trade_records.trades SET remark='changed'",
                          "DELETE FROM qmt_trade_records.trades",
                          "CREATE TABLE qmt_trade_records.nope(id int)"):
            with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
                with db.read() as conn:
                    conn.execute(statement)
        assert len(query(client).json()["items"]) == 5
        assert all(row["remark"] == "" for row in query(client).json()["items"])
        assert client.post(PREFIX + "/accounts/demo-a/trades").status_code == 405


def test_openapi_and_no_auth(client):
    spec = client.get("/openapi.json").json()
    assert not spec.get("components", {}).get("securitySchemes")
    assert len([p for p in spec["paths"] if p.startswith(PREFIX)]) == 6
    path = spec["paths"][PREFIX + "/accounts/{account_id}/trades"]["get"]
    assert {p["name"] for p in path["parameters"]} >= {"account_id", "date_from", "date_to", "limit", "cursor"}


@pytest.mark.parametrize("table", ["orders", "trades"])
def test_every_projected_field_matches_database(client, populated, table):
    from psycopg import sql
    from psycopg.rows import dict_row
    key = "order_sys_id" if table == "orders" else "trade_id"
    response = query(client, table).json()["items"]
    with psycopg.connect(populated[0], row_factory=dict_row) as conn:
        rows = conn.execute(sql.SQL('SELECT {} FROM qmt_trade_records.{} WHERE account_id=%s '
                                    'ORDER BY trade_date, exchange_id COLLATE "C", {} COLLATE "C"').format(
            sql.SQL(',').join(map(sql.Identifier, COLUMNS[table])), sql.Identifier(table), sql.Identifier(key)),
            ("demo-a",)).fetchall()
    assert [{k: v for k, v in r.items() if k != "fee_basis"} for r in response] == encode(rows)


def test_full_page_upper_limit(client, populated):
    with psycopg.connect(populated[0]) as conn:
        seed_batch(conn, "bulk-demo", count=1001)
    first = query(client, account="bulk-demo", limit=1000).json()
    assert len(first["items"]) == 1000
    second = query(client, account="bulk-demo", limit=1000, cursor=first["meta"]["next_cursor"]).json()
    assert len(second["items"]) == 1 and second["meta"]["next_cursor"] is None
    assert len({(r["exchange_id"], r["trade_id"]) for r in first["items"]+second["items"]}) == 1001


def test_snapshot_rejects_deleted_run_and_wrong_run_date(client, populated):
    token = query(client).json()["meta"]["snapshot_token"]
    with psycopg.connect(populated[0]) as conn:
        # Corrupt source/date association must never be returned under another batch.
        conn.execute("UPDATE qmt_trade_records.trades SET trade_date='2026-09-08' WHERE account_id='demo-a'")
    assert query(client, date_to="2026-09-08").json()["items"] == []
    with psycopg.connect(populated[0]) as conn:
        conn.execute("DELETE FROM qmt_trade_records.import_runs WHERE account_id='demo-a'")
    assert query(client, snapshot_token=token).json()["error"]["code"] == "SNAPSHOT_INVALIDATED"


def test_restart_expires_token(populated):
    with TestClient(create_app(populated[1])) as first:
        token = query(first).json()["meta"]["snapshot_token"]
    with TestClient(create_app(populated[1])) as second:
        assert query(second, snapshot_token=token).status_code == 410


def test_locked_query_times_out_and_recovers(client, populated):
    with psycopg.connect(populated[0]) as conn:
        conn.execute("LOCK TABLE qmt_trade_records.trades IN ACCESS EXCLUSIVE MODE")
        response = query(client)
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "QUERY_TIMEOUT"
    assert query(client).status_code == 200


def test_missing_fee_column_fails_readiness(populated):
    with psycopg.connect(populated[0]) as conn:
        conn.execute("ALTER TABLE qmt_trade_records.orders RENAME COLUMN stamp_tax TO temporarily_missing")
    try:
        with TestClient(create_app(populated[1])) as client:
            assert client.get("/health/ready").status_code == 503
            assert query(client).status_code == 503
    finally:
        with psycopg.connect(populated[0]) as conn:
            conn.execute("ALTER TABLE qmt_trade_records.orders RENAME COLUMN temporarily_missing TO stamp_tax")


def test_projection_matches_existing_source_contract(database):
    import ast
    import os
    from pathlib import Path
    root = Path(os.environ.get("QMT_API_TEST_SOURCE_ROOT", Path(__file__).resolve().parents[4]))
    tree = ast.parse((root / "historical/qmt_trade_records/contracts/source_contract.py").read_text(encoding="utf-8"))
    source = {node.targets[0].id: ast.literal_eval(node.value) for node in tree.body
              if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
              and node.targets[0].id in {"ORDER_COLUMNS", "TRADE_COLUMNS"}}
    for table, name in (("orders", "ORDER_COLUMNS"), ("trades", "TRADE_COLUMNS")):
        assert set(COLUMNS[table]) == (set(source[name]) - {"raw_json"}) | {
            "commission", "stamp_tax", "transfer_fee", "source_run_id", "imported_at"}


@pytest.mark.parametrize("host", ["0.0.0.0", "8.8.8.8", "::", "::1", "example.org", "169.254.1.1"])
def test_reject_public_or_wildcard_bind(host):
    with pytest.raises(ValueError):
        validate_host(host)


@pytest.mark.parametrize("host", ["127.0.0.1", "192.168.1.10", "10.0.0.2", "172.16.0.2"])
def test_allow_local_or_internal_bind(host):
    assert validate_host(host) == host
