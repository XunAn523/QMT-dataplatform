"""Real PostgreSQL tests. Only a newly created database on loopback is writable."""
import os
import uuid
from pathlib import Path

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg import sql
from psycopg.conninfo import make_conninfo

from historical.qmt_trade_records.api.fields import COLUMNS, RUN_COLUMNS
from historical.qmt_trade_records.api.service import create_app


@pytest.fixture(scope="session")
def database():
    port = int(os.environ.get("QMT_API_TEST_PORT", "55439"))
    admin_user = os.environ.get("QMT_API_TEST_ADMIN", "api_test_admin")
    # Host/database cannot be supplied from production environment variables.
    admin_dsn = make_conninfo(host="127.0.0.1", hostaddr="127.0.0.1", port=port,
                             user=admin_user, dbname="postgres", connect_timeout=3)
    name = "qmt_api_test_" + uuid.uuid4().hex
    role = name + "_reader"
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        admin.execute(sql.SQL("CREATE ROLE {} LOGIN").format(sql.Identifier(role)))
    owner_dsn = make_conninfo(admin_dsn, dbname=name)
    reader_dsn = make_conninfo(owner_dsn, user=role)
    try:
        source = Path(os.environ.get("QMT_API_TEST_SOURCE_ROOT", Path(__file__).resolve().parents[4]))
        migrations = source / "historical/qmt_trade_records/migrations/postgresql"
        with psycopg.connect(owner_dsn, autocommit=True) as owner:
            for filename in ("20260904_trade_records.sql", "20260907_fees.sql"):
                owner.execute((migrations / filename).read_text(encoding="utf-8"))
            owner.execute(sql.SQL("GRANT USAGE ON SCHEMA qmt_trade_records TO {}").format(sql.Identifier(role)))
            for table, columns in {**COLUMNS, "import_runs": RUN_COLUMNS}.items():
                owner.execute(sql.SQL("GRANT SELECT ({}) ON qmt_trade_records.{} TO {}").format(
                    sql.SQL(", ").join(map(sql.Identifier, columns)), sql.Identifier(table), sql.Identifier(role)))
        yield owner_dsn, reader_dsn
    finally:
        with psycopg.connect(admin_dsn, autocommit=True) as admin:
            # Names are freshly generated above, never supplied by a user or environment.
            admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
            admin.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(role)))


def seed_batch(conn, account="demo-a", day="2026-09-07", count=5, run=None, legacy=False):
    run = run or (account + "-" + day)
    for index in range(count):
        exchange = "SH" if index % 2 else "SZ"
        key = str(index)
        values = (account, day, exchange, key, run)
        conn.execute(
            "INSERT INTO qmt_trade_records.orders "
            "(account_id,account_type,trade_date,exchange_id,instrument_id,order_sys_id,order_ref,order_time,"
            "order_status,direction,offset_flag,limit_price,volume_original,volume_traded,volume_remaining,"
            "traded_price,trade_amount,cancel_amount,error_message,cancel_info,remark,raw_json,source_run_id,imported_at,"
            "commission,stamp_tax,transfer_fee) "
            "VALUES (%s,'STOCK',%s,%s,'000001',%s,'','14:30:00',999,48,49,10.000000000001,100,100,0,10,1000,0,"
            "'','','中文原文_不截断','{\"private\": true}',%s,'2026-09-07T07:35:00Z',5,0,0)", values)
        conn.execute(
            "INSERT INTO qmt_trade_records.trades "
            "(account_id,account_type,trade_date,exchange_id,instrument_id,trade_id,order_sys_id,order_ref,"
            "trade_time,direction,offset_flag,price,volume,trade_amount,commission,stamp_tax,transfer_fee,"
            "remark,raw_json,source_run_id,imported_at) "
            "VALUES (%s,'STOCK',%s,%s,'000001',%s,%s,'','14:30:00',48,49,10.000000000001,100,"
            "12345678901234567890.123456789,5,0,0,'','{}',%s,'2026-09-07T07:35:00Z')",
            (account, day, exchange, key, key, run))
    if legacy:
        conn.execute("UPDATE qmt_trade_records.orders SET commission=NULL,stamp_tax=NULL,transfer_fee=NULL WHERE source_run_id=%s", (run,))
        conn.execute("UPDATE qmt_trade_records.trades SET stamp_tax=NULL,transfer_fee=NULL WHERE source_run_id=%s", (run,))
    conn.execute(
        "INSERT INTO qmt_trade_records.import_runs VALUES (%s,%s,'STOCK',%s,%s,%s,%s,"
        "'2026-09-07T07:30:00Z','2026-09-07T07:35:00Z','IMPORTED')",
        (run, account, day, uuid.uuid4().hex * 2, count, count))


@pytest.fixture
def populated(database):
    with psycopg.connect(database[0]) as conn:
        conn.execute("TRUNCATE qmt_trade_records.orders,qmt_trade_records.trades,qmt_trade_records.import_runs")
        seed_batch(conn)
        seed_batch(conn, "demo-b", count=2, legacy=True)
        seed_batch(conn, "demo-empty", count=0)
    return database


@pytest.fixture
def client(populated):
    app = create_app(populated[1])
    with TestClient(app, raise_server_exceptions=False) as client:
        assert client.get("/health/ready").status_code == 200
        yield client
