from __future__ import annotations

import csv
import datetime as dt
import hashlib
import json
import os
import uuid
from decimal import Decimal
from pathlib import Path

from ..contracts.source_contract import ORDER_COLUMNS, TRADE_COLUMNS
from ..validation.validate_daily_run import validate_daily_run
from .fees import FEE_COLUMNS, calculate_fees, load_rules


ORDER_INTEGER = {
    "order_status", "order_submit_status", "direction", "offset_flag",
    "price_type", "error_id",
}
ORDER_DECIMAL = {
    "limit_price", "volume_original", "volume_traded", "volume_remaining",
    "traded_price", "trade_amount", "cancel_amount",
}
TRADE_INTEGER = {"direction", "offset_flag", "price_type"}
TRADE_DECIMAL = {"price", "volume", "trade_amount", "commission"}


def validate_received(run_dir: Path) -> dict[str, object]:
    path = Path(run_dir).resolve()
    report = validate_daily_run(path)
    if report["acceptance_smoke"]:
        raise ValueError("acceptance smoke batch is not importable")
    if path.parent.name != "trade_date=" + report["trade_date"]:
        raise ValueError("received trade_date directory does not match manifest")
    if path.parent.parent.name != "account_id=" + report["account_id"]:
        raise ValueError("received account_id directory does not match manifest")
    return report


def discover_received(incoming_root: Path) -> list[Path]:
    root = Path(incoming_root).resolve()
    return sorted(
        path.parent
        for path in root.glob("account_id=*/trade_date=*/*/SUCCESS")
        if path.is_file() and not path.parent.name.endswith(".partial")
    )


def import_received_run(
    run_dir: Path,
    connection,
    *,
    ack_root: Path | None = None,
    now: dt.datetime | None = None,
    require_existing: bool = False,
) -> dict[str, object]:
    path = Path(run_dir).resolve()
    report = validate_received(path)
    manifest = json.loads((path / "manifest.json").read_text(encoding="utf-8"))
    imported_at = (now or dt.datetime.now().astimezone()).isoformat()
    orders = _read_rows(path / "orders.csv", ORDER_COLUMNS)
    trades = _read_rows(path / "trades.csv", TRADE_COLUMNS)
    cursor = connection.cursor()
    try:
        cursor.execute(
            "SELECT pg_advisory_xact_lock(hashtext(%s))",
            (report["account_id"] + ":" + report["trade_date"],)
        )
        cursor.execute(
            "SELECT manifest_sha256, status FROM qmt_trade_records.import_runs "
            "WHERE run_id = %s FOR UPDATE",
            (report["run_id"],),
        )
        existing = cursor.fetchone()
        if existing is not None:
            if existing[0] != report["manifest_sha256"] or existing[1] != "IMPORTED":
                raise ValueError("existing import run conflicts with received manifest")
            connection.commit()
            action = "ALREADY_IMPORTED"
        else:
            if require_existing:
                raise ValueError("cannot repair ACK without committed import record")
            cursor.execute(
                "SELECT run_id FROM qmt_trade_records.import_runs "
                "WHERE account_id = %s AND trade_date = %s LIMIT 1",
                (report["account_id"], _date(report["trade_date"])),
            )
            if cursor.fetchone() is not None:
                raise ValueError("account/date already imported under another run; refusing fee recalculation")
            orders, trades = calculate_fees(
                orders, trades, load_rules(cursor, report["account_id"]) if trades else {}
            )
            _upsert_orders(cursor, orders, report["run_id"], imported_at)
            _upsert_trades(cursor, trades, report["run_id"], imported_at)
            cursor.execute(
                "INSERT INTO qmt_trade_records.import_runs "
                "(run_id, account_id, account_type, trade_date, manifest_sha256, "
                "order_rows, trade_rows, collected_at, imported_at, status) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'IMPORTED')",
                (
                    report["run_id"], report["account_id"], report["account_type"],
                    _date(report["trade_date"]), report["manifest_sha256"],
                    report["orders"], report["trades"], manifest["collected_at"],
                    imported_at,
                ),
            )
            connection.commit()
            action = "IMPORTED"
    except Exception:
        connection.rollback()
        raise
    finally:
        cursor.close()

    result = {
        "status": "IMPORT_SUCCESS",
        "action": action,
        "run_id": report["run_id"],
        "account_id": report["account_id"],
        "trade_date": report["trade_date"],
        "orders": report["orders"],
        "trades": report["trades"],
        "manifest_sha256": report["manifest_sha256"],
        "imported_at": imported_at,
    }
    if ack_root is not None:
        result["ack_path"] = str(write_ack(ack_root, result))
    return result


def write_ack(ack_root: Path, result: dict[str, object]) -> Path:
    root = Path(ack_root).resolve()
    path = (
        root / ("account_id=" + str(result["account_id"]))
        / ("trade_date=" + str(result["trade_date"]))
        / (str(result["run_id"]) + ".json")
    )
    ack = {
        "contract": "qmt_trade_records_import_ack_v1",
        "schema_version": 1,
        **result,
    }
    ack.pop("ack_path", None)
    payload = json.dumps(ack, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    path.parent.mkdir(parents=True, exist_ok=True)
    _atomic_bytes(path, payload.encode("utf-8"))
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest() + "\n"
    _atomic_bytes(path.with_suffix(".sha256"), digest.encode("ascii"))
    return path


def _read_rows(path: Path, columns: tuple[str, ...]) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream)
        if reader.fieldnames != list(columns):
            raise ValueError(path.name + " columns do not match source contract")
        return list(reader)


def _upsert_orders(cursor, rows, run_id, imported_at):
    columns = list(ORDER_COLUMNS) + list(FEE_COLUMNS) + ["source_run_id", "imported_at"]
    sql = _upsert_sql("orders", columns, ("account_id", "trade_date", "exchange_id", "order_sys_id"))
    values = [
        tuple(_value(row, name, ORDER_INTEGER, ORDER_DECIMAL) for name in ORDER_COLUMNS)
        + tuple(row[name] for name in FEE_COLUMNS) + (run_id, imported_at)
        for row in rows
    ]
    if values:
        cursor.executemany(sql, values)


def _upsert_trades(cursor, rows, run_id, imported_at):
    columns = list(TRADE_COLUMNS) + ["stamp_tax", "transfer_fee", "source_run_id", "imported_at"]
    sql = _upsert_sql("trades", columns, ("account_id", "trade_date", "exchange_id", "trade_id"))
    values = [
        tuple(_value(row, name, TRADE_INTEGER, TRADE_DECIMAL) for name in TRADE_COLUMNS)
        + (row["stamp_tax"], row["transfer_fee"], run_id, imported_at)
        for row in rows
    ]
    if values:
        cursor.executemany(sql, values)


def _upsert_sql(table: str, columns: list[str], key: tuple[str, ...]) -> str:
    placeholders = ["%s::jsonb" if name == "raw_json" else "%s" for name in columns]
    updates = [name + " = EXCLUDED." + name for name in columns if name not in key]
    return (
        "INSERT INTO qmt_trade_records." + table + " (" + ", ".join(columns) + ") "
        "VALUES (" + ", ".join(placeholders) + ") ON CONFLICT (" + ", ".join(key)
        + ") DO UPDATE SET " + ", ".join(updates)
    )


def _value(row, name, integer_fields, decimal_fields):
    value = row[name]
    if name == "trade_date":
        return _date(value)
    if name in ("order_time", "trade_time"):
        return dt.datetime.strptime(value, "%H%M%S").time()
    if name in integer_fields:
        return None if value == "" else int(value)
    if name in decimal_fields:
        return None if value == "" else Decimal(value)
    return value


def _date(value: str) -> dt.date:
    return dt.datetime.strptime(value, "%Y%m%d").date()


def _atomic_bytes(path: Path, payload: bytes) -> None:
    temporary = path.with_name(path.name + ".tmp." + uuid.uuid4().hex)
    temporary.write_bytes(payload)
    os.replace(temporary, path)
