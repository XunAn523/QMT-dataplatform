from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from .linux_import_worker import connect_postgresql


TABLES = (
    "qmt_trade_records.orders",
    "qmt_trade_records.trades",
    "qmt_trade_records.import_runs",
)


def run_preflight(incoming_root: Path, ack_root: Path, connection_factory) -> dict[str, object]:
    incoming = _directory(incoming_root, "incoming")
    acks = _directory(ack_root, "ACK")
    connection = cursor = None
    try:
        connection = connection_factory()
        cursor = connection.cursor()
        cursor.execute("SELECT current_database(), current_user")
        database, user = cursor.fetchone()
        cursor.execute(
            "SELECT to_regclass(%s), to_regclass(%s), to_regclass(%s)", TABLES
        )
        resolved = cursor.fetchone()
        missing = [name for name, value in zip(TABLES, resolved) if value is None]
        if missing:
            raise ValueError("PostgreSQL migration is missing tables: " + ",".join(missing))
        cursor.execute(
            "SELECT "
            "has_table_privilege(current_user, %s, 'SELECT,INSERT,UPDATE'), "
            "has_table_privilege(current_user, %s, 'SELECT,INSERT,UPDATE'), "
            "has_table_privilege(current_user, %s, 'SELECT,INSERT')",
            TABLES,
        )
        privileges = cursor.fetchone()
        if privileges != (True, True, True):
            raise ValueError("PostgreSQL user lacks required table privileges")
        # Resolve fee columns and read permission without reading account data.
        cursor.execute("SELECT commission, stamp_tax, transfer_fee FROM qmt_trade_records.orders LIMIT 0")
        cursor.execute("SELECT commission, stamp_tax, transfer_fee FROM qmt_trade_records.trades LIMIT 0")
        cursor.execute("SELECT account_id, exchange_id, security_type, direction, commission_rate, "
                       "minimum_commission, stamp_rate, transfer_rate, enabled "
                       "FROM qmt_trade_records.fee_rules LIMIT 0")
        connection.rollback()
    except Exception:
        if connection is not None:
            connection.rollback()
        raise
    finally:
        if cursor is not None:
            cursor.close()
        if connection is not None:
            connection.close()
    return {
        "status": "LINUX_PREFLIGHT_PASS",
        "incoming_root": str(incoming),
        "ack_root": str(acks),
        "database": database,
        "database_user": user,
        "tables": list(TABLES),
        "required_privileges": "PASS",
        "fee_schema": "PASS",
    }


def _directory(path: Path, name: str) -> Path:
    value = Path(path).resolve()
    if not value.is_dir():
        raise ValueError(name + " root is missing or not a directory")
    if Path(path).is_symlink():
        raise ValueError(name + " root must not be a symlink")
    if not os.access(value, os.R_OK | os.W_OK | os.X_OK):
        raise ValueError(name + " root is not readable and writable")
    return value


def main(argv=None, *, environ=None) -> int:
    parser = argparse.ArgumentParser(
        description="Read-only Linux/PostgreSQL preflight for QMT trade records"
    )
    parser.add_argument("--incoming-root", type=Path, required=True)
    parser.add_argument("--ack-root", type=Path, required=True)
    args = parser.parse_args(argv)
    environment = os.environ if environ is None else environ
    dsn = environment.get("QMT_TRADE_RECORDS_POSTGRES_DSN")
    if not dsn:
        print(json.dumps({
            "status": "LINUX_PREFLIGHT_FAIL",
            "error": "QMT_TRADE_RECORDS_POSTGRES_DSN is required",
        }, ensure_ascii=False))
        return 1
    try:
        result = run_preflight(
            args.incoming_root, args.ack_root, lambda: connect_postgresql(dsn)
        )
    except Exception as exc:
        print(json.dumps({
            "status": "LINUX_PREFLIGHT_FAIL",
            "error_type": type(exc).__name__,
            "error": str(exc),
        }, ensure_ascii=False))
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
