from __future__ import annotations

import argparse
import csv
import hashlib
import json
from decimal import Decimal, InvalidOperation
from pathlib import Path

from ..contracts.source_contract import (
    ORDER_COLUMNS,
    ORDER_KEY,
    TRADE_COLUMNS,
    TRADE_KEY,
    validate_source_manifest,
)


def validate_daily_run(path: Path) -> dict[str, object]:
    root = Path(path).resolve()
    for name in ("orders.csv", "trades.csv", "manifest.json",
                 "manifest.sha256", "SUCCESS"):
        if not (root / name).is_file():
            raise ValueError("source run is incomplete: " + name)
    manifest_path = root / "manifest.json"
    manifest_sha = _sha256(manifest_path)
    if (root / "manifest.sha256").read_text(encoding="ascii").strip() != manifest_sha:
        raise ValueError("manifest SHA-256 mismatch")
    manifest = validate_source_manifest(
        json.loads(manifest_path.read_text(encoding="utf-8")))
    expected_parent = "trade_date=" + manifest["trade_date"]
    if root.name != manifest["run_id"] or root.parent.name != expected_parent:
        raise ValueError("source directory identity does not match manifest")

    orders = _read_rows(root / "orders.csv", ORDER_COLUMNS)
    trades = _read_rows(root / "trades.csv", TRADE_COLUMNS)
    _validate_file(root / "orders.csv", orders, manifest["files"]["orders"])
    _validate_file(root / "trades.csv", trades, manifest["files"]["trades"])
    _validate_rows(orders, manifest, ORDER_KEY, "order")
    _validate_rows(trades, manifest, TRADE_KEY, "trade")
    aggregates = {
        "order_original_volume": _sum(orders, "volume_original"),
        "order_traded_volume": _sum(orders, "volume_traded"),
        "trade_volume": _sum(trades, "volume"),
        "trade_amount": _sum(trades, "trade_amount"),
    }
    if aggregates != manifest["aggregates"]:
        raise ValueError("source aggregate mismatch")
    return {
        "status": "VALIDATION_PASS",
        "run_id": manifest["run_id"],
        "account_id": manifest["account_id"],
        "account_type": manifest["account_type"],
        "acceptance_smoke": manifest["acceptance_smoke"],
        "trade_date": manifest["trade_date"],
        "orders": len(orders),
        "trades": len(trades),
        "manifest_sha256": manifest_sha,
        "aggregates": aggregates,
    }


def _read_rows(path: Path, columns: tuple[str, ...]) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream)
        if reader.fieldnames != list(columns):
            raise ValueError(path.name + " columns do not match the source contract")
        return list(reader)


def _validate_file(path: Path, rows: list[dict[str, str]], entry: dict) -> None:
    if len(rows) != entry["rows"] or path.stat().st_size != entry["bytes"]:
        raise ValueError(path.name + " inventory mismatch")
    if _sha256(path) != entry["sha256"]:
        raise ValueError(path.name + " SHA-256 mismatch")


def _validate_rows(rows, manifest, key_fields, kind):
    keys = []
    for row in rows:
        if row["account_id"] != manifest["account_id"]:
            raise ValueError(kind + " account identity mismatch")
        if row["account_type"] != manifest["account_type"]:
            raise ValueError(kind + " account type mismatch")
        if row["trade_date"] != manifest["trade_date"]:
            raise ValueError(kind + " trade date mismatch")
        try:
            raw = json.loads(row["raw_json"])
        except json.JSONDecodeError as exc:
            raise ValueError(kind + " raw_json is invalid") from exc
        if str(raw.get("m_strAccountID", "")).strip() != manifest["account_id"]:
            raise ValueError(kind + " raw account identity mismatch")
        keys.append(tuple(row[field] for field in key_fields))
    if len(keys) != len(set(keys)):
        raise ValueError("duplicate " + kind + " business key")


def _sum(rows, field):
    try:
        value = sum((Decimal(row[field]) for row in rows), Decimal(0))
    except InvalidOperation as exc:
        raise ValueError(field + " contains an invalid decimal") from exc
    return format(value, "f")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Validate one QMT trade-record source run")
    parser.add_argument("run_directory", type=Path)
    args = parser.parse_args(argv)
    try:
        result = validate_daily_run(args.run_directory)
    except Exception as exc:
        print(json.dumps({"status": "VALIDATION_FAIL",
                          "error_type": type(exc).__name__,
                          "error": str(exc)}, ensure_ascii=False, sort_keys=True))
        return 1
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
