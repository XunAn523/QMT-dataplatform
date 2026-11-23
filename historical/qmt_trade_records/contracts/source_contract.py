from __future__ import annotations

import re
from typing import Any, Mapping


SOURCE_CONTRACT = "qmt_trade_records_source_v1"
ACCOUNT_TYPES = {
    "FUTURE",
    "STOCK",
    "CREDIT",
    "HUGANGTONG",
    "SHENGANGTONG",
    "STOCK_OPTION",
}
ORDER_COLUMNS = (
    "account_id",
    "account_type",
    "trade_date",
    "exchange_id",
    "instrument_id",
    "order_sys_id",
    "order_ref",
    "order_time",
    "order_status",
    "order_submit_status",
    "direction",
    "offset_flag",
    "price_type",
    "limit_price",
    "volume_original",
    "volume_traded",
    "volume_remaining",
    "traded_price",
    "trade_amount",
    "cancel_amount",
    "error_id",
    "error_message",
    "cancel_info",
    "remark",
    "raw_json",
)
TRADE_COLUMNS = (
    "account_id",
    "account_type",
    "trade_date",
    "exchange_id",
    "instrument_id",
    "trade_id",
    "order_sys_id",
    "order_ref",
    "trade_time",
    "direction",
    "offset_flag",
    "price_type",
    "price",
    "volume",
    "trade_amount",
    "commission",
    "remark",
    "raw_json",
)
ORDER_KEY = ("account_id", "trade_date", "exchange_id", "order_sys_id")
TRADE_KEY = ("account_id", "trade_date", "exchange_id", "trade_id")

_ACCOUNT_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_DATE = re.compile(r"^[0-9]{8}$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


def validate_source_manifest(value: Mapping[str, Any]) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise ValueError("source manifest must be an object")
    if value.get("contract") != SOURCE_CONTRACT or value.get("schema_version") != 1:
        raise ValueError("source manifest contract is invalid")
    if not _valid_text(value.get("run_id")):
        raise ValueError("run_id is invalid")
    if not isinstance(value.get("account_id"), str) or not _ACCOUNT_ID.fullmatch(
        value["account_id"]
    ):
        raise ValueError("account_id is invalid")
    if value.get("account_type") not in ACCOUNT_TYPES:
        raise ValueError("account_type is invalid")
    if not isinstance(value.get("acceptance_smoke"), bool):
        raise ValueError("acceptance_smoke must be boolean")
    if not isinstance(value.get("trade_date"), str) or not _DATE.fullmatch(
        value["trade_date"]
    ):
        raise ValueError("trade_date is invalid")

    files = value.get("files")
    if not isinstance(files, Mapping) or set(files) != {"orders", "trades"}:
        raise ValueError("manifest files must contain orders and trades")
    _validate_file(files["orders"], "orders.csv", ORDER_COLUMNS)
    _validate_file(files["trades"], "trades.csv", TRADE_COLUMNS)

    aggregates = value.get("aggregates")
    required = {
        "order_original_volume",
        "order_traded_volume",
        "trade_volume",
        "trade_amount",
    }
    if not isinstance(aggregates, Mapping) or set(aggregates) != required:
        raise ValueError("manifest aggregates are invalid")
    if any(not isinstance(aggregates[name], str) for name in required):
        raise ValueError("manifest aggregate must be a decimal string")
    return dict(value)


def _validate_file(value: Any, name: str, columns: tuple[str, ...]) -> None:
    if not isinstance(value, Mapping) or value.get("name") != name:
        raise ValueError(name + " manifest entry is invalid")
    if value.get("columns") != list(columns):
        raise ValueError(name + " columns do not match the source contract")
    rows = value.get("rows")
    size = value.get("bytes")
    digest = value.get("sha256")
    fields = value.get("source_fields")
    if not isinstance(rows, int) or isinstance(rows, bool) or rows < 0:
        raise ValueError(name + " row count is invalid")
    if not isinstance(size, int) or isinstance(size, bool) or size < 0:
        raise ValueError(name + " byte count is invalid")
    if not isinstance(digest, str) or not _SHA256.fullmatch(digest):
        raise ValueError(name + " SHA-256 is invalid")
    if not isinstance(fields, list) or fields != sorted(set(fields)):
        raise ValueError(name + " source fields must be sorted and unique")
    if any(not isinstance(field, str) or not field.startswith("m_") for field in fields):
        raise ValueError(name + " contains an invalid source field")


def _valid_text(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())
