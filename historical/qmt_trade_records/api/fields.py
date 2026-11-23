"""Explicit database projections and lossless HTTP response models."""
from datetime import date, datetime, time, timezone
from decimal import Decimal
import logging
from typing import Literal

from pydantic import BaseModel, create_model

COMMON = "account_id account_type trade_date exchange_id instrument_id order_sys_id order_ref direction offset_flag price_type trade_amount commission stamp_tax transfer_fee remark source_run_id imported_at".split()
ORDER = "order_time order_status order_submit_status limit_price volume_original volume_traded volume_remaining traded_price cancel_amount error_id error_message cancel_info".split()
TRADE = "trade_id trade_time price volume".split()
COLUMNS = {"orders": COMMON + ORDER, "trades": COMMON + TRADE}
INTEGERS = set("direction offset_flag price_type order_status order_submit_status error_id".split())
DECIMALS = set("trade_amount commission stamp_tax transfer_fee limit_price volume_original volume_traded volume_remaining traded_price cancel_amount price volume".split())
RUN_COLUMNS = "run_id account_id account_type trade_date order_rows trade_rows collected_at imported_at status".split()


def encode(value):
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, time):
        return value.isoformat(timespec="seconds")
    if isinstance(value, dict):
        return {key: encode(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [encode(item) for item in value]
    return value


def record(row, table):
    result = encode(row)
    fees = [row[name] for name in ("commission", "stamp_tax", "transfer_fee")]
    if all(value is not None for value in fees):
        basis = "RECALCULATED"
    elif fees[1:] == [None, None] and (table == "trades" or fees[0] is None):
        basis = "LEGACY"
    else:
        basis = "UNKNOWN"
        logging.getLogger("qmt_trade_records.api").warning("fee_basis_unknown table=%s", table)
    result["fee_basis"] = basis
    return result


def record_model(table):
    fields = {}
    for name in COLUMNS[table]:
        annotation = int | None if name in INTEGERS else str | None if name in DECIMALS else str
        fields[name] = (annotation, ...)
    fields["fee_basis"] = (Literal["RECALCULATED", "LEGACY", "UNKNOWN"], ...)
    return create_model(table.title() + "Record", **fields)


OrderRecord = record_model("orders")
TradeRecord = record_model("trades")


class CoverageDay(BaseModel):
    trade_date: str
    state: Literal["IMPORTED", "NOT_IMPORTED", "CONFLICT"]
    run_id: str | None
    account_type: str | None
    collected_at: str | None
    imported_at: str | None
    order_rows: int | None
    trade_rows: int | None


class Meta(BaseModel):
    request_id: str
    served_at: str


class SnapshotMeta(Meta):
    snapshot_token: str
    snapshot_created_at: str
    snapshot_expires_at: str


class PageMeta(SnapshotMeta):
    returned: int
    next_cursor: str | None


class Account(BaseModel):
    account_id: str


class AccountsResponse(BaseModel):
    items: list[Account]
    meta: Meta


class CoverageResponse(BaseModel):
    coverage: list[CoverageDay]
    meta: SnapshotMeta


def response_model(table, detail=False):
    model = OrderRecord if table == "orders" else TradeRecord
    return create_model(
        table.title() + ("Detail" if detail else "Page"),
        **{"item" if detail else "items": (model if detail else list[model], ...)},
        coverage=(list[CoverageDay], ...),
        meta=(SnapshotMeta if detail else PageMeta, ...),
    )
