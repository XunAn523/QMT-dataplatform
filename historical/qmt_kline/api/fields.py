"""Public K-line fields and lossless JSON conversion."""
from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from pydantic import BaseModel, create_model

SHANGHAI = ZoneInfo("Asia/Shanghai")

PUBLIC_COLUMNS = (
    "symbol", "provider_symbol", "exchange", "period", "adjustment",
    "trade_date", "bar_time", "open", "high", "low", "close",
    "pre_close", "volume", "amount", "open_interest",
    "settlement_price", "suspend_flag", "is_final", "quality_status",
)
DECIMAL_COLUMNS = {
    "open", "high", "low", "close", "pre_close", "amount",
    "settlement_price",
}


def _bar_time(value: object) -> str:
    if isinstance(value, datetime):
        parsed = value.replace(tzinfo=SHANGHAI) if value.tzinfo is None else value.astimezone(SHANGHAI)
    elif isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace(" ", "T"))
        parsed = parsed.replace(tzinfo=SHANGHAI) if parsed.tzinfo is None else parsed.astimezone(SHANGHAI)
    else:
        raise ValueError("bar_time has an unsupported type")
    return parsed.isoformat(timespec="seconds")


def record(row: dict[str, object]) -> dict[str, object]:
    result: dict[str, object] = {}
    for name in PUBLIC_COLUMNS:
        value = row[name]
        if name in DECIMAL_COLUMNS:
            if isinstance(value, Decimal):
                result[name] = format(value, "f")
            elif isinstance(value, (str, int)) and not isinstance(value, bool):
                result[name] = str(value)
            else:
                raise ValueError(f"{name} is not a lossless decimal value")
        elif name == "bar_time":
            result[name] = _bar_time(value)
        elif isinstance(value, date):
            result[name] = value.isoformat()
        else:
            result[name] = value
    return result


class Meta(BaseModel):
    request_id: str
    served_at: str


class SnapshotMeta(Meta):
    snapshot_token: str
    snapshot_created_at: str
    snapshot_expires_at: str
    returned: int
    next_cursor: str | None


class Route(BaseModel):
    period: str
    adjustment: str


class RoutesResponse(BaseModel):
    items: list[Route]
    meta: Meta


class CoverageDay(BaseModel):
    trade_date: str
    row_count: int


_record_fields = {}
for _name in PUBLIC_COLUMNS:
    if _name in DECIMAL_COLUMNS:
        _type = str
    elif _name in {"volume", "open_interest", "suspend_flag", "is_final"}:
        _type = int
    else:
        _type = str
    _record_fields[_name] = (_type, ...)
BarRecord = create_model("BarRecord", **_record_fields)


class BarsResponse(BaseModel):
    items: list[BarRecord]
    coverage: list[CoverageDay]
    meta: SnapshotMeta


class DetailResponse(BaseModel):
    item: BarRecord
    meta: Meta


class Bar(BaseModel):
    symbol: str
    provider_symbol: str
    exchange: str
    period: str
    adjustment: str
    trade_date: str
    bar_time: str
    open: str
    high: str
    low: str
    close: str
    pre_close: str
    volume: int
    amount: str
    open_interest: int
    settlement_price: str
    suspend_flag: int
    is_final: int
    quality_status: str


class CoverageDay(BaseModel):
    trade_date: str
    row_count: int


class Meta(BaseModel):
    request_id: str
    served_at: str


class PageMeta(Meta):
    snapshot_token: str
    snapshot_created_at: str
    snapshot_expires_at: str
    returned: int
    next_cursor: str | None


class BarsResponse(BaseModel):
    items: list[Bar]
    coverage: list[CoverageDay]
    meta: PageMeta


class DetailResponse(BaseModel):
    item: Bar
    meta: Meta


class Route(BaseModel):
    period: str
    adjustment: str


class RoutesResponse(BaseModel):
    items: list[Route]
    meta: Meta
