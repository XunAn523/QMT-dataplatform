"""Post-close fees. Source CSVs remain untouched; only database rows are changed."""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP, localcontext
import json
import re

from ..contracts.source_contract import ORDER_KEY

CENT = Decimal("0.01")
ZERO = Decimal("0.00")
FEE_COLUMNS = ("commission", "stamp_tax", "transfer_fee")


def money(value):
    return Decimal(str(value)).quantize(CENT, rounding=ROUND_HALF_UP)


@dataclass(frozen=True)
class FeeRule:
    commission_rate: Decimal
    minimum_commission: Decimal
    stamp_rate: Decimal
    transfer_rate: Decimal

    def __post_init__(self):
        for value in (self.commission_rate, self.minimum_commission,
                      self.stamp_rate, self.transfer_rate):
            if not value.is_finite() or value < 0:
                raise ValueError("invalid fee rule")


def security_type(exchange, code):
    # Deliberately exclude LOFs, REITs, bonds, repos and subscription codes.
    if not re.fullmatch(r"[0-9]{6}", code):
        raise ValueError("unsupported instrument for fees")
    if ((exchange == "SH" and code.startswith(("600", "601", "603", "605", "688", "689")))
            or (exchange == "SZ" and code.startswith(("000", "001", "002", "003", "300", "301")))
            or (exchange == "BJ" and code.startswith(("4", "8", "92")))):
        return "STOCK"
    if ((exchange == "SH" and code.startswith(("51", "56", "58")))
            or (exchange == "SZ" and code.startswith("159"))):
        return "ETF"
    raise ValueError("unsupported instrument for fees: " + exchange + "/" + code)


def rule_key(row):
    side = {"48": "BUY", "49": "SELL"}.get(str(row["offset_flag"]))
    if side is None:
        raise ValueError("unsupported stock offset_flag for fees")
    return (row["account_id"], row["exchange_id"],
            security_type(row["exchange_id"], row["instrument_id"]), side)


def load_rules(cursor, account_id):
    cursor.execute(
        "SELECT account_id, exchange_id, security_type, direction, "
        "commission_rate, minimum_commission, stamp_rate, transfer_rate "
        "FROM qmt_trade_records.fee_rules WHERE account_id = %s AND enabled",
        (account_id,),
    )
    return {tuple(row[:4]): FeeRule(*(Decimal(str(v)) for v in row[4:]))
            for row in cursor.fetchall()}


def _clean_raw(value):
    if isinstance(value, dict):
        return {k: _clean_raw(v) for k, v in value.items()
                if not any(term in k.lower() for term in ("commission", "comission", "comssion"))}
    if isinstance(value, list):
        return [_clean_raw(v) for v in value]
    return value


def calculate_fees(orders, trades, rules):
    """Return copies, preserving original records and raw evidence on disk."""
    with localcontext() as context:
        context.prec = 40
        return _calculate(orders, trades, rules)


def _calculate(orders, trades, rules):
    orders, trades = [dict(r) for r in orders], [dict(r) for r in trades]
    by_order = {}
    for order in orders:
        key = tuple(order[k] for k in ORDER_KEY)
        if key in by_order:
            raise ValueError("duplicate fee order key")
        by_order[key] = order
    groups = defaultdict(list)
    for trade in trades:
        key = tuple(trade[k] for k in ORDER_KEY)
        if key not in by_order:
            raise ValueError("trade has no matching fee order")
        groups[key].append(trade)
    for key, order in by_order.items():
        fills = sorted(groups[key], key=lambda r: (r["trade_time"], r["trade_id"]))
        for name in FEE_COLUMNS:
            order[name] = ZERO
        if sum((Decimal(t["volume"]) for t in fills), Decimal(0)) != Decimal(order["volume_traded"]):
            raise ValueError("fee order/trade volume mismatch")
        if not fills:
            continue
        fee_key = rule_key(order)
        if fee_key not in rules:
            raise ValueError("missing enabled fee rule: " + repr(fee_key))
        rule = rules[fee_key]
        amounts = []
        for trade in fills:
            if trade["instrument_id"] != order["instrument_id"] or rule_key(trade) != fee_key:
                raise ValueError("fee order/trade instrument or side mismatch")
            # QMT serializes binary floats, e.g. 53296.920000000006.
            amount = money(trade["trade_amount"])
            if not amount.is_finite() or amount <= 0 or Decimal(trade["volume"]) <= 0:
                raise ValueError("invalid executed amount or volume")
            amounts.append(amount)
        total = sum(amounts, ZERO)
        # ORDER.m_dTradeAmount can use a rounded average price (real QMT data).
        # Fees therefore use the sum of DEAL amounts, not the order amount.
        order["commission"] = money(max(total * rule.commission_rate, rule.minimum_commission))
        # Cumulative rounding avoids a negative final allocation with many tiny fills.
        cumulative, allocated = ZERO, ZERO
        for trade, amount in zip(fills, amounts):
            cumulative += amount
            target = money(order["commission"] * cumulative / total)
            trade["commission"] = target - allocated
            allocated = target
            trade["stamp_tax"] = money(amount * rule.stamp_rate)
            trade["transfer_fee"] = money(amount * rule.transfer_rate)
            order["stamp_tax"] += trade["stamp_tax"]
            order["transfer_fee"] += trade["transfer_fee"]
    for row in orders + trades:
        row["raw_json"] = json.dumps(_clean_raw(json.loads(row["raw_json"])), ensure_ascii=False)
    return orders, trades
