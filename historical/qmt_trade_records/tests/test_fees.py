from decimal import Decimal as D
import json

import pytest

from historical.qmt_trade_records.importer.fees import (
    FeeRule, calculate_fees, money, rule_key, security_type,
)


def sample(amounts, *, code="688126", exchange="SH", side="49", account="18886101811"):
    common = dict(account_id=account, trade_date="20260904", exchange_id=exchange,
                  instrument_id=code, order_sys_id="order1", offset_flag=side,
                  direction="48", raw_json='{"m_dCommission":99,"m_vendorExtension":"kept"}')
    fills = [dict(common, trade_id=str(i), trade_time="093001", volume="1",
                  trade_amount=str(amount), commission="999") for i, amount in enumerate(amounts)]
    order = dict(common, volume_traded=str(len(fills)),
                 trade_amount=str(sum(map(D, amounts), D(0))))
    market = security_type(exchange, code)
    commission = "0.00005" if market == "ETF" else "0.0003" if exchange == "BJ" else (
        "0.00008" if account == "18886101811" else "0.0000854")
    rule = FeeRule(D(commission), D(5), D("0.0005") if side == "49" and market == "STOCK" else D(0),
                   D("0.00001") if exchange == "SH" and market == "STOCK" else D(0))
    return [order], fills, {rule_key(order): rule}


def test_real_16597_split_and_original_commission_removed():
    args = sample(["14226", "2371"])
    orders, trades = calculate_fees(*args)
    assert [t["transfer_fee"] for t in trades] == [D("0.14"), D("0.02")]
    assert (orders[0]["commission"], orders[0]["stamp_tax"], orders[0]["transfer_fee"]) == (
        D("5.00"), D("8.30"), D("0.16"))
    assert sum(t["commission"] for t in trades) == D(5)
    assert all(json.loads(r["raw_json"]) == {"m_vendorExtension": "kept"} for r in orders + trades)
    assert args[1][0]["commission"] == "999"  # evidence not mutated


@pytest.mark.parametrize("account,expected", [("18886101811", "8.00"), ("18885365763", "8.54"),
                                              ("8885753611", "8.54"), ("8890018561", "8.54")])
def test_account_rates(account, expected):
    orders, _ = calculate_fees(*sample(["100000"], account=account, side="48"))
    assert orders[0]["commission"] == D(expected)
    assert orders[0]["stamp_tax"] == 0


def test_beijing_binary_float_amount():
    orders, _ = calculate_fees(*sample(["53296.920000000006"], exchange="BJ", code="920189"))
    assert (orders[0]["commission"], orders[0]["stamp_tax"], orders[0]["transfer_fee"]) == (
        D("15.99"), D("26.65"), D(0))


@pytest.mark.parametrize("exchange,code", [("SH", "510300"), ("SZ", "159915")])
def test_etf_no_stamp_or_transfer(exchange, code):
    orders, _ = calculate_fees(*sample(["200000"], exchange=exchange, code=code))
    assert (orders[0]["commission"], orders[0]["stamp_tax"], orders[0]["transfer_fee"]) == (D(10), D(0), D(0))


def test_zero_fill_no_minimum_or_rate_needed():
    orders, trades, _ = sample([])
    actual, _ = calculate_fees(orders, trades, {})
    assert actual[0]["commission"] == actual[0]["stamp_tax"] == actual[0]["transfer_fee"] == 0


def test_many_fills_allocation_is_nonnegative_and_exact():
    orders, trades = calculate_fees(*sample(["1"] * 900))
    assert sum(t["commission"] for t in trades) == orders[0]["commission"] == D(5)
    assert min(t["commission"] for t in trades) >= 0


def test_missing_config_fails():
    orders, trades, _ = sample(["100"])
    with pytest.raises(ValueError, match="missing enabled fee rule"):
        calculate_fees(orders, trades, {})


@pytest.mark.parametrize("field,value,error", [("order_sys_id", "missing", "no matching"),
                                             ("volume", "2", "volume mismatch"),
                                             ("offset_flag", "48", "side mismatch")])
def test_mismatched_fills_fail(field, value, error):
    orders, trades, rules = sample(["100"])
    trades[0][field] = value
    with pytest.raises(ValueError, match=error):
        calculate_fees(orders, trades, rules)


def test_explicit_half_up_not_bankers_rounding():
    assert money("0.005") == D("0.01")
    assert money("0.025") == D("0.03")


def test_order_rounded_average_amount_is_not_fee_basis():
    orders, trades, rules = sample(["13822.38", "97890.92"], exchange="BJ", code="920181", side="48")
    orders[0]["trade_amount"] = "111713.59999999999"
    actual, _ = calculate_fees(orders, trades, rules)
    assert actual[0]["commission"] == D("33.51")


@pytest.mark.parametrize("exchange,code", [("SH", "501001"), ("SH", "204001"), ("SZ", "123001")])
def test_unsupported_product_not_silently_stock(exchange, code):
    with pytest.raises(ValueError, match="unsupported instrument"):
        security_type(exchange, code)
