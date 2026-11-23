from __future__ import annotations

import importlib.util
import json
from datetime import datetime
from pathlib import Path

import pytest

from historical.qmt_trade_records.validation.validate_daily_run import (
    validate_daily_run,
)


COLLECTOR_PATH = (
    Path(__file__).parents[1] / "collection" / "daily_trade_records_collector.py"
)


class FakeObject:
    def __init__(self, **values):
        self.__dict__.update(values)


def _load_collector():
    spec = importlib.util.spec_from_file_location("daily_trade_records_collector",
                                                  COLLECTOR_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _account(account_id="10001", trade_date="20260904"):
    return FakeObject(m_strAccountID=account_id, m_strTradingDate=trade_date,
                      m_strStatus="READY")


def _order(order_id="o1", account_id="10001"):
    return FakeObject(
        m_strAccountID=account_id, m_strInsertDate="20260904",
        m_strInsertTime="93001", m_strExchangeID="SH",
        m_strInstrumentID="600000", m_strOrderSysID=order_id,
        m_strOrderRef="r1", m_nOrderStatus=56, m_nOrderSubmitStatus=51,
        m_nDirection=48, m_nOffsetFlag=48, m_nOrderPriceType=50,
        m_dLimitPrice=10.25, m_nVolumeTotalOriginal=100,
        m_nVolumeTraded=100, m_nVolumeTotal=0, m_dTradedPrice=10.25,
        m_dTradeAmount=1025.0, m_dCancelAmount=0.0, m_nErrorID=0,
        m_strErrorMsg="", m_strCancelInfo="", m_strRemark="unit-test",
        m_vendorExtension="kept",
    )


def _trade(trade_id="t1", order_id="o1", account_id="10001"):
    return FakeObject(
        m_strAccountID=account_id, m_strTradeDate="20260904",
        m_strTradeTime="93001", m_strExchangeID="SH",
        m_strInstrumentID="600000", m_strTradeID=trade_id,
        m_strOrderSysID=order_id, m_strOrderRef="r1", m_nDirection=48,
        m_nOffsetFlag=48, m_nOrderPriceType=50, m_dPrice=10.25,
        m_nVolume=100, m_dTradeAmount=1025.0, m_dCommission=0.5,
        m_strRemark="unit-test", m_vendorExtension="kept",
    )


def _query(values):
    return lambda _account, _type, data_type: values[data_type]


def test_collector_publishes_valid_run_and_normalizes_time(tmp_path: Path):
    collector = _load_collector()
    source = tmp_path / "source"
    state = tmp_path / "state"
    result = collector.collect_daily(
        _query({"ACCOUNT": [_account()], "ORDER": [_order()],
                "DEAL": [_trade()]}),
        "10001", "STOCK", str(source), str(state),
        now=datetime(2026, 9, 4, 15, 30).astimezone(),
    )

    assert result["status"] == "SUCCESS"
    run = Path(result["path"])
    report = validate_daily_run(run)
    assert report["orders"] == 1 and report["trades"] == 1
    assert report["aggregates"] == {
        "order_original_volume": "100",
        "order_traded_volume": "100",
        "trade_volume": "100",
        "trade_amount": "1025.0",
    }
    orders = (run / "orders.csv").read_text(encoding="utf-8")
    trades = (run / "trades.csv").read_text(encoding="utf-8")
    assert "093001" in orders and "093001" in trades
    assert "m_vendorExtension" in orders and "m_vendorExtension" in trades
    ledger = json.loads((state / "account_id=10001" / "ledger.json").read_text())
    assert ledger["last_success_trade_date"] == "20260904"


def test_collector_publishes_empty_success_batch(tmp_path: Path):
    collector = _load_collector()
    result = collector.collect_daily(
        _query({"ACCOUNT": [_account()], "ORDER": [], "DEAL": []}),
        "10001", "STOCK", str(tmp_path / "source"), str(tmp_path / "state"),
        now=datetime(2026, 9, 4, 16, 0).astimezone(),
    )
    report = validate_daily_run(Path(result["path"]))
    assert report["orders"] == 0 and report["trades"] == 0
    assert report["aggregates"]["trade_amount"] == "0"


def test_acceptance_smoke_is_sealed_and_identified(tmp_path: Path):
    collector = _load_collector()
    result = collector.collect_daily(
        _query({"ACCOUNT": [_account()], "ORDER": [_order()],
                "DEAL": [_trade()]}),
        "10001", "STOCK", str(tmp_path / "acceptance-source"),
        str(tmp_path / "acceptance-state"),
        now=datetime(2026, 9, 4, 10, 30).astimezone(),
        acceptance_smoke=True,
    )
    report = validate_daily_run(Path(result["path"]))
    manifest = json.loads(
        (Path(result["path"]) / "manifest.json").read_text(encoding="utf-8"))
    assert result["acceptance_smoke"] is True
    assert report["acceptance_smoke"] is True
    assert manifest["acceptance_smoke"] is True
    assert result["run_id"].startswith("acceptance_trade_records_")


def test_init_rejects_production_and_smoke_together():
    collector = _load_collector()
    collector.PRODUCTION_ENABLED = True
    collector.ACCEPTANCE_SMOKE = True
    with pytest.raises(RuntimeError, match="cannot both be enabled"):
        collector.init(object())


def test_production_start_reports_schedule_without_early_collection(monkeypatch, capsys):
    collector = _load_collector()
    collector.PRODUCTION_ENABLED = True
    collector.account = "10001"

    class Morning(datetime):
        @classmethod
        def now(cls):
            return cls(2026, 9, 4, 13, 0)

    monkeypatch.setattr(collector.dt, "datetime", Morning)
    monkeypatch.setattr(collector, "daily_schedule_callback",
                        lambda *_: pytest.fail("must not collect before 15:30"))
    collector.after_init(object())
    output = capsys.readouterr().out
    assert "PRODUCTION_STARTED account_id=10001" in output
    assert "collection_time=15:30 retry_time=16:00" in output


def test_acceptance_after_init_reports_success(monkeypatch, capsys):
    collector = _load_collector()
    collector.ACCEPTANCE_SMOKE = True
    collector.account = "10001"
    collector.accountType = "STOCK"
    collector.get_trade_detail_data = object()
    monkeypatch.setattr(
        collector,
        "collect_daily",
        lambda *_args, **_kwargs: {
            "status": "SUCCESS",
            "trade_date": "20260904",
            "orders": 1,
            "trades": 2,
            "path": r"D:\acceptance\run",
        },
    )
    collector.after_init(object())
    output = capsys.readouterr().out
    assert "QMT_TRADE_RECORDS_ACCEPTANCE_SMOKE_COMPLETE" in output
    assert "status=SUCCESS" in output
    assert "orders=1 trades=2" in output


def test_reporter_logs_failure_before_reraising(capsys):
    collector = _load_collector()

    def fail():
        raise ValueError("broken")

    with pytest.raises(ValueError, match="broken"):
        collector._run_and_report("ACCEPTANCE_SMOKE", fail)
    output = capsys.readouterr().out
    assert "QMT_TRADE_RECORDS_ACCEPTANCE_SMOKE_FAILED" in output
    assert "error_type=ValueError error=broken" in output


def test_collector_is_idempotent_after_success(tmp_path: Path):
    collector = _load_collector()
    calls = []

    def query(*args):
        calls.append(args)
        return [_account()]

    state = tmp_path / "state"
    values = {"ACCOUNT": [_account()], "ORDER": [], "DEAL": []}
    collector.collect_daily(
        _query(values), "10001", "STOCK", str(tmp_path / "source"), str(state),
        now=datetime(2026, 9, 4, 15, 30).astimezone())
    result = collector.collect_daily(
        query, "10001", "STOCK", str(tmp_path / "source"), str(state),
        now=datetime(2026, 9, 4, 16, 0).astimezone())
    assert result["status"] == "ALREADY_SUCCESS"
    assert result["orders"] == 0 and result["trades"] == 0
    assert Path(result["path"]).is_dir()
    assert calls == []


def test_collector_recovers_ledger_from_sealed_success(tmp_path: Path):
    collector = _load_collector()
    source = tmp_path / "source"
    state = tmp_path / "state"
    values = {"ACCOUNT": [_account()], "ORDER": [], "DEAL": []}
    first = collector.collect_daily(
        _query(values), "10001", "STOCK", str(source), str(state),
        now=datetime(2026, 9, 4, 15, 30).astimezone())
    (state / "account_id=10001" / "ledger.json").unlink()
    calls = []

    def query(*args):
        calls.append(args)

    recovered = collector.collect_daily(
        query, "10001", "STOCK", str(source), str(state),
        now=datetime(2026, 9, 4, 16, 0).astimezone())
    assert recovered["status"] == "ALREADY_SUCCESS"
    assert recovered["recovered_ledger"] is True
    assert recovered["run_id"] == first["run_id"]
    assert calls == []
    assert (state / "account_id=10001" / "ledger.json").is_file()


def test_collector_waits_when_qmt_trading_date_is_not_today(tmp_path: Path):
    collector = _load_collector()
    result = collector.collect_daily(
        _query({"ACCOUNT": [_account(trade_date="20260903")]}),
        "10001", "STOCK", str(tmp_path / "source"), str(tmp_path / "state"),
        now=datetime(2026, 9, 4, 15, 30).astimezone())
    assert result["status"] == "NOT_CURRENT_TRADING_DATE"
    assert not (tmp_path / "source").exists()


def test_collector_rejects_duplicate_business_key(tmp_path: Path):
    collector = _load_collector()
    with pytest.raises(ValueError, match="duplicate order business key"):
        collector.collect_daily(
            _query({"ACCOUNT": [_account()],
                    "ORDER": [_order(), _order()], "DEAL": []}),
            "10001", "STOCK", str(tmp_path / "source"), str(tmp_path / "state"),
            now=datetime(2026, 9, 4, 15, 30).astimezone())


def test_collector_rejects_record_from_another_account(tmp_path: Path):
    collector = _load_collector()
    with pytest.raises(ValueError, match="account identity mismatch"):
        collector.collect_daily(
            _query({"ACCOUNT": [_account()],
                    "ORDER": [_order(account_id="other")], "DEAL": []}),
            "10001", "STOCK", str(tmp_path / "source"), str(tmp_path / "state"),
            now=datetime(2026, 9, 4, 15, 30).astimezone())


def test_validator_rejects_tampered_csv(tmp_path: Path):
    collector = _load_collector()
    result = collector.collect_daily(
        _query({"ACCOUNT": [_account()], "ORDER": [_order()], "DEAL": []}),
        "10001", "STOCK", str(tmp_path / "source"), str(tmp_path / "state"),
        now=datetime(2026, 9, 4, 15, 30).astimezone())
    orders = Path(result["path"]) / "orders.csv"
    orders.write_bytes(orders.read_bytes() + b" ")
    with pytest.raises(ValueError, match="inventory mismatch|SHA-256 mismatch"):
        validate_daily_run(Path(result["path"]))
