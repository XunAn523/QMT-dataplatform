from __future__ import annotations

import importlib.util
from datetime import datetime
from pathlib import Path

import pytest

from historical.qmt_trade_records.contracts.probe_contract import (
    validate_probe_document,
)
from historical.qmt_trade_records.validation.validate_probe import (
    validate_probe_directory,
)


PROBE_PATH = Path(__file__).parents[1] / "collection" / "qmt_trade_detail_probe.py"


class FakeObject:
    def __init__(self, **values):
        self.__dict__.update(values)

    def ignored_method(self):
        return None


def _load_probe():
    spec = importlib.util.spec_from_file_location("qmt_trade_detail_probe", PROBE_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_probe_queries_all_types_and_publishes_sealed_evidence(tmp_path: Path):
    probe = _load_probe()
    calls = []
    values = {
        "ACCOUNT": [FakeObject(m_strAccountID="10001", m_dAvailable=12.5)],
        "ORDER": [FakeObject(m_strOrderSysID="o-1", m_nVolumeTotalOriginal=100)],
        "DEAL": [FakeObject(m_strTradeID="t-1", m_dPrice=10.25, m_blob=b"abc")],
    }

    def query(account_id, account_type, data_type):
        calls.append((account_id, account_type, data_type))
        return values[data_type]

    result = probe.run_probe(
        query, "10001", "stock", str(tmp_path),
        now=datetime(2026, 9, 4, 16, 0, 0).astimezone())

    assert calls == [
        ("10001", "STOCK", "ACCOUNT"),
        ("10001", "STOCK", "ORDER"),
        ("10001", "STOCK", "DEAL"),
    ]
    run = Path(result["path"])
    assert (run / "PROBE_COMPLETE").is_file()
    assert not list(tmp_path.glob("*.staging"))
    report = validate_probe_directory(run)
    assert report["status"] == "VALIDATION_PASS"
    assert report["counts"] == {"ACCOUNT": 1, "ORDER": 1, "DEAL": 1}
    assert report["account_id"] == "10001"
    assert run.parent.name == "account_id=10001"


def test_probe_rejects_missing_logged_in_account(tmp_path: Path):
    probe = _load_probe()

    with pytest.raises(RuntimeError, match="logged-in account"):
        probe.run_probe(
            lambda *_args: [], "10001", "STOCK", str(tmp_path))


def test_probe_rejects_none_query_result(tmp_path: Path):
    probe = _load_probe()

    with pytest.raises(RuntimeError, match="returned None"):
        probe.run_probe(
            lambda *_args: None, "10001", "STOCK", str(tmp_path))


def test_probe_contract_rejects_unexpected_query_set():
    document = {
        "contract": "qmt_trade_detail_probe_v1",
        "account_id": "10001",
        "account_type": "STOCK",
        "queries": {},
    }
    with pytest.raises(ValueError, match="ACCOUNT, ORDER, and DEAL"):
        validate_probe_document(document)


def test_validator_rejects_tampered_probe(tmp_path: Path):
    probe = _load_probe()
    values = {
        "ACCOUNT": [FakeObject(m_strAccountID="10001")],
        "ORDER": [],
        "DEAL": [],
    }
    result = probe.run_probe(
        lambda _account, _type, data_type: values[data_type],
        "10001", "STOCK", str(tmp_path))
    evidence = Path(result["path"]) / "probe.json"
    evidence.write_bytes(evidence.read_bytes() + b" ")

    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        validate_probe_directory(Path(result["path"]))


def test_probe_rejects_account_identity_mismatch(tmp_path: Path):
    probe = _load_probe()
    values = {
        "ACCOUNT": [FakeObject(m_strAccountID="other")],
        "ORDER": [],
        "DEAL": [],
    }

    with pytest.raises(RuntimeError, match="identity does not match"):
        probe.run_probe(
            lambda _account, _type, data_type: values[data_type],
            "10001", "STOCK", str(tmp_path))


def test_probe_requires_qmt_injected_account_values():
    probe = _load_probe()
    with pytest.raises(RuntimeError, match="was not injected"):
        probe._injected("account")
