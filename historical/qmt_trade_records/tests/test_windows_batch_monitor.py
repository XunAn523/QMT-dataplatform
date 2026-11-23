from __future__ import annotations

from pathlib import Path

from historical.qmt_trade_records.delivery import windows_batch_monitor as monitor


def _completed(root: Path, account_id: str = "10001") -> Path:
    run = (
        root / ("account_id=" + account_id) / "completed"
        / "trade_date=20260904" / "trade_records_test"
    )
    run.mkdir(parents=True)
    (run / "SUCCESS").write_text("\n", encoding="ascii")
    return run


def _pass_report(account_id: str = "10001", *, smoke: bool = False) -> dict:
    return {
        "run_id": "trade_records_test",
        "account_id": account_id,
        "trade_date": "20260904",
        "acceptance_smoke": smoke,
        "orders": 12,
        "trades": 14,
        "manifest_sha256": "a" * 64,
    }


def test_validated_success_is_ready(tmp_path: Path, monkeypatch):
    run = _completed(tmp_path)
    monkeypatch.setattr(monitor, "validate_daily_run", lambda path: _pass_report())

    report = monitor.inspect_accounts(
        tmp_path, ["10001"], "20260904", deadline_passed=False
    )

    assert report["counts"] == {"READY": 1, "WAITING": 0, "FAILED": 0}
    assert report["accounts"][0] == {
        "account_id": "10001",
        "status": "READY",
        "reason": "VALIDATED_SUCCESS",
        "run_id": "trade_records_test",
        "path": str(run),
        "orders": 12,
        "trades": 14,
        "manifest_sha256": "a" * 64,
    }


def test_success_with_invalid_files_is_failed(tmp_path: Path, monkeypatch):
    _completed(tmp_path)

    def reject(_path):
        raise ValueError("trades.csv SHA-256 mismatch")

    monkeypatch.setattr(monitor, "validate_daily_run", reject)
    result = monitor.inspect_accounts(
        tmp_path, ["10001"], "20260904", deadline_passed=False
    )["accounts"][0]

    assert result["status"] == "FAILED"
    assert result["reason"] == "VALIDATION_FAILED"
    assert result["validation_errors"][0]["error"] == "trades.csv SHA-256 mismatch"


def test_missing_batch_waits_before_deadline_and_times_out_after(tmp_path: Path):
    waiting = monitor.inspect_accounts(
        tmp_path, ["10001"], "20260904", deadline_passed=False
    )["accounts"][0]
    timed_out = monitor.inspect_accounts(
        tmp_path, ["10001"], "20260904", deadline_passed=True
    )["accounts"][0]

    assert waiting == {
        "account_id": "10001", "status": "WAITING", "reason": "NOT_COMPLETED"
    }
    assert timed_out == {
        "account_id": "10001", "status": "FAILED", "reason": "COLLECTION_TIMEOUT"
    }


def test_failed_staging_is_reported(tmp_path: Path):
    failed = (
        tmp_path / "account_id=10001" / "failed" / "trade_date=20260904"
        / "trade_records_failed"
    )
    failed.mkdir(parents=True)

    result = monitor.inspect_accounts(
        tmp_path, ["10001"], "20260904", deadline_passed=False
    )["accounts"][0]

    assert result["status"] == "FAILED"
    assert result["reason"] == "COLLECTION_FAILED"


def test_acceptance_smoke_is_not_deliverable(tmp_path: Path, monkeypatch):
    _completed(tmp_path)
    monkeypatch.setattr(
        monitor, "validate_daily_run", lambda path: _pass_report(smoke=True)
    )

    result = monitor.inspect_accounts(
        tmp_path, ["10001"], "20260904", deadline_passed=False
    )["accounts"][0]

    assert result["status"] == "FAILED"
    assert "acceptance smoke" in result["validation_errors"][0]["error"]


def test_accounts_are_independent(tmp_path: Path, monkeypatch):
    _completed(tmp_path, "10001")
    monkeypatch.setattr(
        monitor, "validate_daily_run", lambda path: _pass_report("10001")
    )

    report = monitor.inspect_accounts(
        tmp_path, ["10001", "10002"], "20260904", deadline_passed=False
    )

    assert report["counts"] == {"READY": 1, "WAITING": 1, "FAILED": 0}
    assert [item["status"] for item in report["accounts"]] == ["READY", "WAITING"]
