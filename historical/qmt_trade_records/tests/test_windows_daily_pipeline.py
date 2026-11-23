from __future__ import annotations

from datetime import datetime
from pathlib import Path

from historical.qmt_trade_records.delivery import windows_daily_pipeline as pipeline


def _config(tmp_path: Path):
    known_hosts = tmp_path / "known_hosts"
    known_hosts.write_text("key", encoding="utf-8")
    return pipeline.SftpConfig(
        host="linux", port=22, username="qmt",
        remote_root="/srv/qmt_trade_records/incoming",
        known_hosts=known_hosts, private_key=None, password="secret",
        private_key_passphrase=None, use_agent=False,
    )


def test_production_runner_and_cli_use_one_minute_polling(tmp_path, monkeypatch):
    runner = Path(__file__).parents[3] / "deploy/historical/qmt_trade_records/windows/run_daily_pipeline.ps1"
    text = runner.read_text(encoding="utf-8")
    assert '\"--poll-seconds\", \"60\"' in text
    assert '\"--collection-deadline\", \"15:35\"' in text
    assert '\"--pipeline-deadline\", \"18:00\"' in text
    assert '\"--alert-deadline\", \"16:05\"' in text
    observed = []
    monkeypatch.setattr(pipeline, "config_from_environment", lambda _: _config(tmp_path))
    monkeypatch.setattr(pipeline, "ack_root_from_environment", lambda _: "/acks")
    monkeypatch.setattr(pipeline, "notify", lambda *args: None)
    monkeypatch.setattr(pipeline, "_all_acknowledged", lambda *args: True)

    def run(*args, **kwargs):
        observed.append(kwargs["poll_seconds"])
        return {"accounts": []}

    monkeypatch.setattr(pipeline, "run_pipeline", run)
    assert pipeline.main(["--account-id", "10001"], environ={}) == 0
    assert observed == [60.0]


def _monitor_report():
    return {
        "expected_accounts": 2,
        "counts": {"READY": 2, "WAITING": 0, "FAILED": 0},
        "accounts": [
            {"account_id": "10001", "status": "READY"},
            {"account_id": "10002", "status": "READY"},
        ],
    }


def test_cycle_sends_each_ready_item_independently(tmp_path: Path, monkeypatch):
    ready = tmp_path / "queue" / "ready"
    first = ready / "account_id=10001" / "trade_date=20260904" / "a.json"
    second = ready / "account_id=10002" / "trade_date=20260904" / "b.json"
    first.parent.mkdir(parents=True)
    second.parent.mkdir(parents=True)
    first.write_text("{}", encoding="utf-8")
    second.write_text("{}", encoding="utf-8")
    monkeypatch.setattr(pipeline, "poll_once", lambda *args, **kwargs: _monitor_report())
    attempted = []

    def publish(_root, item, _config):
        attempted.append(item)
        if item == first:
            raise OSError("first account network failure")
        return {"status": "SFTP_PUBLISHED", "queue_item": str(item)}

    report = pipeline.run_cycle(
        tmp_path / "source", tmp_path / "queue", ["10001", "10002"],
        "20260904", deadline_passed=False, config=_config(tmp_path),
        remote_ack_root="/srv/qmt_trade_records/acks",
        now=datetime(2026, 9, 4, 15, 30).astimezone(), item_publisher=publish,
        ack_receiver=lambda *args: {"status": "PASS", "results": []},
    )

    assert attempted == [first, second]
    assert [item["status"] for item in report["deliveries"]] == [
        "SFTP_FAILED", "SFTP_PUBLISHED"
    ]
