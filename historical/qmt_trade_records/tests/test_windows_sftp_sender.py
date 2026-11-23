from __future__ import annotations

from pathlib import Path

import pytest

from historical.qmt_trade_records.delivery import windows_sftp_sender as sender


class Closable:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


def _config(tmp_path: Path) -> sender.SftpConfig:
    known_hosts = tmp_path / "known_hosts"
    known_hosts.write_text("host key", encoding="utf-8")
    return sender.SftpConfig(
        host="linux.example",
        port=22,
        username="qmt",
        remote_root="/srv/qmt_trade_records/incoming",
        known_hosts=known_hosts,
        private_key=None,
        password="secret",
        private_key_passphrase=None,
        use_agent=False,
    )


def _queue_item(root: Path, account_id: str = "10001") -> Path:
    path = (
        root / "ready" / ("account_id=" + account_id)
        / "trade_date=20260904" / ("run_" + account_id + ".json")
    )
    path.parent.mkdir(parents=True)
    path.write_text("{}", encoding="utf-8")
    return path


def test_publish_next_moves_only_sent_account_to_published(tmp_path: Path):
    first = _queue_item(tmp_path, "10001")
    second = _queue_item(tmp_path, "10002")
    ssh, sftp = Closable(), Closable()

    class Publisher:
        def __init__(self, client, root):
            assert client is sftp
            assert root == "/srv/qmt_trade_records/incoming"

        def publish_queue_item(self, path):
            assert path == first
            return "/remote/run_10001"

    result = sender.publish_next(
        tmp_path,
        _config(tmp_path),
        connector=lambda config: (ssh, sftp),
        publisher_factory=Publisher,
    )

    assert result["status"] == "SFTP_PUBLISHED"
    assert not first.exists() and second.exists()
    assert (tmp_path / "published" / first.relative_to(tmp_path / "ready")).is_file()
    assert ssh.closed and sftp.closed


def test_failed_publish_stays_ready_and_connections_close(tmp_path: Path):
    item = _queue_item(tmp_path)
    ssh, sftp = Closable(), Closable()

    class Publisher:
        def __init__(self, client, root):
            pass

        def publish_queue_item(self, path):
            raise OSError("network down")

    with pytest.raises(OSError, match="network down"):
        sender.publish_next(
            tmp_path,
            _config(tmp_path),
            connector=lambda config: (ssh, sftp),
            publisher_factory=Publisher,
        )

    assert item.is_file()
    assert ssh.closed and sftp.closed


def test_publish_item_rejects_path_outside_ready_queue(tmp_path: Path):
    outside = tmp_path / "outside.json"
    outside.write_text("{}", encoding="utf-8")

    with pytest.raises(ValueError, match="outside the ready queue"):
        sender.publish_item(tmp_path, outside, _config(tmp_path))


def test_environment_is_trade_records_specific(tmp_path: Path):
    known_hosts = tmp_path / "known_hosts"
    known_hosts.write_text("host key", encoding="utf-8")
    config = sender.config_from_environment({
        "QMT_TRADE_RECORDS_SFTP_HOST": "linux.example",
        "QMT_TRADE_RECORDS_SFTP_USERNAME": "qmt",
        "QMT_TRADE_RECORDS_SFTP_REMOTE_ROOT": "/srv/qmt_trade_records/incoming",
        "QMT_TRADE_RECORDS_SFTP_KNOWN_HOSTS": str(known_hosts),
        "QMT_TRADE_RECORDS_SFTP_PASSWORD": "secret",
        "QMT_SFTP_HOST": "kline.example",
    })

    assert config.host == "linux.example"
    assert config.remote_root == "/srv/qmt_trade_records/incoming"


def test_environment_rejects_root_remote_directory(tmp_path: Path):
    known_hosts = tmp_path / "known_hosts"
    known_hosts.write_text("host key", encoding="utf-8")
    with pytest.raises(ValueError, match="safe absolute"):
        sender.config_from_environment({
            "QMT_TRADE_RECORDS_SFTP_HOST": "linux.example",
            "QMT_TRADE_RECORDS_SFTP_USERNAME": "qmt",
            "QMT_TRADE_RECORDS_SFTP_REMOTE_ROOT": "/",
            "QMT_TRADE_RECORDS_SFTP_KNOWN_HOSTS": str(known_hosts),
            "QMT_TRADE_RECORDS_SFTP_PASSWORD": "secret",
        })
