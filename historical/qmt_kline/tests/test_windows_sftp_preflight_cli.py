from __future__ import annotations

import io
import json
import stat
from pathlib import Path
from types import SimpleNamespace

import pytest

from historical.qmt_kline.delivery.windows_daily_sftp_cli import SftpConfig
from historical.qmt_kline.delivery.windows_sftp_preflight_cli import main, preflight_sftp


class Closable:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


class Sftp(Closable):
    def __init__(self):
        super().__init__()
        self.calls = []

    def stat(self, path):
        self.calls.append(path)
        return SimpleNamespace(st_mode=stat.S_IFDIR | 0o700)


def config(tmp_path, password="secret-value"):
    known = tmp_path / "known_hosts"
    known.write_text("host key", encoding="ascii")
    return SftpConfig("host", 22, "user", "/deliveries", known, None,
                      password, None, False)


def test_preflight_is_read_only_and_closes_connection(tmp_path):
    ssh, sftp = Closable(), Sftp()
    result = preflight_sftp(
        config(tmp_path), "/acks", connector=lambda _config: (ssh, sftp))
    assert result["status"] == "PASS"
    assert result["host_key_policy"] == "STRICT_KNOWN_HOSTS"
    assert sftp.calls == ["/deliveries", "/acks"]
    assert ssh.closed and sftp.closed
    assert not hasattr(sftp, "put") and not hasattr(sftp, "mkdir")


def test_non_directory_fails_closed_and_closes(tmp_path):
    class FileSftp(Sftp):
        def stat(self, path):
            return SimpleNamespace(st_mode=stat.S_IFREG | 0o600)

    ssh, sftp = Closable(), FileSftp()
    with pytest.raises(ValueError, match="not a directory"):
        preflight_sftp(
            config(tmp_path), "/acks", connector=lambda _config: (ssh, sftp))
    assert ssh.closed and sftp.closed


def test_missing_ack_root_reports_authentication_and_each_root(tmp_path):
    class MissingAckSftp(Sftp):
        def stat(self, path):
            if path == "/acks":
                raise FileNotFoundError(2, "No such file")
            return super().stat(path)

    ssh, sftp = Closable(), MissingAckSftp()
    result = preflight_sftp(
        config(tmp_path), "/acks", connector=lambda _config: (ssh, sftp))
    assert result == {
        "status": "FAIL", "authentication": "PASS",
        "host_key_policy": "STRICT_KNOWN_HOSTS",
        "roots": {
            "delivery": {"path": "/deliveries", "exists": True,
                         "directory": True, "accessible": True},
            "ack": {"path": "/acks", "exists": False,
                    "directory": False, "accessible": False,
                    "error": "NOT_FOUND"},
        },
    }
    assert ssh.closed and sftp.closed


def test_cli_error_redacts_password(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "historical.qmt_kline.delivery.windows_sftp_preflight_cli."
        "config_from_environment", lambda _env: config(tmp_path))
    monkeypatch.setattr(
        "historical.qmt_kline.delivery.windows_sftp_preflight_cli."
        "remote_ack_root_from_environment", lambda _env: "/acks")
    monkeypatch.setattr(
        "historical.qmt_kline.delivery.windows_sftp_preflight_cli."
        "preflight_sftp", lambda *_: (_ for _ in ()).throw(
            ValueError("bad secret-value password")))
    out, err = io.StringIO(), io.StringIO()
    assert main([], environ={"QMT_SFTP_PASSWORD": "secret-value"},
                stdout=out, stderr=err) == 1
    value = json.loads(err.getvalue())
    assert "secret-value" not in value["error"]
    assert "[REDACTED]" in value["error"]
