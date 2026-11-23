from __future__ import annotations

import stat
from pathlib import Path
from types import SimpleNamespace

import pytest

from historical.qmt_trade_records.delivery import windows_preflight
from historical.qmt_trade_records.delivery.windows_sftp_sender import SftpConfig
from historical.qmt_trade_records.importer import linux_preflight


class Closable:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


class Sftp(Closable):
    def __init__(self, directories):
        super().__init__()
        self.directories = directories

    def stat(self, path):
        if path not in self.directories:
            raise OSError(path)
        return SimpleNamespace(st_mode=stat.S_IFDIR | 0o750)


class Cursor:
    def __init__(self, tables=None, privileges=(True, True, True)):
        self.tables = tables or linux_preflight.TABLES
        self.privileges = privileges
        self.query = ""
        self.closed = False

    def execute(self, query, values=None):
        self.query = query

    def fetchone(self):
        if "current_database" in self.query:
            return ("data_platform", "qmt_trade_records")
        if "to_regclass" in self.query:
            return self.tables
        return self.privileges

    def close(self):
        self.closed = True


class Connection(Closable):
    def __init__(self, cursor):
        super().__init__()
        self.cursor_value = cursor
        self.rollbacks = 0

    def cursor(self):
        return self.cursor_value

    def rollback(self):
        self.rollbacks += 1


def _sftp_config(tmp_path):
    known_hosts = tmp_path / "known_hosts"
    known_hosts.write_text("host key", encoding="utf-8")
    return SftpConfig(
        host="linux", port=22, username="qmt",
        remote_root="/srv/qmt_trade_records/incoming",
        known_hosts=known_hosts, private_key=None, password="secret",
        private_key_passphrase=None, use_agent=False,
    )


def test_windows_preflight_checks_both_remote_roots(tmp_path: Path):
    source = tmp_path / "source"
    queue_parent = tmp_path / "runtime"
    source.mkdir()
    queue_parent.mkdir()
    sftp = Sftp({
        "/srv/qmt_trade_records/incoming", "/srv/qmt_trade_records/acks"
    })
    ssh = Closable()

    result = windows_preflight.run_preflight(
        source, queue_parent / "queue", ["10001", "10002"],
        _sftp_config(tmp_path), "/srv/qmt_trade_records/acks",
        connector=lambda config: (ssh, sftp), require_venv=False,
    )

    assert result["status"] == "WINDOWS_PREFLIGHT_PASS"
    assert result["accounts"] == ["10001", "10002"]
    assert ssh.closed and sftp.closed


def test_windows_preflight_rejects_shared_incoming_and_ack_root(tmp_path: Path):
    source = tmp_path / "source"
    source.mkdir()
    with pytest.raises(ValueError, match="must be different"):
        windows_preflight.run_preflight(
            source, tmp_path / "queue", ["10001"], _sftp_config(tmp_path),
            "/srv/qmt_trade_records/incoming", require_venv=False,
        )


def test_windows_preflight_identifies_missing_remote_root(tmp_path: Path):
    source = tmp_path / "source"
    queue_parent = tmp_path / "runtime"
    source.mkdir()
    queue_parent.mkdir()
    sftp = Sftp({"/srv/qmt_trade_records/incoming"})

    with pytest.raises(ValueError, match="remote ack root is missing or inaccessible"):
        windows_preflight.run_preflight(
            source, queue_parent / "queue", ["10001"], _sftp_config(tmp_path),
            "/srv/qmt_trade_records/acks",
            connector=lambda config: (Closable(), sftp), require_venv=False,
        )


def test_linux_preflight_checks_tables_and_privileges(tmp_path: Path):
    incoming, acks = tmp_path / "incoming", tmp_path / "acks"
    incoming.mkdir()
    acks.mkdir()
    cursor = Cursor()
    connection = Connection(cursor)

    result = linux_preflight.run_preflight(
        incoming, acks, lambda: connection
    )

    assert result["status"] == "LINUX_PREFLIGHT_PASS"
    assert result["tables"] == list(linux_preflight.TABLES)
    assert connection.rollbacks == 1 and connection.closed and cursor.closed


def test_linux_preflight_rejects_missing_migration_table(tmp_path: Path):
    incoming, acks = tmp_path / "incoming", tmp_path / "acks"
    incoming.mkdir()
    acks.mkdir()
    connection = Connection(Cursor(tables=(linux_preflight.TABLES[0], None,
                                           linux_preflight.TABLES[2])))

    with pytest.raises(ValueError, match="missing tables"):
        linux_preflight.run_preflight(incoming, acks, lambda: connection)

    assert connection.rollbacks == 1 and connection.closed
