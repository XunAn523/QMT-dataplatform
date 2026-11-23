import stat
from types import SimpleNamespace

import pytest

from historical.qmt_trade_records.delivery import windows_remote_initialize as remote


class Client:
    def __init__(self, directories):
        self.directories = set(directories)
        self.created = []
        self.closed = False

    def stat(self, path):
        if path not in self.directories:
            raise OSError(path)
        return SimpleNamespace(st_mode=stat.S_IFDIR | 0o750)

    def mkdir(self, path):
        self.directories.add(path)
        self.created.append(path)

    def close(self):
        self.closed = True


class Ssh:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


class Config:
    remote_root = "/data/deliveries/historical/qmt_trade_records"


def test_creates_only_missing_leaf_directories():
    client = Client({"/data/deliveries/historical", "/data/acks/historical"})
    ssh = Ssh()

    result = remote.initialize_remote_roots(
        Config(), "/data/acks/historical/qmt_trade_records",
        connector=lambda config: (ssh, client),
    )

    assert result["status"] == "REMOTE_ROOTS_READY"
    assert client.created == [
        "/data/deliveries/historical/qmt_trade_records",
        "/data/acks/historical/qmt_trade_records",
    ]
    assert ssh.closed and client.closed


def test_missing_parent_is_not_created_recursively():
    client = Client({"/data/acks/historical"})

    with pytest.raises(OSError):
        remote.initialize_remote_roots(
            Config(), "/data/acks/historical/qmt_trade_records",
            connector=lambda config: (Ssh(), client),
        )

    assert client.created == []
