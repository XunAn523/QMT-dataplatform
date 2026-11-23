from __future__ import annotations

import sys
from types import SimpleNamespace
from pathlib import Path

import pytest

from historical.qmt_kline.contracts.common import atomic_json, read_json
from historical.qmt_kline.delivery.windows_daily_prepare_cli import QUEUE_CONTRACT, prepare_next
from historical.qmt_kline.delivery.windows_daily_sftp_cli import (
    SftpConfig,
    connect_sftp,
    config_from_environment,
    publish_next,
)


def config(tmp_path, **changes):
    known = tmp_path / "known_hosts"
    known.write_text("host key", encoding="ascii")
    values = {"host": "60.190.249.91", "port": 22,
              "username": "xuanling", "remote_root": "/incoming/qmt",
              "known_hosts": known, "private_key": None,
              "password": "secret-value", "private_key_passphrase": None,
              "use_agent": False}
    values.update(changes)
    return SftpConfig(**values)


def queue_file(tmp_path, records):
    path = tmp_path / "queue.json"
    atomic_json(path, {"schema_version": 1, "contract": QUEUE_CONTRACT,
                       "runs": {item["run_id"]: item for item in records},
                       "updated_at": "test"})
    return path


class Closable:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


def test_environment_requires_known_hosts_and_non_cli_auth(tmp_path):
    known = tmp_path / "known_hosts"
    known.write_text("key", encoding="ascii")
    base = {"QMT_SFTP_HOST": "60.190.249.91",
            "QMT_SFTP_USERNAME": "xuanling",
            "QMT_SFTP_REMOTE_ROOT": "/data/projects/test_home/deliveries",
            "QMT_SFTP_KNOWN_HOSTS": str(known),
            "QMT_SFTP_PASSWORD": "secret"}
    result = config_from_environment(base)
    assert result.port == 22 and result.password == "secret"
    with pytest.raises(ValueError, match="authentication"):
        config_from_environment({key: value for key, value in base.items()
                                 if key != "QMT_SFTP_PASSWORD"})
    with pytest.raises(ValueError, match="safe absolute"):
        config_from_environment({**base, "QMT_SFTP_REMOTE_ROOT": "relative"})
    with pytest.raises(ValueError, match="KNOWN_HOSTS"):
        config_from_environment({**base, "QMT_SFTP_KNOWN_HOSTS":
                                 str(tmp_path / "missing")})


def test_connection_rejects_unknown_host_keys(tmp_path, monkeypatch):
    events = []
    reject_policy = object()

    class SshClient:
        def load_host_keys(self, path):
            events.append(("known_hosts", path))

        def set_missing_host_key_policy(self, policy):
            events.append(("policy", policy))

        def connect(self, **kwargs):
            events.append(("connect", kwargs))

        def open_sftp(self):
            return "sftp"

    monkeypatch.setitem(sys.modules, "paramiko", SimpleNamespace(
        SSHClient=SshClient, RejectPolicy=lambda: reject_policy))
    settings = config(tmp_path)
    ssh, sftp = connect_sftp(settings)
    assert isinstance(ssh, SshClient) and sftp == "sftp"
    assert events[0] == ("known_hosts", str(settings.known_hosts))
    assert events[1] == ("policy", reject_policy)
    assert events[2][1]["look_for_keys"] is False
    assert events[2][1]["allow_agent"] is False


def test_oldest_ready_delivery_publishes_and_closes_connections(tmp_path):
    first = tmp_path / "delivery-1"
    second = tmp_path / "delivery-2"
    first.mkdir()
    second.mkdir()
    queue = queue_file(tmp_path, [
        {"run_id": "run-2", "target_trade_date": "20260901",
         "delivery_dir": str(second), "status": "READY_FOR_SFTP"},
        {"run_id": "run-1", "target_trade_date": "20260831",
         "delivery_dir": str(first), "status": "READY_FOR_SFTP"},
    ])
    ssh, sftp = Closable(), Closable()
    calls = []

    class Publisher:
        def __init__(self, client, root):
            assert client is sftp and root == "/incoming/qmt"

        def publish(self, path):
            calls.append(path)
            return "/incoming/qmt/run-1"

    result = publish_next(
        queue, config(tmp_path), connector=lambda _config: (ssh, sftp),
        publisher_factory=Publisher)
    assert result["status"] == "SFTP_PUBLISHED"
    assert result["sftp_attempts"] == 1
    assert calls == [first]
    assert ssh.closed and sftp.closed
    assert read_json(queue)["runs"]["run-2"]["status"] == "READY_FOR_SFTP"


def test_failure_is_redacted_durable_and_retryable(tmp_path):
    delivery = tmp_path / "delivery"
    delivery.mkdir()
    queue = queue_file(tmp_path, [{
        "run_id": "run-1", "target_trade_date": "20260831",
        "delivery_dir": str(delivery), "status": "READY_FOR_SFTP"}])
    ssh, sftp = Closable(), Closable()

    class FailingPublisher:
        def __init__(self, *_args):
            pass

        def publish(self, _path):
            raise OSError("authentication secret-value rejected")

    with pytest.raises(RuntimeError, match="REDACTED"):
        publish_next(
            queue, config(tmp_path), connector=lambda _config: (ssh, sftp),
            publisher_factory=FailingPublisher)
    record = read_json(queue)["runs"]["run-1"]
    assert record["status"] == "SFTP_FAILED"
    assert "secret-value" not in record["last_error"]
    assert record["sftp_attempts"] == 1
    assert ssh.closed and sftp.closed


def test_no_ready_delivery_does_not_connect(tmp_path):
    queue = queue_file(tmp_path, [{
        "run_id": "run-1", "target_trade_date": "20260831",
        "status": "SFTP_PUBLISHED"}])
    assert publish_next(
        queue, config(tmp_path),
        connector=lambda _config: pytest.fail("must not connect")) == {
            "status": "NO_READY_DELIVERY"}


def test_prepare_does_not_requeue_sftp_published_run(tmp_path):
    source = tmp_path / "source"
    run = source / "completed" / "trade_date=20260831" / "run-1"
    run.mkdir(parents=True)
    (run / "SUCCESS").write_text("{}", encoding="ascii")
    (run / "manifest.json").write_text(
        '{"run_id":"run-1","target_trade_date":"20260831",'
        '"acceptance_smoke":false}', encoding="ascii")
    queue = queue_file(tmp_path, [{
        "run_id": "run-1", "target_trade_date": "20260831",
        "status": "SFTP_PUBLISHED"}])
    assert prepare_next(
        source, tmp_path / "delivery", queue,
        source_validator=lambda _path: pytest.fail("must not revalidate"),
        builder=lambda *_args: pytest.fail("must not rebuild")) == {
            "status": "NO_PENDING_RUN"}
