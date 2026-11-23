"""Publish one prepared DAILY Delivery through strict-host-key SFTP."""
from __future__ import annotations

import argparse
import json
import os
import posixpath
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Mapping, TextIO

from ..contracts.common import now
from .sftp_transport import SftpPublisher
from .windows_daily_prepare_cli import READY_STATUS, _save_queue, load_queue


@dataclass(frozen=True)
class SftpConfig:
    host: str
    port: int
    username: str
    remote_root: str
    known_hosts: Path
    private_key: Path | None
    password: str | None
    private_key_passphrase: str | None
    use_agent: bool


def config_from_environment(environ: Mapping[str, str]) -> SftpConfig:
    required = ("QMT_SFTP_HOST", "QMT_SFTP_USERNAME",
                "QMT_SFTP_REMOTE_ROOT", "QMT_SFTP_KNOWN_HOSTS")
    missing = [name for name in required if not environ.get(name)]
    if missing:
        raise ValueError("missing SFTP environment: " + ",".join(missing))
    try:
        port = int(environ.get("QMT_SFTP_PORT", "22"))
    except ValueError as exc:
        raise ValueError("QMT_SFTP_PORT must be an integer") from exc
    if not 1 <= port <= 65535:
        raise ValueError("QMT_SFTP_PORT is outside 1..65535")
    remote_root = environ["QMT_SFTP_REMOTE_ROOT"].rstrip("/")
    if (not remote_root.startswith("/") or remote_root in ("", "/")
            or posixpath.normpath(remote_root) != remote_root
            or ".partial" in remote_root):
        raise ValueError("QMT_SFTP_REMOTE_ROOT must be a safe absolute directory")
    known_hosts = Path(environ["QMT_SFTP_KNOWN_HOSTS"]).expanduser().resolve()
    if not known_hosts.is_file():
        raise ValueError("QMT_SFTP_KNOWN_HOSTS is not a file")
    private_key_text = environ.get("QMT_SFTP_PRIVATE_KEY")
    private_key = (Path(private_key_text).expanduser().resolve()
                   if private_key_text else None)
    if private_key is not None and not private_key.is_file():
        raise ValueError("QMT_SFTP_PRIVATE_KEY is not a file")
    password = environ.get("QMT_SFTP_PASSWORD") or None
    passphrase = environ.get("QMT_SFTP_PRIVATE_KEY_PASSPHRASE") or None
    use_agent = environ.get("QMT_SFTP_USE_AGENT", "0") == "1"
    if not private_key and not password and not use_agent:
        raise ValueError("SFTP authentication requires private key, password, or agent")
    return SftpConfig(
        host=environ["QMT_SFTP_HOST"], port=port,
        username=environ["QMT_SFTP_USERNAME"], remote_root=remote_root,
        known_hosts=known_hosts, private_key=private_key, password=password,
        private_key_passphrase=passphrase, use_agent=use_agent,
    )


def connect_sftp(config: SftpConfig):
    import paramiko

    ssh = paramiko.SSHClient()
    ssh.load_host_keys(str(config.known_hosts))
    ssh.set_missing_host_key_policy(paramiko.RejectPolicy())
    try:
        ssh.connect(
            hostname=config.host, port=config.port, username=config.username,
            password=config.password,
            key_filename=(str(config.private_key) if config.private_key else None),
            passphrase=config.private_key_passphrase,
            allow_agent=config.use_agent, look_for_keys=False,
            timeout=15, banner_timeout=15, auth_timeout=15,
        )
        return ssh, ssh.open_sftp()
    except BaseException:
        try:
            ssh.close()
        except Exception:
            pass
        raise


def _redact(message: str, config: SftpConfig) -> str:
    result = message
    for secret in (config.password, config.private_key_passphrase):
        if secret:
            result = result.replace(secret, "[REDACTED]")
    return result


def publish_next(queue_path: Path, config: SftpConfig, *,
                 connector: Callable = connect_sftp,
                 publisher_factory: Callable = SftpPublisher) -> dict[str, object]:
    queue = load_queue(queue_path)
    runs = queue["runs"]
    assert isinstance(runs, dict)
    candidates = [record for record in runs.values()
                  if isinstance(record, Mapping)
                  and record.get("status") in (READY_STATUS, "SFTP_FAILED")]
    candidates.sort(key=lambda record: (
        str(record.get("target_trade_date")), str(record.get("run_id"))))
    if not candidates:
        return {"status": "NO_READY_DELIVERY"}
    current = dict(candidates[0])
    run_id = str(current["run_id"])
    attempts = int(current.get("sftp_attempts", 0)) + 1
    ssh = sftp = None
    try:
        ssh, sftp = connector(config)
        remote_dir = publisher_factory(sftp, config.remote_root).publish(
            Path(str(current["delivery_dir"])))
        record = {**current, "status": "SFTP_PUBLISHED",
                  "sftp_attempts": attempts, "remote_delivery_dir": remote_dir,
                  "sftp_published_at": now(), "last_error": None,
                  "updated_at": now()}
        runs[run_id] = record
        _save_queue(queue_path, queue)
        return record
    except Exception as exc:
        message = _redact("{}: {}".format(type(exc).__name__, exc), config)
        record = {**current, "status": "SFTP_FAILED",
                  "sftp_attempts": attempts, "last_error": message,
                  "updated_at": now()}
        runs[run_id] = record
        _save_queue(queue_path, queue)
        raise RuntimeError(message) from exc
    finally:
        if sftp is not None:
            sftp.close()
        if ssh is not None:
            ssh.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Publish one prepared QMT DAILY Delivery through SFTP")
    parser.add_argument("--queue-file", type=Path, required=True)
    return parser


def main(argv=None, *, environ=None, stdout: TextIO | None = None,
         stderr: TextIO | None = None) -> int:
    environ = os.environ if environ is None else environ
    stdout = sys.stdout if stdout is None else stdout
    stderr = sys.stderr if stderr is None else stderr
    try:
        args = build_parser().parse_args(argv)
        config = config_from_environment(environ)
        result = publish_next(args.queue_file, config)
        stdout.write(json.dumps(result, ensure_ascii=False, sort_keys=True) + "\n")
        return 0
    except Exception as exc:
        stderr.write(json.dumps({"status": "SFTP_FAILED",
                                 "error_type": type(exc).__name__,
                                 "error": str(exc)},
                                ensure_ascii=False, sort_keys=True) + "\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
