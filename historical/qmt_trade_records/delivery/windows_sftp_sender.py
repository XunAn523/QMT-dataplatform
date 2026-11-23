from __future__ import annotations

import argparse
import json
import os
import posixpath
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Mapping

from .sftp_transport import TradeRecordsSftpPublisher
from .windows_daily_poll import DEFAULT_QUEUE_ROOT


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
    prefix = "QMT_TRADE_RECORDS_SFTP_"
    required = ("HOST", "USERNAME", "REMOTE_ROOT", "KNOWN_HOSTS")
    missing = [prefix + name for name in required if not environ.get(prefix + name)]
    if missing:
        raise ValueError("missing SFTP environment: " + ",".join(missing))
    try:
        port = int(environ.get(prefix + "PORT", "22"))
    except ValueError as exc:
        raise ValueError(prefix + "PORT must be an integer") from exc
    if not 1 <= port <= 65535:
        raise ValueError(prefix + "PORT is outside 1..65535")
    remote_root = environ[prefix + "REMOTE_ROOT"].rstrip("/")
    if (
        not remote_root.startswith("/")
        or remote_root in ("", "/")
        or posixpath.normpath(remote_root) != remote_root
        or ".partial" in remote_root
    ):
        raise ValueError(prefix + "REMOTE_ROOT must be a safe absolute directory")
    known_hosts = Path(environ[prefix + "KNOWN_HOSTS"]).expanduser().resolve()
    if not known_hosts.is_file():
        raise ValueError(prefix + "KNOWN_HOSTS is not a file")
    key_text = environ.get(prefix + "PRIVATE_KEY")
    private_key = Path(key_text).expanduser().resolve() if key_text else None
    if private_key is not None and not private_key.is_file():
        raise ValueError(prefix + "PRIVATE_KEY is not a file")
    password = environ.get(prefix + "PASSWORD") or None
    passphrase = environ.get(prefix + "PRIVATE_KEY_PASSPHRASE") or None
    use_agent = environ.get(prefix + "USE_AGENT", "0") == "1"
    if private_key is None and password is None and not use_agent:
        raise ValueError("SFTP authentication requires private key, password, or agent")
    return SftpConfig(
        host=environ[prefix + "HOST"],
        port=port,
        username=environ[prefix + "USERNAME"],
        remote_root=remote_root,
        known_hosts=known_hosts,
        private_key=private_key,
        password=password,
        private_key_passphrase=passphrase,
        use_agent=use_agent,
    )


def connect_sftp(config: SftpConfig):
    import paramiko

    ssh = paramiko.SSHClient()
    ssh.load_host_keys(str(config.known_hosts))
    ssh.set_missing_host_key_policy(paramiko.RejectPolicy())
    try:
        ssh.connect(
            hostname=config.host,
            port=config.port,
            username=config.username,
            password=config.password,
            key_filename=str(config.private_key) if config.private_key else None,
            passphrase=config.private_key_passphrase,
            allow_agent=config.use_agent,
            look_for_keys=False,
            timeout=15,
            banner_timeout=15,
            auth_timeout=15,
        )
        sftp = ssh.open_sftp()
        sftp.get_channel().settimeout(15)
        return ssh, sftp
    except Exception:
        ssh.close()
        raise


def publish_next(
    queue_root: Path,
    config: SftpConfig,
    *,
    connector: Callable = connect_sftp,
    publisher_factory: Callable = TradeRecordsSftpPublisher,
) -> dict[str, object]:
    root = Path(queue_root).resolve()
    ready_root = root / "ready"
    candidates = sorted(ready_root.glob("account_id=*/trade_date=*/*.json"))
    if not candidates:
        return {"status": "NO_READY_BATCH"}
    return publish_item(
        root,
        candidates[0],
        config,
        connector=connector,
        publisher_factory=publisher_factory,
    )


def publish_item(
    queue_root: Path,
    queue_item: Path,
    config: SftpConfig,
    *,
    connector: Callable = connect_sftp,
    publisher_factory: Callable = TradeRecordsSftpPublisher,
) -> dict[str, object]:
    root = Path(queue_root).resolve()
    ready_root = root / "ready"
    queue_item = Path(queue_item).resolve()
    try:
        relative = queue_item.relative_to(ready_root)
    except ValueError as exc:
        raise ValueError("queue item is outside the ready queue") from exc
    if not queue_item.is_file():
        raise ValueError("ready queue item is missing")
    ssh = sftp = None
    try:
        ssh, sftp = connector(config)
        remote_dir = publisher_factory(sftp, config.remote_root).publish_queue_item(
            queue_item
        )
        published = root / "published" / relative
        published.parent.mkdir(parents=True, exist_ok=True)
        os.replace(queue_item, published)
        return {
            "status": "SFTP_PUBLISHED",
            "queue_item": str(published),
            "remote_directory": remote_dir,
        }
    finally:
        if sftp is not None:
            sftp.close()
        if ssh is not None:
            ssh.close()


def _redact(message: str, config: SftpConfig) -> str:
    result = message
    for secret in (config.password, config.private_key_passphrase):
        if secret:
            result = result.replace(secret, "[REDACTED]")
    return result


def main(argv=None, *, environ=None) -> int:
    parser = argparse.ArgumentParser(
        description="Publish one READY QMT trade-record account batch through SFTP"
    )
    parser.add_argument("--queue-root", type=Path, default=DEFAULT_QUEUE_ROOT)
    args = parser.parse_args(argv)
    environ = os.environ if environ is None else environ
    config = None
    try:
        config = config_from_environment(environ)
        result = publish_next(args.queue_root, config)
    except Exception as exc:
        message = "{}: {}".format(type(exc).__name__, exc)
        if config is not None:
            message = _redact(message, config)
        print(json.dumps({"status": "SFTP_FAILED", "error": message}, ensure_ascii=False))
        return 1
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
