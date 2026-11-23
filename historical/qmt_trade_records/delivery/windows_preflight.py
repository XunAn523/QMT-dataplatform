from __future__ import annotations

import argparse
import json
import os
import stat
import sys
from pathlib import Path

from .windows_ack_receiver import ack_root_from_environment
from .windows_batch_monitor import DEFAULT_SOURCE_ROOT, _validated_account_ids
from .windows_daily_poll import DEFAULT_QUEUE_ROOT
from .windows_sftp_sender import config_from_environment, connect_sftp


def run_preflight(
    source_root: Path,
    queue_root: Path,
    account_ids: list[str],
    config,
    remote_ack_root: str,
    *,
    connector=connect_sftp,
    require_venv: bool = True,
) -> dict[str, object]:
    accounts = _validated_account_ids(account_ids)
    source = Path(source_root).resolve()
    queue = Path(queue_root).resolve()
    if not source.is_dir():
        raise ValueError("production source root is missing")
    if not queue.parent.is_dir():
        raise ValueError("delivery queue parent directory is missing")
    if require_venv and sys.prefix == sys.base_prefix:
        raise ValueError("Windows preflight must run inside the dedicated venv")
    if config.remote_root == remote_ack_root:
        raise ValueError("remote incoming and ACK roots must be different")

    ssh = sftp = None
    try:
        ssh, sftp = connector(config)
        remote = {}
        for name, path in (
            ("incoming", config.remote_root),
            ("ack", remote_ack_root),
        ):
            try:
                attributes = sftp.stat(path)
            except OSError as exc:
                raise ValueError(
                    "remote " + name + " root is missing or inaccessible: " + path
                ) from exc
            if not stat.S_ISDIR(attributes.st_mode):
                raise ValueError("remote " + name + " root is not a directory")
            remote[name] = path
    finally:
        if sftp is not None:
            sftp.close()
        if ssh is not None:
            ssh.close()
    return {
        "status": "WINDOWS_PREFLIGHT_PASS",
        "accounts": accounts,
        "source_root": str(source),
        "queue_root": str(queue),
        "remote": remote,
        "host_key_policy": "STRICT_KNOWN_HOSTS",
    }


def main(argv=None, *, environ=None) -> int:
    parser = argparse.ArgumentParser(
        description="Read-only Windows preflight for QMT trade records"
    )
    parser.add_argument("--source-root", type=Path, default=DEFAULT_SOURCE_ROOT)
    parser.add_argument("--queue-root", type=Path, default=DEFAULT_QUEUE_ROOT)
    parser.add_argument("--account-id", action="append", required=True)
    args = parser.parse_args(argv)
    environment = os.environ if environ is None else environ
    try:
        config = config_from_environment(environment)
        result = run_preflight(
            args.source_root,
            args.queue_root,
            args.account_id,
            config,
            ack_root_from_environment(environment),
        )
    except Exception as exc:
        print(json.dumps({
            "status": "WINDOWS_PREFLIGHT_FAIL",
            "error_type": type(exc).__name__,
            "error": str(exc),
        }, ensure_ascii=False))
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
