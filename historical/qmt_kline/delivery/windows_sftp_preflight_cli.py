"""Read-only Windows SFTP authentication and directory preflight."""
from __future__ import annotations

import argparse
import json
import os
import stat
import sys
from typing import Callable, Mapping, TextIO

from .windows_daily_ack_cli import remote_ack_root_from_environment
from .windows_daily_sftp_cli import (
    SftpConfig,
    _redact,
    config_from_environment,
    connect_sftp,
)


def preflight_sftp(
    config: SftpConfig,
    remote_ack_root: str,
    *,
    connector: Callable = connect_sftp,
) -> dict[str, object]:
    ssh = sftp = None
    try:
        ssh, sftp = connector(config)
        roots = {}
        for name, path in (("delivery", config.remote_root),
                           ("ack", remote_ack_root)):
            try:
                attributes = sftp.stat(path)
            except FileNotFoundError:
                roots[name] = {"path": path, "exists": False,
                               "directory": False, "accessible": False,
                               "error": "NOT_FOUND"}
                continue
            if not stat.S_ISDIR(attributes.st_mode):
                raise ValueError("remote {} root is not a directory".format(name))
            roots[name] = {"path": path, "exists": True, "directory": True,
                           "accessible": True}
        status = "PASS" if all(item["accessible"] for item in roots.values()) else "FAIL"
        return {"status": status, "authentication": "PASS",
                "host_key_policy": "STRICT_KNOWN_HOSTS", "roots": roots}
    finally:
        if sftp is not None:
            sftp.close()
        if ssh is not None:
            ssh.close()


def build_parser() -> argparse.ArgumentParser:
    return argparse.ArgumentParser(
        description="Read-only QMT DAILY SFTP authentication preflight")


def main(argv=None, *, environ: Mapping[str, str] | None = None,
         stdout: TextIO | None = None, stderr: TextIO | None = None) -> int:
    environ = os.environ if environ is None else environ
    stdout = sys.stdout if stdout is None else stdout
    stderr = sys.stderr if stderr is None else stderr
    try:
        build_parser().parse_args(argv)
        config = config_from_environment(environ)
        result = preflight_sftp(
            config, remote_ack_root_from_environment(environ))
        stdout.write(json.dumps(result, ensure_ascii=False, sort_keys=True) + "\n")
        return 0 if result["status"] == "PASS" else 1
    except Exception as exc:
        password = environ.get("QMT_SFTP_PASSWORD", "")
        passphrase = environ.get("QMT_SFTP_PRIVATE_KEY_PASSPHRASE", "")
        message = str(exc)
        for secret in (password, passphrase):
            if secret:
                message = message.replace(secret, "[REDACTED]")
        stderr.write(json.dumps({"status": "FAIL",
                                 "error_type": type(exc).__name__,
                                 "error": message},
                                ensure_ascii=False, sort_keys=True) + "\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
