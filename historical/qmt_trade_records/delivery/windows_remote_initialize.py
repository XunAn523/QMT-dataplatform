from __future__ import annotations

import argparse
import json
import os
import posixpath
import stat

from .windows_ack_receiver import ack_root_from_environment
from .windows_sftp_sender import config_from_environment, connect_sftp


CONFIRMATION = "CREATE_QMT_TRADE_RECORDS_REMOTE_ROOTS"


def initialize_remote_roots(config, remote_ack_root: str, *, connector=connect_sftp):
    if config.remote_root == remote_ack_root:
        raise ValueError("remote incoming and ACK roots must be different")
    ssh = sftp = None
    results = []
    try:
        ssh, sftp = connector(config)
        for name, path in (("incoming", config.remote_root), ("ack", remote_ack_root)):
            parent = posixpath.dirname(path)
            if parent in ("", "/"):
                raise ValueError("refusing remote root with unsafe parent: " + path)
            parent_attributes = sftp.stat(parent)
            if not stat.S_ISDIR(parent_attributes.st_mode):
                raise ValueError("remote parent is not a directory: " + parent)
            try:
                attributes = sftp.stat(path)
            except OSError:
                sftp.mkdir(path)
                action = "CREATED"
            else:
                if not stat.S_ISDIR(attributes.st_mode):
                    raise ValueError("remote root exists but is not a directory: " + path)
                action = "ALREADY_EXISTS"
            results.append({"name": name, "path": path, "action": action})
    finally:
        if sftp is not None:
            sftp.close()
        if ssh is not None:
            ssh.close()
    return {"status": "REMOTE_ROOTS_READY", "roots": results}


def main(argv=None, *, environ=None) -> int:
    parser = argparse.ArgumentParser(
        description="Create only the dedicated QMT trade-record remote leaf directories"
    )
    parser.add_argument("--confirm", required=True)
    args = parser.parse_args(argv)
    if args.confirm != CONFIRMATION:
        print(json.dumps({
            "status": "REMOTE_INITIALIZE_FAIL",
            "error": "exact confirmation is required",
        }, ensure_ascii=False))
        return 2
    environment = os.environ if environ is None else environ
    try:
        config = config_from_environment(environment)
        result = initialize_remote_roots(
            config, ack_root_from_environment(environment)
        )
    except Exception as exc:
        print(json.dumps({
            "status": "REMOTE_INITIALIZE_FAIL",
            "error_type": type(exc).__name__,
            "error": str(exc),
        }, ensure_ascii=False))
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
