"""Offline Enterprise WeChat key-file validation for service startup."""

from __future__ import annotations

import argparse
import os
import stat
import sys
from pathlib import Path

from quant.shared.alerting.channels import WeComRobotChannel
from quant.shared.alerting.redaction import safe_exception


def _validate_strict_posix_metadata(
    metadata: os.stat_result,
    *,
    expected_gid: int,
) -> None:
    mode = stat.S_IMODE(metadata.st_mode)
    expected = (0, expected_gid, 0o640)
    actual = (metadata.st_uid, metadata.st_gid, mode)
    if actual != expected:
        raise PermissionError(
            "Enterprise WeChat key file must be exactly "
            f"root:service-primary-group 0640; got uid={actual[0]} "
            f"gid={actual[1]} mode={actual[2]:04o}"
        )


def validate_key_file(
    path: str | Path,
    *,
    strict_posix: bool = False,
) -> None:
    """Validate readability, inode type, POSIX permissions and key syntax."""

    key_path = Path(path)
    channel = WeComRobotChannel(route="preflight", key_file=key_path)
    try:
        channel._read_key()
    finally:
        channel.close()
    if strict_posix and os.name != "nt":
        _validate_strict_posix_metadata(
            key_path.lstat(),
            expected_gid=os.getegid(),
        )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--key-file", action="append", required=True)
    parser.add_argument(
        "--strict-posix",
        action="store_true",
        help="require root ownership, the service primary group and exact mode 0640",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    for raw_path in args.key_file:
        try:
            validate_key_file(raw_path, strict_posix=args.strict_posix)
        except Exception as exc:
            print(
                f"invalid Enterprise WeChat key file {raw_path}: {safe_exception(exc)}",
                file=sys.stderr,
            )
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
