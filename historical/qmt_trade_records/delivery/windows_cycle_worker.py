"""One bounded delivery cycle. Parent owns retries, timeout and notification."""
import json
from pathlib import Path
import sys

from .windows_daily_pipeline import run_cycle
from .windows_sftp_sender import SftpConfig
from .windows_health import publish_health


def main():
    request = json.load(sys.stdin)
    config = request.pop("config")
    for key in ("known_hosts", "private_key"):
        if config[key] is not None:
            config[key] = Path(config[key])
    request["config"] = SftpConfig(**config)
    request["source_root"] = Path(request["source_root"])
    request["queue_root"] = Path(request["queue_root"])
    report = run_cycle(**request)
    try:
        publish_health(report, request["queue_root"], request["config"])
        report["monitor_published"] = True
    except Exception as exc:
        report["monitor_published"] = False
        report["monitor_error_type"] = type(exc).__name__
    print(json.dumps(report, ensure_ascii=True))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(type(exc).__name__, file=sys.stderr)
        raise SystemExit(2)
