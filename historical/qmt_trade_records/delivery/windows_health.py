"""Publish a small independent-monitor snapshot over the existing SFTP channel."""
import datetime as dt
import json
from pathlib import Path
import posixpath
import uuid

from .windows_sftp_sender import connect_sftp


def publish_health(report, queue_root, config):
    accounts = []
    for item in report["accounts"]:
        acknowledged = (Path(queue_root) / "acknowledged" / ("account_id=" + item["account_id"])
                        / ("trade_date=" + report["trade_date"]) / (str(item.get("run_id", "")) + ".json"))
        accounts.append({key: item.get(key) for key in
                         ("account_id", "status", "run_id", "orders", "trades")})
        accounts[-1]["ack_confirmed"] = item["status"] == "READY" and acknowledged.is_file()
    payload = json.dumps({"contract": "qmt_trade_records_windows_health_v1",
                          "trade_date": report["trade_date"], "accounts": accounts,
                          "updated_at": dt.datetime.now(dt.timezone.utc).isoformat()}).encode()
    ssh, sftp = connect_sftp(config)
    try:
        directory = posixpath.join(config.remote_root, "_monitor")
        try:
            sftp.stat(directory)
        except FileNotFoundError:
            sftp.mkdir(directory)
        target = posixpath.join(directory, report["trade_date"] + ".json")
        temporary = posixpath.join(directory, ".tmp." + uuid.uuid4().hex)
        with sftp.open(temporary, "wb") as stream:
            stream.write(payload)
        sftp.posix_rename(temporary, target)
    finally:
        sftp.close()
        ssh.close()
