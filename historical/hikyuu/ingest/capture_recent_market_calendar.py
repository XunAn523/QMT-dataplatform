"""Capture and upload bounded exchange-calendar evidence; no market download."""
import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import posixpath
import socket

from historical.hikyuu.ingest.collect_terminal_sample import verify_connection
from historical.hikyuu.ingest.inspect_terminal_market_universe import write_remote
from historical.hikyuu.ingest.recent_market_calendar import capture, encode
from historical.hikyuu.ingest.run_terminal_market_backfill import ensure_dir


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--terminal', type=Path, required=True)
    parser.add_argument('--start', required=True)
    parser.add_argument('--end', required=True)
    args = parser.parse_args()
    if os.name != 'nt' or socket.gethostname().casefold() != 'xuanling07':
        raise ValueError('Run on the approved QMT terminal')
    from historical.qmt_kline.delivery.windows_daily_sftp_cli import config_from_environment, connect_sftp, _redact
    from xtquant import xtdata
    config = config_from_environment(os.environ)
    if posixpath.basename(config.remote_root) != 'qmt_kline':
        raise ValueError('Unexpected delivery root')
    ssh = sftp = None
    try:
        verify_connection(xtdata, args.terminal.resolve(strict=True))
        evidence = capture(xtdata, args.start, args.end, datetime.now(timezone(timedelta(hours=8))))
        payload = encode(evidence)
        digest = hashlib.sha256(payload).hexdigest()
        ssh, sftp = connect_sftp(config)
        sftp.get_channel().settimeout(30)
        root = posixpath.join(posixpath.dirname(config.remote_root), 'hikyuu_market_recent_calendars')
        ensure_dir(sftp, root)
        remote = posixpath.join(root, 'calendar_' + digest + '.json')
        write_remote(sftp, remote, payload)
        print(json.dumps(dict(status='RECENT_CALENDAR_DELIVERED_NO_DB_WRITES',
                              start=args.start, end=args.end, calendar_sha256=digest,
                              markets={m: len(evidence['markets'][m]['days']) for m in evidence['markets']},
                              remote=remote, production_writes=False, cache_deleted=False)), flush=True)
    except Exception as exc:
        raise SystemExit(_redact(type(exc).__name__ + ': ' + str(exc), config)) from None
    finally:
        if sftp is not None: sftp.close()
        if ssh is not None: ssh.close()
        xtdata.disconnect()


if __name__ == '__main__':
    main()
