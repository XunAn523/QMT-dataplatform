"""Fetch a pinned market plan and inventory terminal identities without K-line downloads."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import posixpath
import re
import socket
import stat
import time
import uuid

from historical.hikyuu.ingest.collect_terminal_sample import verify_connection
from historical.hikyuu.ingest.inspect_terminal_holdings import observation
from historical.hikyuu.ingest.market_minute_contract import load_plan


def read_remote(sftp, path, limit):
    info = sftp.lstat(path)
    if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
        raise ValueError('Unexpected remote file type or size')
    with sftp.open(path, 'rb') as stream:
        payload = stream.read(limit + 1)
    if len(payload) != info.st_size:
        raise ValueError('Remote file changed during reading')
    return payload


def write_remote(sftp, path, payload):
    try:
        previous = read_remote(sftp, path, len(payload))
    except OSError as exc:
        import errno
        if exc.errno != errno.ENOENT:
            raise
    else:
        if previous != payload:
            raise ValueError('Existing remote metadata differs')
        return
    temp = path + '.partial-' + uuid.uuid4().hex
    with sftp.open(temp, 'wb') as stream:
        stream.write(payload)
    if read_remote(sftp, temp, len(payload)) != payload:
        raise ValueError('Uploaded metadata changed')
    sftp.rename(temp, path)
    if read_remote(sftp, path, len(payload)) != payload:
        raise ValueError('Published metadata changed')


def sentinel(api):
    for code in ('510300.SH', '000001.SH'):
        detail = api.get_instrument_detail(code)
        if not isinstance(detail, dict) or str(detail.get('InstrumentID', '')) != code[:6]:
            raise RuntimeError('Terminal identity sentinel unavailable: ' + code)


def progress_path_is_link(path):
    if path.is_symlink():
        return True
    if path.exists():
        return bool(getattr(path.stat(follow_symlinks=False), 'st_file_attributes', 0) & 0x400)
    return False


def load_progress(path, symbols):
    if not path.exists():
        return []
    records = []
    with path.open(encoding='utf-8') as stream:
        for line in stream:
            if not line.endswith('\n'):
                raise ValueError('Partial local progress record; inspect before resume')
            record = json.loads(line)
            if len(records) >= len(symbols) or record.get('code') != symbols[len(records)]:
                raise ValueError('Local progress does not match frozen plan order')
            records.append(record)
    return records


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--expected-host', required=True)
    parser.add_argument('--terminal', type=Path, required=True)
    parser.add_argument('--plan-sha256', required=True)
    args = parser.parse_args()
    if os.name != 'nt' or socket.gethostname().casefold() != 'xuanling07' or args.expected_host.casefold() != 'xuanling07':
        raise ValueError('Run only on designated Windows xuanling07')
    if not re.fullmatch(r'[0-9a-f]{64}', args.plan_sha256):
        raise ValueError('Invalid frozen plan hash')
    root = args.terminal.resolve(strict=True)
    from historical.qmt_kline.delivery.windows_daily_sftp_cli import config_from_environment, connect_sftp, _redact
    config = config_from_environment(os.environ)
    if posixpath.basename(config.remote_root) != 'qmt_kline':
        raise ValueError('Unexpected SFTP root')
    parent = posixpath.dirname(config.remote_root)
    plan_remote = posixpath.join(parent, 'hikyuu_market_minute_plans', 'plan_' + args.plan_sha256 + '.json')
    ssh = sftp = api = progress_lock = None
    try:
        ssh, sftp = connect_sftp(config)
        raw = read_remote(sftp, plan_remote, 8 * 1024 * 1024)
        plan = load_plan(raw, args.plan_sha256)
        symbols = [r['symbol'] for r in plan['securities']]
        repo = Path(__file__).resolve().parents[3]
        directory = repo / 'artifacts/historical/hikyuu/terminal_market_metadata' / args.plan_sha256
        directory.mkdir(parents=True, exist_ok=True)
        from historical.hikyuu.ingest.windows_cache_quarantine import check_path
        check_path(directory)
        import msvcrt
        progress_lock = (directory / 'runner.lock').open('a+b')
        progress_lock.seek(0, os.SEEK_END)
        if progress_lock.tell() == 0:
            progress_lock.write(b'0')
            progress_lock.flush()
        progress_lock.seek(0)
        try:
            msvcrt.locking(progress_lock.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            progress_lock.close()
            progress_lock = None
            raise ValueError('Metadata inventory is already running') from None
        plan_path = directory / 'plan.json'
        if progress_path_is_link(plan_path) or progress_path_is_link(directory / 'observations.jsonl'):
            raise ValueError('Local plan or progress is a link')
        if plan_path.exists() and plan_path.read_bytes() != raw:
            raise ValueError('Local frozen plan differs')
        if not plan_path.exists():
            plan_path.write_bytes(raw)
        progress_path = directory / 'observations.jsonl'
        observed = load_progress(progress_path, symbols)
        from xtquant import xtdata
        api = xtdata
        connection = verify_connection(api, root)
        sentinel(api)
        started = time.monotonic()
        with progress_path.open('a', encoding='utf-8', newline='\n') as output:
            for index in range(len(observed), len(symbols)):
                code = symbols[index]
                try:
                    row = observation(code, api.get_instrument_detail(code))
                except (ConnectionError, TimeoutError, OSError):
                    raise
                except Exception as exc:
                    row = dict(code=code, status='INSTRUMENT_DETAIL_ERROR',
                               error_type=type(exc).__name__, error=_redact(str(exc), config))
                row['observed_utc'] = datetime.now(timezone.utc).isoformat()
                output.write(json.dumps(row, ensure_ascii=True, sort_keys=True) + '\n')
                observed.append(row)
                if (index + 1) % 500 == 0 or index + 1 == len(symbols):
                    output.flush()
                    os.fsync(output.fileno())
                    sentinel(api)
                    print(json.dumps(dict(status='METADATA_PROGRESS', completed=index + 1,
                                          total=len(symbols))), flush=True)
        sentinel(api)
        counts = Counter(r['status'] for r in observed)
        valid_open_dates = [r for r in observed if r.get('open_date_valid')]
        mismatch = [r for r in observed if r.get('status') == 'OBSERVED' and not r.get('identity_matches')]
        exchange_mismatch = [r for r in observed if r.get('status') == 'OBSERVED'
                             and r.get('ExchangeID') not in ('', r['code'][-2:])]
        report = dict(status='TERMINAL_MARKET_METADATA_CAPTURED_NO_DOWNLOAD', production_writes=False,
            market_data_downloaded=False, cache_deleted=False, plan_sha256=args.plan_sha256,
            completed_utc=datetime.now(timezone.utc).isoformat(), connection=connection,
            counts=dict(counts), symbols=observed,
            limitations=['OpenDate and current metadata do not prove trading history or historical code continuity',
                         'No availability or source-quality claim is made for missing details',
                         'Beijing pre-exchange history remains outside the approved scope'])
        payload = json.dumps(report, ensure_ascii=True, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()
        digest = hashlib.sha256(payload).hexdigest()
        local = directory / ('metadata_' + digest + '.json')
        if progress_path_is_link(local):
            raise ValueError('Metadata report path is a link')
        if local.exists() and local.read_bytes() != payload:
            raise ValueError('Existing local metadata differs')
        if not local.exists():
            local.write_bytes(payload)
        remote = posixpath.join(parent, 'hikyuu_terminal_samples', 'market-metadata-' + digest + '.json')
        write_remote(sftp, remote, payload)
        print(json.dumps(dict(status=report['status'], symbols=len(observed), counts=dict(counts),
            invalid_open_dates=len(observed) - len(valid_open_dates), identity_mismatches=len(mismatch),
            exchange_mismatches=len(exchange_mismatch),
            open_after_window=sum(r['OpenDate'] > '20240306' for r in valid_open_dates),
            exception_examples=[r['code'] for r in observed if r['status'] != 'OBSERVED'][:5],
            elapsed_seconds=round(time.monotonic() - started, 2),
            production_writes=False, market_data_downloaded=False, cache_deleted=False,
            sha256=digest, remote=remote, local=str(local)), ensure_ascii=False), flush=True)
    except Exception as exc:
        raise SystemExit(_redact(type(exc).__name__ + ': ' + str(exc), config)) from None
    finally:
        if progress_lock is not None:
            progress_lock.seek(0)
            msvcrt.locking(progress_lock.fileno(), msvcrt.LK_UNLCK, 1)
            progress_lock.close()
        if api is not None:
            api.disconnect()
        if sftp is not None:
            sftp.close()
        if ssh is not None:
            ssh.close()


if __name__ == '__main__':
    main()
