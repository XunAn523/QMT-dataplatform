"""One-file reversible live-cache cleanup trial after full server reconciliation."""
import argparse
import csv
import hashlib
import io
import json
import os
from pathlib import Path
import posixpath
import socket
import stat

from historical.hikyuu.ingest.collect_terminal_sample import FIELDS, verify_connection
from historical.hikyuu.ingest.inspect_terminal_cache_coverage import file_snapshot, rows_map
from historical.hikyuu.ingest.receive_terminal_minute_ack import verify_ack
from historical.hikyuu.ingest.run_terminal_holdings_backfill import save
from historical.hikyuu.ingest.terminal_cache_ack import validate_ack
from historical.hikyuu.ingest.windows_cache_quarantine import quarantine, delete_verified_quarantine, check_path


def remote_file(sftp, path):
    info = sftp.lstat(path)
    if not stat.S_ISREG(info.st_mode) or info.st_size > 65536:
        raise ValueError('Unexpected server receipt')
    with sftp.open(path, 'rb') as stream:
        content = stream.read(65537)
    if len(content) != info.st_size:
        raise ValueError('Server receipt changed while reading')
    return content


def verify_reacquired(source_rows, returned_rows):
    source = rows_map([row for row in source_rows if row['source_index'][:8] == '20240306'])
    observed = rows_map(returned_rows)
    if not source or source != observed:
        raise ValueError('Terminal reacquired minute rows differ from acknowledged source')
    return len(source)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--terminal', type=Path, required=True)
    parser.add_argument('--manifest', type=Path, required=True)
    parser.add_argument('--upload-receipt', type=Path, required=True)
    parser.add_argument('--cache-report', type=Path, required=True)
    parser.add_argument('--snapshot-sha256', required=True)
    args = parser.parse_args()
    if os.name != 'nt' or socket.gethostname().casefold() != 'xuanling07':
        raise ValueError('Run on designated Windows host')
    root = args.terminal.resolve(strict=True)
    manifest = args.manifest.resolve(strict=True)
    upload = args.upload_receipt.resolve(strict=True)
    report_path = args.cache_report.resolve(strict=True)
    if upload.parent != manifest.parent or report_path.parent != manifest.parent:
        raise ValueError('Evidence files must belong to the same chunk')
    cache_report = json.loads(report_path.read_text(encoding='utf-8'))
    if (cache_report.get('evidence_sha256') != args.snapshot_sha256
            or cache_report.get('code') != '600519.SH' or cache_report.get('file_stable') is not True):
        raise ValueError('Unexpected local cache evidence')
    chunk = json.loads(manifest.read_text(encoding='utf-8'))
    chunk_hash = json.loads(upload.read_text(encoding='utf-8'))['bundle_sha256']
    if len(chunk_hash) != 64 or any(c not in '0123456789abcdef' for c in chunk_hash):
        raise ValueError('Invalid source bundle hash')
    if len(args.snapshot_sha256) != 64 or any(c not in '0123456789abcdef' for c in args.snapshot_sha256):
        raise ValueError('Invalid cache snapshot hash')
    from historical.qmt_kline.delivery.windows_daily_sftp_cli import config_from_environment, connect_sftp, _redact
    config = config_from_environment(os.environ)
    if posixpath.basename(config.remote_root) != 'qmt_kline':
        raise ValueError('Unexpected SFTP root')
    parent = posixpath.dirname(config.remote_root)
    server_cache_ack = posixpath.join(parent, 'hikyuu_terminal_cache_acks', args.snapshot_sha256 + '.json')
    server_chunk_ack = posixpath.join(parent, 'hikyuu_terminal_acks', chunk_hash + '.json')
    repo = Path(__file__).resolve().parents[3]
    trial = repo / 'artifacts/historical/hikyuu/terminal_cache_cleanup_trial' / ('600519_' + args.snapshot_sha256[:16])
    trial.mkdir(parents=True, exist_ok=True)
    check_path(trial)
    if not trial.resolve().is_relative_to(repo.resolve()):
        raise ValueError('Trial directory outside repository')
    state_path = trial / 'state.json'
    if state_path.exists() or state_path.is_symlink():
        raise ValueError('Existing cleanup attempt requires review; do not repeat')
    name = '600519.DAT.' + args.snapshot_sha256[:16] + '.quarantine'
    saved = trial / name
    ssh = sftp = api = None
    state = dict(status='INITIALIZING', production_writes=False, cache_deleted=False,
                 source_path=None, quarantine_path=str(saved))
    try:
        ssh, sftp = connect_sftp(config)
        original_ack = remote_file(sftp, server_chunk_ack)
        verify_ack(manifest, upload, original_ack)
        data = validate_ack(json.loads(remote_file(sftp, server_cache_ack)), args.snapshot_sha256, '600519.SH')
        if data['cache_file'] != cache_report['file'] or data['rows'] != cache_report['cached_rows']:
            raise ValueError('Server and local cache evidence differ')
        from xtquant import xtdata
        api = xtdata
        connection = verify_connection(api, root)
        data_dir = Path(connection['data_directory']).resolve(strict=True)
        original = data_dir / 'SH' / '60' / '600519.DAT'
        if os.path.normcase(str(original)) != os.path.normcase(data['cache_path']):
            raise ValueError('Server receipt names a different cache file')
        state.update(status='MOVE_PENDING_OR_ATTEMPTED', source_path=str(original),
                     snapshot_sha256=args.snapshot_sha256, expected=data['cache_file'])
        save(state_path, state)
        quarantine(original, trial, data['cache_file'], destination_name=name)
        state['status'] = 'QUARANTINED_ORIGINAL_PRESERVED'
        save(state_path, state)
        # Prove the still-running terminal can recreate the verified test day's cache.
        api.download_history_data('600519.SH', '1m', '20240306000000', '20240306235959', incrementally=False)
        frame = api.get_local_data(FIELDS, ['600519.SH'], period='1m', start_time='20240306000000',
            end_time='20240306235959', count=-1, dividend_type='none', fill_data=False,
            data_dir=str(data_dir)).get('600519.SH')
        if frame is None or not original.is_file():
            raise ValueError('Terminal did not recreate minute cache')
        source_bytes = (manifest.parent / '1m-raw.csv').read_bytes()
        if hashlib.sha256(source_bytes).hexdigest() != chunk['raw_sha256']:
            raise ValueError('Acknowledged source changed')
        source_rows = list(csv.DictReader(io.StringIO(source_bytes.decode('utf-8-sig'))))
        returned_rows = list(csv.DictReader(io.StringIO(frame.to_csv(index=True, index_label='source_index'))))
        count = verify_reacquired(source_rows, returned_rows)
        connected_dir = api.get_data_dir()
        if not connected_dir or os.path.normcase(str(Path(connected_dir).resolve())) != os.path.normcase(str(data_dir)):
            raise ValueError('Terminal connection or data directory changed after cleanup')
        new_file = file_snapshot(original)
        state.update(status='REACQUISITION_VERIFIED', reacquired_rows=count, replacement_cache=new_file)
        save(state_path, state)
        state['status'] = 'QUARANTINE_DELETE_PENDING_OR_ATTEMPTED'
        save(state_path, state)
        deleted = delete_verified_quarantine(saved, data['cache_file'])
        state.update(status='CACHE_TRIAL_VERIFIED', cache_deleted=True,
                     quarantined_file_deleted=deleted['deleted'], deleted_bytes=deleted['bytes'])
        save(state_path, state)
        print(json.dumps(dict(status=state['status'], production_writes=False, cache_deleted=True,
            original_cache_deleted_bytes=deleted['bytes'], reacquired_rows=count,
            replacement_cache_bytes=new_file['bytes'], report=str(state_path)), ensure_ascii=False), flush=True)
    except Exception as exc:
        # If the terminal did not create a replacement file, put the original back.
        original = Path(state['source_path']) if state.get('source_path') else None
        if original and saved.is_file() and not original.exists():
            try:
                quarantine(saved, original.parent, state['expected'], destination_name=original.name)
                state['original_restored'] = True
            except Exception:
                state['original_restored'] = False
        delete_uncertain = (state.get('status') == 'QUARANTINE_DELETE_PENDING_OR_ATTEMPTED'
                            and not saved.exists())
        state.update(status='CACHE_TRIAL_STOPPED_REQUIRES_REVIEW',
                     cache_deleted=None if delete_uncertain else False,
                     quarantine_exists=saved.exists(), error_type=type(exc).__name__)
        save(state_path, state)
        print(json.dumps(dict(status=state['status'], cache_deleted=state['cache_deleted'],
            quarantine_exists=state['quarantine_exists'], restored=state.get('original_restored'),
            report=str(state_path)), ensure_ascii=False), flush=True)
        raise SystemExit(_redact(type(exc).__name__ + ': ' + str(exc), config)) from None
    finally:
        if api is not None:
            api.disconnect()
        if sftp is not None:
            sftp.close()
        if ssh is not None:
            ssh.close()


if __name__ == '__main__':
    main()
