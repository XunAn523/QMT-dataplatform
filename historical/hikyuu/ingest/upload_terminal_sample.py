"""Publish the verified small sample to a separate SFTP evidence directory."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import posixpath
import socket
import stat
import uuid


def sha(data):
    return hashlib.sha256(data).hexdigest()


def sample_files(report_path):
    report_path = Path(report_path).resolve(strict=True)
    report_bytes = report_path.read_bytes()
    report = json.loads(report_bytes)
    if report.get('status') in ('CHUNK_CAPTURED_NOT_UPLOADED', 'EMPTY_SOURCE_NOT_ACCEPTED'):
        from historical.hikyuu.ingest.terminal_minute_chunk_bundle import bundle_files
        return bundle_files(report_path)
    if report['status'] == 'ADJUSTMENT_EVIDENCE_CAPTURED_NOT_ACCEPTED':
        return adjustment_files(report_path, report_bytes, report)
    if report['status'] != 'PROVISIONAL_CANDIDATES_NOT_IMPORT_APPROVED':
        raise ValueError('Unexpected candidate status')
    source_path = report_path.parent.parent / 'manifest.json'
    source_bytes = source_path.read_bytes()
    if sha(source_bytes) != report['source_manifest_sha256']:
        raise ValueError('Source manifest changed')
    source = json.loads(source_bytes)
    if source['status'] != 'SAMPLE_COLLECTED_NOT_ACCEPTED':
        raise ValueError('Incomplete source')
    expected = {'1d': 'day_k', '1m': 'min_k', '5m': 'min5_k'}
    periods = sorted(x['period'] for x in source['periods'])
    if periods not in (sorted(expected), ['1m']):
        raise ValueError('Unexpected source periods')
    if sorted(x['period'] for x in report['periods']) != periods:
        raise ValueError('Unexpected candidate periods')
    files = {'source-manifest.json': source_bytes, 'candidate-report.json': report_bytes}
    for items, folder, field in ((source['periods'], source_path.parent, 'file'),
                                 (report['periods'], report_path.parent, 'candidate')):
        for item in items:
            name = (item['period'] + '-raw.csv' if field == 'file'
                    else expected[item['period']] + '-candidate.jsonl')
            if item[field] != name:
                raise ValueError('Unexpected sample filename')
            data = (folder / name).read_bytes()
            if sha(data) != item['sha256']:
                raise ValueError('Sample file hash mismatch: ' + name)
            files[name] = data
    if sum(len(v) for v in files.values()) > 20 * 1024 * 1024:
        raise ValueError('Small sample size limit exceeded')
    manifest = {'schema': ('hikyuu-terminal-minute-sample-v1' if periods == ['1m']
                           else 'hikyuu-terminal-sample-v1'), 'code': source['code'],
                'day': source['day'], 'database_written': False,
                'files': {name: {'bytes': len(data), 'sha256': sha(data)}
                          for name, data in sorted(files.items())}}
    files['bundle.json'] = json.dumps(manifest, sort_keys=True, indent=2).encode()
    return files


def adjustment_files(report_path, report_bytes, report):
    if ((report.get('symbol'), report.get('event_date')) not in {
            ('600000.SH', '20200723'), ('600894.SH', '20060417'), ('000523.SZ', '20051230')}
            or report.get('dividend_snapshot_stable') is not True):
        raise ValueError('Unexpected or unstable adjustment evidence')
    expected = {window + '-' + mode + '.csv'
                for window in ('wide', 'short') for mode in ('none', 'back', 'back_ratio')}
    expected.update(('dividends-before.csv', 'dividends-after.csv'))
    items = report['files']
    if len(items) != len(expected) or {item['file'] for item in items} != expected:
        raise ValueError('Unexpected adjustment file inventory')
    files = {'adjustment-manifest.json': report_bytes}
    for item in items:
        path = report_path.parent / item['file']
        if path.is_symlink() or path.resolve().parent != report_path.parent:
            raise ValueError('Adjustment file must remain in sample directory')
        if path.stat().st_size > 20 * 1024 * 1024:
            raise ValueError('Small sample size limit exceeded')
        data = path.read_bytes()
        if sha(data) != item['sha256']:
            raise ValueError('Sample file hash mismatch: ' + item['file'])
        files[item['file']] = data
    if sum(map(len, files.values())) > 20 * 1024 * 1024:
        raise ValueError('Small sample size limit exceeded')
    manifest = {'schema': 'hikyuu-terminal-adjustment-v1', 'code': report['symbol'],
                'event_date': report['event_date'], 'database_written': False,
                'files': {name: {'bytes': len(data), 'sha256': sha(data)}
                          for name, data in sorted(files.items())}}
    files['bundle.json'] = json.dumps(manifest, sort_keys=True, indent=2).encode()
    return files


def check_remote(sftp, root, files):
    if not stat.S_ISDIR(sftp.lstat(root).st_mode):
        raise ValueError('Remote sample must be a directory')
    if set(sftp.listdir(root)) != set(files):
        raise ValueError('Remote file inventory mismatch')
    for name, data in files.items():
        path = posixpath.join(root, name)
        metadata = sftp.lstat(path)
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_size != len(data):
            raise ValueError('Remote file type or size mismatch')
        with sftp.open(path, 'rb') as stream:
            if sha(stream.read(len(data) + 1)) != sha(data):
                raise ValueError('Remote file hash mismatch')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report', type=Path, required=True)
    args = parser.parse_args()
    if os.name != 'nt' or socket.gethostname().casefold() != 'xuanling07':
        raise ValueError('Run on designated remote Windows xuanling07')
    files = sample_files(args.report)
    # Reuse existing strict-known-hosts authentication, using the old delivery venv.
    from historical.qmt_kline.delivery.windows_daily_sftp_cli import (
        config_from_environment, connect_sftp, _redact,
    )
    config = config_from_environment(os.environ)
    if posixpath.basename(config.remote_root) != 'qmt_kline':
        raise ValueError('Review unexpected legacy SFTP destination')
    remote_root = posixpath.join(posixpath.dirname(config.remote_root), 'hikyuu_terminal_samples')
    bundle_id = 'sample_' + sha(files['bundle.json'])[:24]
    final = posixpath.join(remote_root, bundle_id)
    ssh = sftp = None
    try:
        ssh, sftp = connect_sftp(config)
        try:
            info = sftp.lstat(remote_root)
        except FileNotFoundError:
            sftp.mkdir(remote_root, mode=0o750)
            info = sftp.lstat(remote_root)
        if not stat.S_ISDIR(info.st_mode):
            raise ValueError('Evidence root is not a regular directory')
        try:
            sftp.lstat(final)
        except FileNotFoundError:
            temporary = final + '.partial-' + uuid.uuid4().hex
            sftp.mkdir(temporary, mode=0o750)
            for name, data in files.items():
                with sftp.open(posixpath.join(temporary, name), 'wb') as stream:
                    stream.write(data)
            check_remote(sftp, temporary, files)
            sftp.rename(temporary, final)
        check_remote(sftp, final, files)
        receipt = {'status': 'SAMPLE_SFTP_VERIFIED_NOT_IMPORTED', 'remote_directory': final,
                   'bundle_sha256': sha(files['bundle.json']), 'files': len(files),
                   'bytes': sum(len(v) for v in files.values()),
                   'database_written': False, 'cache_deleted': False}
        destination = args.report.resolve().parent / ('upload-' + uuid.uuid4().hex + '.json')
        destination.write_text(json.dumps(receipt, indent=2), encoding='utf-8')
        print(json.dumps(receipt, indent=2))
        print('LOCAL_RECEIPT: ' + str(destination))
    except Exception as exc:
        raise SystemExit(_redact(type(exc).__name__ + ': ' + str(exc), config)) from None
    finally:
        if sftp is not None:
            sftp.close()
        if ssh is not None:
            ssh.close()


if __name__ == '__main__':
    main()
