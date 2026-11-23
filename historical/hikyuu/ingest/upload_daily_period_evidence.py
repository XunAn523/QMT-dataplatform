"""Publish exact local multi-period evidence for isolated Hikyuu validation."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import socket
import sys

sys.path.insert(0, str(Path.cwd()))
from historical.hikyuu.ingest.run_terminal_holdings_backfill import deliver

CODE = '600519.SH'
PERIODS = ('1m', '5m', '15m', '30m', '1h', '60m', '2h', '120m', '1d', '1w', '1mon', '1q', '1hy', '1y')
LONG = ('1w', '1mon', '1q', '1hy', '1y')


def sha(value):
    return hashlib.sha256(value).hexdigest()


def evidence_files(manifest_path, inspection_path):
    manifest_path, inspection_path = Path(manifest_path), Path(inspection_path)
    if any(path.is_symlink() or not path.is_file() for path in (manifest_path, inspection_path)):
        raise ValueError('Evidence report missing or linked')
    source_raw, inspect_raw = manifest_path.read_bytes(), inspection_path.read_bytes()
    source, inspection = json.loads(source_raw), json.loads(inspect_raw)
    if (source.get('status') != 'PERIOD_PROBE_CAPTURED_NOT_ACCEPTED' or source.get('code') != CODE
            or source.get('adjustment') != 'none' or source.get('fill_data') is not False
            or source.get('database_written') is not False or source.get('cache_deleted') is not False
            or inspection.get('status') != 'PERIOD_EVIDENCE_INSPECTED_NOT_ACCEPTED'
            or inspection.get('code') != CODE or inspection.get('production_writes') is not False
            or inspection.get('history_download_requested') is not False or inspection.get('cache_deleted') is not False
            or os.path.normcase(str(Path(inspection.get('source_manifest', '')).resolve()))
            != os.path.normcase(str(manifest_path.resolve()))):
        raise ValueError('Unexpected evidence contract or source linkage')
    periods = source.get('periods', [])
    if [p.get('period') for p in periods] != list(PERIODS):
        raise ValueError('Unexpected source period inventory')
    open_end = inspection.get('open_end', [])
    if [p.get('period') for p in open_end] != list(LONG):
        raise ValueError('Unexpected long-period inspection inventory')
    files = {'period-source-manifest.json': source_raw, 'period-inspection-report.json': inspect_raw}
    for item in periods:
        views = item.get('views', [])
        if len(views) != 2 or [v.get('end') for v in views] != ['20261102', '20261103']:
            raise ValueError('Unexpected source sample dates')
        for view in views:
            if 'file' not in view:
                continue
            name = item['period'] + '-' + view['end'] + '.csv'
            path = manifest_path.parent/name
            if (view['file'] != name or path.is_symlink() or not path.is_file()
                    or path.resolve().parent != manifest_path.parent.resolve()):
                raise ValueError('Invalid source sample path')
            content = path.read_bytes()
            if sha(content) != view.get('sha256'):
                raise ValueError('Source sample changed: ' + name)
            files[name] = content
    if sum(map(len, files.values())) > 20 * 1024 * 1024:
        raise ValueError('Evidence exceeds transfer limit')
    bundle = dict(schema='terminal-daily-period-evidence-v1', code=CODE, adjustment='none',
                  database_written=False, cache_deleted=False,
                  files={name: dict(bytes=len(content), sha256=sha(content)) for name, content in sorted(files.items())})
    files['bundle.json'] = json.dumps(bundle, ensure_ascii=True, sort_keys=True, indent=2).encode()
    return files


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', required=True, type=Path)
    parser.add_argument('--inspection', required=True, type=Path)
    args = parser.parse_args()
    if os.name != 'nt' or socket.gethostname().casefold() != 'xuanling07':
        raise ValueError('Run on approved terminal host')
    files = evidence_files(args.source, args.inspection)
    from historical.qmt_kline.delivery.windows_daily_sftp_cli import config_from_environment, connect_sftp
    config = config_from_environment(os.environ)
    ssh = sftp = None
    try:
        ssh, sftp = connect_sftp(config)
        digest = deliver(sftp, config.remote_root, files)
        print(json.dumps(dict(status='DAILY_PERIOD_EVIDENCE_UPLOADED_NOT_ACCEPTED', bundle_sha256=digest,
                              files=len(files), bytes=sum(map(len, files.values())),
                              production_writes=False, cache_deleted=False), ensure_ascii=True), flush=True)
    finally:
        if sftp is not None:
            sftp.close()
        if ssh is not None:
            ssh.close()


if __name__ == '__main__':
    main()
