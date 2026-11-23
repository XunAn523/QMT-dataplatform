"""Download pinned official TDX finance ZIPs without touching ClickHouse."""
import argparse
import datetime as dt
import hashlib
import io
import json
import os
from pathlib import Path
import zipfile
from zoneinfo import ZoneInfo

from import_first_daily_batch import durable_json
from probe_official_history_finance_manifest import DEFAULT_TDX_HOST, GUI_SHA256, parse_manifest
from test_qmt_isolated import BASE

MANIFEST_SHA256 = '44c912d37d0ec9e84d809986e18d19caea880411c23cc39a7b6fdbd1b047309d'
MAX_ARCHIVE_BYTES = 20_000_000


def load_pinned_manifest(folder):
    folder = Path(folder).resolve()
    if not folder.is_relative_to(BASE.resolve()):
        raise ValueError('Manifest must be inside the migration evidence directory')
    report = json.loads((folder / 'report.json').read_text(encoding='utf-8'))
    raw = (folder / 'gpcw.txt').read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    entries = parse_manifest(raw)
    if (report.get('status') != 'OFFICIAL_HISTORY_MANIFEST_ONLY'
            or report.get('gui_sha256') != GUI_SHA256
            or digest != MANIFEST_SHA256
            or report.get('manifest_sha256') != digest
            or report.get('archive_count') != len(entries)
            or report.get('total_archive_bytes') != sum(entry['bytes'] for entry in entries)
            or report.get('tdx_host') != DEFAULT_TDX_HOST
            or report.get('tdx_port') != 7709
            or json.loads((folder / 'manifest.json').read_text(encoding='utf-8')) != entries):
        raise ValueError('Official finance catalogue or receipt changed')
    if any(entry['bytes'] > MAX_ARCHIVE_BYTES for entry in entries):
        raise ValueError('Official finance archive exceeds reviewed size bound')
    return entries, report


def validate_archive(data, entry):
    if not isinstance(data, (bytes, bytearray)):
        raise ValueError('TDX finance archive response was not binary')
    data = bytes(data)
    if len(data) != entry['bytes'] or hashlib.md5(data).hexdigest() != entry['md5']:
        raise ValueError('Official finance archive size or MD5 mismatch: ' + entry['filename'])
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        members = [item for item in archive.infolist() if not item.is_dir()]
        names = [item.filename for item in members]
        expected = entry['filename'][:-4] + '.dat'
        if names != [expected] or members[0].file_size > 250_000_000:
            raise ValueError('Unexpected finance ZIP member list: ' + entry['filename'])
        if archive.testzip() is not None:
            raise ValueError('Finance ZIP CRC failed: ' + entry['filename'])
    return data


def fetch_archive(host, port, filename):
    from pytdx.hq import TdxHq_API
    api = TdxHq_API()
    if not api.connect(host, port, time_out=10):
        raise ConnectionError('Official TDX finance server connection failed')
    try:
        return api.get_report_file_by_size('tdxfin/' + filename)
    finally:
        api.disconnect()


def save_verified(path, data):
    temporary = path.with_suffix('.part')
    with temporary.open('wb') as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest-dir', type=Path, required=True)
    selection = parser.add_mutually_exclusive_group(required=True)
    selection.add_argument('--one', help='One gpcw file date, YYYYMMDD')
    selection.add_argument('--all', action='store_true')
    parser.add_argument('--as-of', default=dt.datetime.now(ZoneInfo('Asia/Shanghai')).date().isoformat())
    args = parser.parse_args()
    as_of = dt.date.fromisoformat(args.as_of)
    if as_of > dt.datetime.now(ZoneInfo('Asia/Shanghai')).date():
        raise ValueError('As-of date cannot be in the future')
    entries, receipt = load_pinned_manifest(args.manifest_dir)
    eligible = [item for item in entries if dt.datetime.strptime(str(item['file_date']), '%Y%m%d').date() <= as_of]
    if args.one:
        eligible = [item for item in eligible if str(item['file_date']) == args.one]
        if len(eligible) != 1:
            raise ValueError('Selected finance file is absent or later than as-of date')
    out = BASE / ('official_history_archives_' + MANIFEST_SHA256[:12])
    archives = out / 'archives'
    archives.mkdir(parents=True, exist_ok=True)
    report = dict(status='RUNNING', production_writes=False, as_of=as_of.isoformat(),
                  manifest_sha256=MANIFEST_SHA256, manifest_directory=str(args.manifest_dir),
                  output_directory=str(out), selected_files=len(eligible),
                  skipped_future_files=len(entries) - len([item for item in entries if
                      dt.datetime.strptime(str(item['file_date']), '%Y%m%d').date() <= as_of]),
                  verified_files=0, downloaded_files=0, verified_bytes=0)
    durable_json(out / 'progress.json', report)
    try:
        for index, entry in enumerate(eligible, 1):
            report['current_file'] = entry['filename']
            path = archives / entry['filename']
            if path.exists():
                validate_archive(path.read_bytes(), entry)
                action = 'REUSED_VERIFIED'
            else:
                data = validate_archive(fetch_archive(receipt['tdx_host'], receipt['tdx_port'], entry['filename']), entry)
                save_verified(path, data)
                report['downloaded_files'] += 1
                action = 'DOWNLOADED_VERIFIED'
            report['verified_files'] += 1
            report['verified_bytes'] += entry['bytes']
            durable_json(out / 'progress.json', report)
            print(json.dumps(dict(index=index, total=len(eligible), file=entry['filename'],
                                  status=action, bytes=entry['bytes']), ensure_ascii=False), flush=True)
        report['status'] = 'ARCHIVES_VERIFIED_NO_DATABASE_WRITES'
    except Exception as exc:
        report['status'] = 'STOPPED_NO_DATABASE_WRITES'
        report['error'] = str(exc)
        raise
    finally:
        durable_json(out / 'progress.json', report)
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
