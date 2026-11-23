"""Hash-bound read-only snapshot of one terminal minute cache's decoded records."""
import csv
import hashlib
import io
import json
from pathlib import Path

from historical.hikyuu.ingest.inspect_terminal_cache_coverage import rows_map


def sha(value):
    return hashlib.sha256(value).hexdigest()


def build_cache_bundle(report, raw):
    if (report.get('status') != 'CACHE_COVERAGE_INSPECTED_NO_DELETION'
            or report.get('production_writes') is not False or report.get('cache_deleted') is not False
            or report.get('market_data_downloaded') is not False or report.get('file_stable') is not True
            or report.get('ack_verified') is not True):
        raise ValueError('Stable cache and verified source ACK required')
    rows = list(csv.DictReader(io.StringIO(raw.decode('utf-8-sig'))))
    if len(rows_map(rows)) != report['cached_rows']:
        raise ValueError('Cache snapshot row count changed')
    if len(raw) > 20 * 1024 * 1024:
        raise ValueError('Cache snapshot exceeds inspection size limit')
    files = {'cache-snapshot.json': json.dumps(report, ensure_ascii=True, sort_keys=True, indent=2).encode(),
             'cache-raw.csv': raw}
    bundle = dict(schema='hikyuu-terminal-minute-cache-snapshot-v1', code=report['code'],
                  database_written=False, cache_deleted=False,
                  files={name: dict(bytes=len(value), sha256=sha(value)) for name, value in sorted(files.items())})
    files['bundle.json'] = json.dumps(bundle, sort_keys=True, indent=2).encode()
    return files


def load_cache_bundle(directory, expected_hash):
    directory = Path(directory).resolve(strict=True)
    path = directory / 'bundle.json'
    if path.is_symlink():
        raise ValueError('Bundle symlink refused')
    payload = path.read_bytes()
    if sha(payload) != expected_hash:
        raise ValueError('Cache bundle hash mismatch')
    bundle = json.loads(payload)
    if (bundle.get('schema') != 'hikyuu-terminal-minute-cache-snapshot-v1'
            or bundle.get('database_written') is not False or bundle.get('cache_deleted') is not False
            or set(bundle.get('files', {})) != {'cache-snapshot.json', 'cache-raw.csv'}):
        raise ValueError('Unexpected cache bundle inventory')
    data = {}
    for name in bundle['files']:
        path = directory / name
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 20*1024*1024:
            raise ValueError('Unexpected cache evidence file')
        data[name] = path.read_bytes()
        if (len(data[name]) != bundle['files'][name]['bytes']
                or sha(data[name]) != bundle['files'][name]['sha256']):
            raise ValueError('Cache evidence changed: ' + name)
    report = json.loads(data['cache-snapshot.json'])
    if report.get('code') != bundle.get('code'):
        raise ValueError('Cache evidence identity mismatch')
    rebuilt = build_cache_bundle(report, data['cache-raw.csv'])
    if rebuilt['bundle.json'] != payload:
        raise ValueError('Cache evidence cannot be reproduced')
    return report, list(csv.DictReader(io.StringIO(data['cache-raw.csv'].decode('utf-8-sig'))))
