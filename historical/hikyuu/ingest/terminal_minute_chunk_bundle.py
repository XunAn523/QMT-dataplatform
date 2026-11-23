"""Bind raw data, conversion and transfer identities for one bounded 1m chunk."""
import csv
import hashlib
import io
import json
from datetime import datetime
from pathlib import Path

from historical.hikyuu.ingest.terminal_minute_chunk import convert_chunk


def sha(value):
    return hashlib.sha256(value).hexdigest()


def check_content(manifest, raw, candidate):
    if (manifest.get('status') not in ('CHUNK_CAPTURED_NOT_UPLOADED', 'EMPTY_SOURCE_NOT_ACCEPTED')
            or manifest.get('period') != '1m' or manifest.get('adjustment') != 'none'
            or manifest.get('fill_data') is not False or manifest.get('database_written') is not False
            or manifest.get('cache_deleted') is not False):
        raise ValueError('Unexpected chunk contract')
    if len(raw) + len(candidate) > 20 * 1024 * 1024:
        raise ValueError('Chunk exceeds bounded transfer size')
    if sha(raw) != manifest['raw_sha256']:
        raise ValueError('Raw hash mismatch')
    rows = list(csv.DictReader(io.StringIO(raw.decode('utf-8-sig'))))
    policy = manifest.get('chunk_policy')
    if policy not in (None, 'MARKET_QUARTER_92_V1', 'HOLDINGS_RECENT_20261103_V1'):
        raise ValueError('Unexpected chunk policy')
    if policy == 'MARKET_QUARTER_92_V1':
        effective = manifest.get('effective_start')
        if (not isinstance(effective, str) or len(effective) != 8 or not effective.isdigit()
                or not manifest['start'] <= effective <= manifest['end']
                or any(str(row.get('source_index', ''))[:8] < effective for row in rows)):
            raise ValueError('Invalid or violated exchange-listing boundary')
        if datetime.strptime(effective, '%Y%m%d').strftime('%Y%m%d') != effective:
            raise ValueError('Invalid exchange-listing boundary date')
    converted, summary = convert_chunk(manifest['code'], manifest['start'], manifest['end'], rows,
                                       market_quarter=policy == 'MARKET_QUARTER_92_V1',
                                       holdings_recent=policy == 'HOLDINGS_RECENT_20261103_V1')
    if (converted != candidate or summary != manifest['candidate']
            or len(rows) != manifest['source_rows']
            or bool(rows) != (manifest['status'] == 'CHUNK_CAPTURED_NOT_UPLOADED')
            or manifest.get('source_empty_not_proof_of_suspension') != (not bool(rows))):
        raise ValueError('Chunk conversion or metadata differs')
    return [json.loads(line) for line in candidate.splitlines()]


def bundle_files(manifest_path):
    manifest_path = Path(manifest_path).resolve(strict=True)
    raw_manifest = manifest_path.read_bytes()
    manifest = json.loads(raw_manifest)
    folder = manifest_path.parent
    files = {'chunk-manifest.json': raw_manifest}
    for name in ('1m-raw.csv', 'min_k-candidate.jsonl'):
        path = folder / name
        if path.is_symlink() or not path.is_file() or path.resolve().parent != folder:
            raise ValueError('Unexpected chunk file')
        files[name] = path.read_bytes()
    check_content(manifest, files['1m-raw.csv'], files['min_k-candidate.jsonl'])
    schema = {'MARKET_QUARTER_92_V1': 'hikyuu-terminal-minute-quarter-v1',
              'HOLDINGS_RECENT_20261103_V1': 'hikyuu-terminal-minute-holdings-recent-v1'}.get(
                  manifest.get('chunk_policy'), 'hikyuu-terminal-minute-chunk-v1')
    bundle = dict(schema=schema, code=manifest['code'],
        start=manifest['start'], end=manifest['end'], database_written=False,
        files={name: dict(bytes=len(data), sha256=sha(data)) for name, data in sorted(files.items())})
    files['bundle.json'] = json.dumps(bundle, sort_keys=True, indent=2).encode()
    return files


def load_chunk(folder, expected_hash):
    folder = Path(folder).resolve(strict=True)
    payload = (folder / 'bundle.json').read_bytes()
    if sha(payload) != expected_hash:
        raise ValueError('Bundle hash mismatch')
    bundle = json.loads(payload)
    expected = {'chunk-manifest.json', '1m-raw.csv', 'min_k-candidate.jsonl'}
    if (bundle.get('schema') not in ('hikyuu-terminal-minute-chunk-v1', 'hikyuu-terminal-minute-quarter-v1',
                                     'hikyuu-terminal-minute-holdings-recent-v1')
            or bundle.get('database_written') is not False or set(bundle.get('files', {})) != expected):
        raise ValueError('Unexpected bundle inventory')
    files = {}
    for name in expected:
        path = folder / name
        meta = bundle['files'][name]
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 20 * 1024 * 1024:
            raise ValueError('Unexpected chunk file')
        data = path.read_bytes()
        if len(data) != meta['bytes'] or sha(data) != meta['sha256']:
            raise ValueError('Chunk file changed: ' + name)
        files[name] = data
    manifest = json.loads(files['chunk-manifest.json'])
    expected_schema = {'MARKET_QUARTER_92_V1': 'hikyuu-terminal-minute-quarter-v1',
                       'HOLDINGS_RECENT_20261103_V1': 'hikyuu-terminal-minute-holdings-recent-v1'}.get(
                           manifest.get('chunk_policy'), 'hikyuu-terminal-minute-chunk-v1')
    if bundle['schema'] != expected_schema:
        raise ValueError('Bundle schema and chunk policy differ')
    if any(bundle[key] != manifest[key] for key in ('code', 'start', 'end')):
        raise ValueError('Bundle identity mismatch')
    return bundle, manifest, check_content(manifest, files['1m-raw.csv'], files['min_k-candidate.jsonl'])
