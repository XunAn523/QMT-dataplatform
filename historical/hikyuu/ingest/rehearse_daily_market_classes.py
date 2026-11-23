"""Verify a captured four-class bundle in isolated Hikyuu databases only."""
import argparse
import csv
from datetime import date
import hashlib
import io
import json
from pathlib import Path
import re
import tempfile

from historical.hikyuu.ingest import rehearse_daily_periods as rehearsal
from historical.hikyuu.ingest.daily_market_bundle import bundle_files, sha
from historical.hikyuu.ingest.terminal_long_period_evidence import natural_period_end

SYMBOLS = ('600519.SH', '510300.SH', '000001.SH', '920339.BJ')
DAY = '2026-11-03'


def load_bundle(folder, digest):
    if not re.fullmatch(r'[0-9a-f]{64}', digest):
        raise ValueError('Invalid bundle digest')
    folder = Path(folder)
    if folder.is_symlink() or not folder.is_dir():
        raise ValueError('Invalid bundle directory')
    def read(name, limit):
        if Path(name).name != name or '/' in name or '\\' in name:
            raise ValueError('Invalid file name')
        path = folder/name
        if path.is_symlink() or not path.is_file() or path.stat().st_size > limit:
            raise ValueError('Invalid bundle file')
        return path.read_bytes()
    raw = read('bundle.json', 65536)
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError('Bundle digest mismatch')
    meta = json.loads(raw)
    if (meta.get('schema') != 'terminal-daily-class-probe-v1' or meta.get('symbols') != list(SYMBOLS)
            or meta.get('trade_day') != DAY or meta.get('adjustment') != 'none'
            or meta.get('volume_policy') != 'SOURCE_UNCHANGED'
            or meta.get('database_written') is not False or meta.get('cache_deleted') is not False):
        raise ValueError('Unexpected bundle metadata')
    inventory = meta.get('files')
    if not isinstance(inventory, dict) or len(inventory) > 52:
        raise ValueError('Unexpected file inventory')
    files, size = {}, 0
    for name, item in inventory.items():
        if not re.fullmatch(r'[0-9]{6}_(SH|SZ|BJ)__(manifest\.json|[A-Za-z0-9]+-(raw|full-response)\.csv)', name):
            raise ValueError('Unexpected bundle filename')
        data = read(name, 20*1024*1024)
        size += len(data)
        if size > 20*1024*1024 or len(data) != item.get('bytes') or hashlib.sha256(data).hexdigest() != item.get('sha256'):
            raise ValueError('Bundle file mismatch')
        files[name] = data
    output = {}
    for symbol in SYMBOLS:
        prefix = symbol.replace('.', '_')+'__'
        manifest = json.loads(files[prefix+'manifest.json'])
        if (manifest.get('schema') != 'terminal-daily-market-candidate-v1'
                or manifest.get('status') != 'SOURCE_CAPTURED_NOT_ACCEPTED'
                or manifest.get('code') != symbol or manifest.get('trade_day') != DAY
                or manifest.get('adjustment') != 'none' or manifest.get('fill_data') is not False
                or manifest.get('volume_policy') != 'SOURCE_UNCHANGED'
                or manifest.get('database_written') is not False or manifest.get('cache_deleted') is not False):
            raise ValueError('Unexpected source manifest')
        periods = manifest.get('periods', [])
        if [p.get('period') for p in periods] != list(rehearsal.PERIOD_TABLE):
            raise ValueError('Unexpected source periods')
        source, opened, legacy_files = {}, {}, {}
        for item in periods:
            period = item['period']
            if 'file' in item:
                data = files[prefix+item['file']]
                if hashlib.sha256(data).hexdigest() != item.get('sha256'):
                    raise ValueError('Source file does not match manifest')
            if item.get('status') != 'SOURCE_CAPTURED_NOT_ACCEPTED':
                continue
            if item.get('file') != period+'-raw.csv':
                raise ValueError('Unexpected captured source file')
            rows = list(csv.DictReader(io.StringIO(data.decode('utf-8-sig'))))
            if not rows or len(rows) > 1000 or len(rows) != item.get('rows'):
                raise ValueError('Unexpected source row count')
            if period in rehearsal.LONG:
                expected = natural_period_end(period, date.fromisoformat(DAY)).strftime('%Y%m%d')
                if len(rows) != 1 or rows[0]['source_index'] != expected:
                    raise ValueError('Unexpected long-period label')
                opened[period] = dict(status='DATA', last_index=expected,
                                      last_values={k:v for k,v in rows[0].items() if k != 'source_index'})
            else:
                name = period+'-20261103.csv'
                legacy_files[name] = data
                source[period] = dict(views=[{}, dict(end='20261103', status='DATA',
                                                     sha256=hashlib.sha256(data).hexdigest())])
        output[symbol] = (legacy_files, source, opened)
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sample', required=True, type=Path)
    parser.add_argument('--bundle-sha256', required=True)
    args = parser.parse_args()
    bundle = load_bundle(args.sample, args.bundle_sha256)
    result = []
    for symbol in SYMBOLS:
        print(json.dumps(dict(event='CLASS_REHEARSAL_STARTED', code=symbol)), flush=True)
        prefix = symbol.replace('.','_')+'__'
        source_manifest = json.loads((args.sample/(prefix+'manifest.json')).read_bytes())
        raw_files = {item['file']:(args.sample/(prefix+item['file'])).read_bytes()
                     for item in source_manifest['periods'] if 'file' in item}
        per_symbol = bundle_files(source_manifest,raw_files)
        with tempfile.TemporaryDirectory(prefix='hikyuu-daily-coordinator-') as tmp:
            staged = Path(tmp)
            for name,data in per_symbol.items(): (staged/name).write_bytes(data)
            report = rehearsal.main(['--sample', str(args.sample), '--bundle-sha256', args.bundle_sha256],
                                    evidence_loader=lambda folder, digest: bundle[symbol], symbol=symbol,
                                    synthetic=False, verbose_all=True, exercise_publication=True, exercise_revision=True,
                                    candidate_bundle=(staged,sha(per_symbol['bundle.json'])))
        entries = report['source']
        failures = [table for table, item in entries.items()
                    if item.get('status') != 'ENCODED_FOR_ISOLATED_TEST'
                    or item.get('client_status') != 'BROAD_QUERY_MATCH'
                    or item.get('latest_index_status') != 'LATEST_INDEX_QUERY_MATCH']
        item = dict(code=symbol, periods=len(entries), failed_periods=failures,
                    publications_replayed=len(report['scratch_publication']),
                    synthetic_revisions_replayed=len(report['scratch_revisions']),
                    insert_implementation='DAILY_MARKET_INSERT',
                    revision_implementation='DAILY_MARKET_REVISION',
                    coordinator_status=(report.get('scratch_coordinator') or {}).get('status'),
                    server_implementation='RUN_DAILY_MARKET_DELIVERY',
                    pilot_client_query_samples=report.get('pilot_client_query_samples'),
                    calendar_evidence='SYNTHETIC_TEST_ONLY',
                    scratch_removed=report['scratch_removed'], production_writes=False)
        result.append(item)
        print(json.dumps(dict(event='CLASS_REHEARSAL_RESULT', **item)), flush=True)
    passed = all(not row['failed_periods'] and row['periods'] == 12 and row['publications_replayed'] == 12
                 and row['synthetic_revisions_replayed'] == 5
                 and row['pilot_client_query_samples'] == 12
                 and row['coordinator_status'] == 'COORDINATOR_INSERT_AND_REPLAY_PASSED'
                 and row['scratch_removed'] for row in result)
    print(json.dumps(dict(status='CLASS_REHEARSAL_PASSED_NOT_ACCEPTED' if passed else 'CLASS_REHEARSAL_REVIEW_REQUIRED',
                          symbols=len(result), production_writes=False, volume_policy='SOURCE_UNCHANGED',
                          trading_calendar_verified=False, historical_asof_verified=False)), flush=True)
    if not passed:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
