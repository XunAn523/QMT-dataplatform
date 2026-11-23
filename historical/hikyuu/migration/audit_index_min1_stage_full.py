"""Read-only exact audit of the complete pinned 1-minute index staging table."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

from build_index_min1_stage import (
    ROW_BYTES, rowbinary_digest, scope_counts, table_count)
from collect_index_day_source import EXPECTED_IDENTITY_SHA256, source_identity
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from preflight_index_min1_import import (
    EXPECTED_ROWS, LIVE_TABLE, LIVE_UUID, STAGE_TABLE, load_source,
    validate_table)
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


CONTROL = BASE / 'index_min1_stage_full_audit'
EXPECTED = {
    'BJ': dict(rows=150479, identities=1, batches=1, inserted=1,
               sha256='a4f6d963f9d4f89a1739a51a6bc47ec0d46bed85e4e66f5d256c83022df0336e',
               directory=BASE / 'index_min1_stage_build/bj_3dsxmk0n',
               stage_rows={'BJ': 150479, 'SH': 0, 'SZ': 0}),
    'SH': dict(rows=30580437, identities=209, batches=27, inserted=27,
               sha256='5da98ed1f1246f829d588627e9f3629c40f14fa1cfed1733f9fe50bc09b5a4a5',
               directory=BASE / 'index_min1_stage_build/sh_vzhfbq6j',
               stage_rows={'BJ': 150479, 'SH': 30580437, 'SZ': 0}),
    'SZ': dict(rows=52665067, identities=365, batches=46, inserted=45,
               sha256='a6de6f86b2dba2044231fcdf74b9af06fee7f3dc5d7d7903627ac0bdc78f5d86',
               directory=BASE / 'index_min1_stage_build/sz_ggd7ysv9',
               stage_rows={'BJ': 150479, 'SH': 30580437, 'SZ': 52665067}),
}
EXPECTED_STAGE_ROWS = {market: detail['rows'] for market, detail in EXPECTED.items()}


def validate_build_receipt(market, directory=None):
    expected = EXPECTED[market]
    directory = expected['directory'] if directory is None else Path(directory)
    report = json.loads((directory / 'report.json').read_text(encoding='utf-8'))
    receipts = json.loads(
        (directory / 'batch-receipts.json').read_text(encoding='utf-8'))
    if (report.get('status')
            != 'INDEX_1MIN_STAGE_MARKET_BUILT_AND_EXACTLY_VERIFIED'
            or report.get('production_writes') is not True
            or report.get('market') != market
            or int(report.get('source_rows', -1)) != expected['rows']
            or int(report.get('source_identities', -1)) != expected['identities']
            or int(report.get('completed_batches', -1)) != expected['batches']
            or int(report.get('inserted_batches', -1)) != expected['inserted']
            or int(report.get('reused_batches', -1)) != 0
            or report.get('market_rowbinary_sha256') != expected['sha256']
            or report.get('stage_rows_by_market') != expected['stage_rows']
            or report.get('report_directory') != str(directory)):
        raise ValueError('Pinned staging build report changed: ' + market)
    if not isinstance(receipts, list):
        raise ValueError('Pinned staging batch receipts changed: ' + market)
    inserted = sum(row.get('status') == 'INSERTED_AND_VERIFIED'
                   for row in receipts)
    reused = sum(row.get('status') == 'ALREADY_PRESENT_AND_VERIFIED'
                 for row in receipts)
    empty = sum(row.get('status') == 'EMPTY_SOURCE' for row in receipts)
    if (len(receipts) != expected['batches']
            or [int(row.get('batch', -1)) for row in receipts]
            != list(range(expected['batches']))
            or sum(int(row.get('rows', -1)) for row in receipts) != expected['rows']
            or inserted != expected['inserted'] or reused != 0
            or empty != expected['batches'] - expected['inserted']
            or any(row.get('status') not in {
                'INSERTED_AND_VERIFIED', 'ALREADY_PRESENT_AND_VERIFIED',
                'EMPTY_SOURCE'} for row in receipts)
            or any((row.get('status') == 'EMPTY_SOURCE')
                   != (int(row.get('rows', -1)) == 0) for row in receipts)
            or any(row.get('rows') and re.fullmatch(
                r'[0-9a-f]{64}', str(row.get('source_sha256'))) is None
                   for row in receipts)):
        raise ValueError('Pinned staging batch receipts changed: ' + market)
    raw = (directory / 'batch-receipts.json').read_bytes()
    return dict(directory=str(directory), receipts_sha256=hashlib.sha256(raw).hexdigest())


def console(report):
    names = ('status', 'production_writes', 'stage_rows_by_market',
             'live_rows_by_market', 'market_rowbinary_sha256',
             'report_directory')
    output = {name: report[name] for name in names if name in report}
    if 'error' in report:
        output['error'] = report['error']
    print(json.dumps(output, ensure_ascii=False, indent=2), flush=True)


def audit():
    CONTROL.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='run_', dir=CONTROL))
    os.chmod(out, 0o755)
    report = dict(status='STARTED', production_writes=False,
                  report_directory=str(out))
    try:
        receipts = {market: validate_build_receipt(market) for market in EXPECTED}
        manifest, source_rows = load_source()
        if source_rows != EXPECTED_STAGE_ROWS or sum(source_rows.values()) != EXPECTED_ROWS:
            raise ValueError('Pinned composed source market totals changed')
        auth = json.loads(subprocess.check_output(
            ['sudo', '-n', 'python3', '-c', READER], text=True))
        db = MinuteDB(auth)
        keys, identity_hash = source_identity(db)
        expected_keys = [(row['market'], row['code']) for row in manifest]
        if identity_hash != EXPECTED_IDENTITY_SHA256 or keys != expected_keys:
            raise ValueError('Live index identity scope changed')
        if db.rows('SELECT timezone() AS tz')[0]['tz'] != 'Asia/Shanghai':
            raise ValueError('ClickHouse timezone changed')
        validate_table(db, LIVE_TABLE, LIVE_UUID)
        validate_table(db, STAGE_TABLE)
        live = scope_counts(db, LIVE_TABLE, keys)
        stage = scope_counts(db, STAGE_TABLE, keys)
        if any(live.values()):
            raise ValueError('Live 1-minute index scope is no longer empty')
        if stage != EXPECTED_STAGE_ROWS or table_count(db, STAGE_TABLE) != EXPECTED_ROWS:
            raise ValueError('Complete staging row counts changed')
        market_hashes = {}
        for market, expected in EXPECTED.items():
            market_keys = [key for key in keys if key[0] == market]
            rows, size, digest = rowbinary_digest(db, STAGE_TABLE, market_keys)
            if (rows != expected['rows'] or size != expected['rows'] * ROW_BYTES
                    or digest != expected['sha256']):
                raise ValueError('Staging exact market readback changed: ' + market)
            market_hashes[market] = digest
            print(json.dumps(dict(market=market, rows=rows, status='EXACT'),
                             separators=(',', ':')), flush=True)
        validate_table(db, LIVE_TABLE, LIVE_UUID)
        validate_table(db, STAGE_TABLE)
        if scope_counts(db, LIVE_TABLE, keys) != live:
            raise ValueError('Live index scope changed during staging audit')
        if scope_counts(db, STAGE_TABLE, keys) != stage:
            raise ValueError('Staging scope changed during exact audit')
        report.update(
            status='INDEX_1MIN_STAGE_FULL_EXACTLY_VERIFIED_NO_WRITES',
            stage_rows_by_market=stage, live_rows_by_market=live,
            market_rowbinary_sha256=market_hashes,
            build_receipts=receipts, total_stage_rows=EXPECTED_ROWS,
            index_identities=len(keys))
        return report
    except Exception as exc:
        report.update(status='INDEX_1MIN_STAGE_FULL_AUDIT_STOPPED',
                      error=str(exc)[:500])
        raise
    finally:
        durable_json(out / 'report.json', report)
        console(report)


if __name__ == '__main__':
    audit()
