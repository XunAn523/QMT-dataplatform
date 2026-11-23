"""Read-only first-minute-batch reconciliation against official Hikyuu storage."""
import argparse
from datetime import datetime, timedelta
import hashlib
import json
from pathlib import Path
import re
import sys
import tempfile

from historical.hikyuu.ingest.verify_terminal_isolated import load_bundle

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db, durable_json
from import_first_minute_day import COLUMNS


def normalize_target(rows):
    # ClickHouse may encode 64-bit integers as JSON strings.
    fields = ('date', 'open', 'high', 'low', 'close', 'amount', 'volume')
    normalized = []
    for item in rows:
        row = dict(item)
        for name in fields:
            value = row[name]
            if (isinstance(value, bool) or not isinstance(value, (str, int))
                    or not re.fullmatch(r'[0-9]+', str(value))):
                raise ValueError('Invalid target integer: ' + name)
            row[name] = int(value)
        normalized.append(row)
    return normalized


def reconcile(candidate, target):
    fields = ('market', 'code', 'date', 'open', 'high', 'low', 'close', 'amount', 'volume')
    def keyed(rows):
        result = {}
        for row in rows:
            if set(row) != set(fields):
                raise ValueError('Unexpected minute fields')
            key = (row['market'], row['code'], int(row['date']))
            if key in result:
                raise ValueError('Duplicate minute key')
            result[key] = row
        return result
    source, existing = keyed(candidate), keyed(target)
    missing = [source[k] for k in sorted(source.keys() - existing.keys())]
    common = source.keys() & existing.keys()
    conflicts = [dict(key=list(k), candidate=source[k], existing=existing[k])
                 for k in sorted(common) if source[k] != existing[k]]
    return dict(candidate_rows=len(source), target_rows=len(existing),
                identical_rows=len(common)-len(conflicts), missing=missing, conflicts=conflicts,
                target_only_rows=len(existing.keys() - source.keys()))


def preflight(db, sample, bundle_hash, rehearsal):
    bundle, expected = load_bundle(sample, bundle_hash)
    if set(expected) != {'min_k'}:
        raise ValueError('Expected one-minute-only sample')
    proof = json.loads(rehearsal.read_text())
    if (proof.get('status') != 'SAMPLE_NO_RECOVER_ROUNDTRIP_PASSED'
            or proof.get('production_writes') is not False or proof.get('scratch_removed') is not True
            or proof.get('bundle_sha256') != bundle_hash
            or proof.get('rows_by_table') != {'min_k': len(expected['min_k'])}):
        raise ValueError('Matching isolated readback receipt required')
    code, market = bundle['code'].split('.')
    if not re.fullmatch(r'\d{6}', code) or market not in ('SH', 'SZ', 'BJ'):
        raise ValueError('Invalid security identity')
    day = datetime.strptime(bundle['day'], '%Y%m%d').date()
    before, after = day.isoformat(), (day + timedelta(days=1)).isoformat()
    tz = db.rows('SELECT timezone() AS timezone')[0]['timezone']
    if tz != 'Asia/Shanghai':
        raise ValueError('Unexpected database timezone')
    columns = db.rows("SELECT name,type FROM system.columns WHERE database='hku_data' AND `table`='min_k' ORDER BY position")
    if [(r['name'], r['type']) for r in columns] != COLUMNS:
        raise ValueError('Minute target columns differ')
    table = db.rows("SELECT uuid,engine,partition_key,sorting_key,create_table_query FROM system.tables WHERE database='hku_data' AND name='min_k'")
    if len(table) != 1 or table[0]['engine'] != 'MergeTree':
        raise ValueError('Unexpected minute target table')
    if db.rows("SELECT mutation_id FROM system.mutations WHERE database='hku_data' AND `table`='min_k' AND NOT is_done"):
        raise ValueError('Minute target has pending mutation')
    sql = ("SELECT market,code,toUnixTimestamp(date) AS date,open,high,low,close,amount,volume "
           "FROM hku_data.min_k WHERE market='" + market + "' AND code='" + code
           + "' AND date>=toDateTime('" + before + " 00:00:00') AND date<toDateTime('"
           + after + " 00:00:00') ORDER BY date")
    target = normalize_target(db.rows(sql, target_scan=True))
    result = reconcile(expected['min_k'], target)
    return dict(status='MINUTE_BATCH_PREFLIGHT_NO_WRITES', production_writes=False,
        code=bundle['code'], day=bundle['day'], bundle_sha256=bundle_hash,
        rehearsal_sha256=hashlib.sha256(rehearsal.read_bytes()).hexdigest(),
        table=table[0], columns=columns, target_before=target, **result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sample', type=Path, required=True)
    parser.add_argument('--bundle-sha256', required=True)
    parser.add_argument('--rehearsal', type=Path, required=True)
    args = parser.parse_args()
    _, db = auth_and_db()
    report = preflight(db, args.sample.resolve(strict=True), args.bundle_sha256,
                       args.rehearsal.resolve(strict=True))
    base = ROOT / 'artifacts/historical/hikyuu/terminal_acceptance/minute_batch_preflight'
    base.mkdir(parents=True, exist_ok=True)
    path = Path(tempfile.mkdtemp(prefix='preflight_', dir=base)) / 'report.json'
    durable_json(path, report)
    print(json.dumps(dict(status=report['status'], production_writes=False, code=report['code'],
        day=report['day'], candidate_rows=report['candidate_rows'], existing_rows=report['target_rows'],
        identical_rows=report['identical_rows'], missing_rows=len(report['missing']),
        conflicting_rows=len(report['conflicts']), target_only_rows=report['target_only_rows'],
        report=str(path)), ensure_ascii=False))


if __name__ == '__main__':
    main()
