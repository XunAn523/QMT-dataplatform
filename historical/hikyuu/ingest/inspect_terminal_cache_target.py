"""Read-only whole-cache comparison against official minute storage."""
import argparse
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sys
import tempfile

from historical.hikyuu.ingest.prepare_terminal_sample import convert
from historical.hikyuu.ingest.preflight_terminal_minute import reconcile
from historical.hikyuu.ingest.publish_terminal_minute_chunk import target_snapshot
from historical.hikyuu.ingest.terminal_minute_cache_bundle import load_cache_bundle
from historical.hikyuu.ingest.terminal_minute_chunk_bundle import load_chunk
from historical.hikyuu.ingest.terminal_minute_ack import validate_ack

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db, durable_json


def compare_cache(db, code, raw):
    by_month = defaultdict(list)
    losses = []
    for row in raw:
        stamp = row['source_index']
        day = datetime.strptime(stamp[:8], '%Y%m%d').date()
        candidate, loss = convert(row, code, '1m', day.strftime('%Y%m%d'))
        if any(Decimal(v) != 0 for v in loss.values()):
            losses.append(dict(time=stamp, losses=loss))
        by_month[day.strftime('%Y%m')].append(candidate)
    monthly, missing, conflicts = [], [], []
    table = columns = None
    # Read each calendar quarter as a bounded unit. This keeps the two
    # independent snapshots and full duplicate checks while avoiding repeated
    # schema and query overhead for each month in the same cache file.
    quarters = defaultdict(list)
    for month in sorted(by_month):
        quarters[(int(month[:4]), (int(month[4:]) - 1) // 3)].append(month)
    for (year, quarter), months in sorted(quarters.items()):
        from datetime import date, timedelta
        first = date(year, quarter * 3 + 1, 1)
        next_first = date(year + 1, 1, 1) if quarter == 3 else date(year, quarter * 3 + 4, 1)
        last = next_first - timedelta(days=1)
        identity = dict(code=code, start=first.strftime('%Y%m%d'), end=last.strftime('%Y%m%d'))
        first_read = target_snapshot(db, identity)
        second_read = target_snapshot(db, identity)
        if first_read != second_read:
            raise ValueError('Target changed while comparing: ' + first.strftime('%Y%m'))
        if table is None:
            table, columns = first_read['table'], first_read['columns']
        elif table != first_read['table'] or columns != first_read['columns']:
            raise ValueError('Target schema changed during comparison')
        result = reconcile([row for month in months for row in by_month[month]], first_read['rows'])
        missing.extend(result['missing'])
        conflicts.extend(result['conflicts'])
        missing_keys = {(r['market'], r['code'], r['date']) for r in result['missing']}
        conflict_keys = {tuple(r['key']) for r in result['conflicts']}
        for month in months:
            keys = {(r['market'], r['code'], r['date']) for r in by_month[month]}
            missing_count = len(keys & missing_keys)
            conflict_count = len(keys & conflict_keys)
            monthly.append(dict(month=month, cache_rows=len(keys),
                identical_rows=len(keys) - missing_count - conflict_count,
                missing_rows=missing_count, conflicting_rows=conflict_count))
    return dict(cached_rows=len(raw), months=monthly, missing=missing, conflicts=conflicts,
                target_table_uuid=table['uuid'] if table else None,
                encoding_losses=losses, all_match=bool(raw) and not missing and not conflicts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sample', type=Path, required=True)
    parser.add_argument('--bundle-sha256', required=True)
    args = parser.parse_args()
    snapshot, rows = load_cache_bundle(args.sample.resolve(strict=True), args.bundle_sha256)
    if snapshot['code'] != '600519.SH':
        raise ValueError('Probe is limited to the already reviewed 600519 cache')
    chunk_hash = snapshot['bundle_sha256']
    base = Path('/data/projects/test_home/deliveries/historical')
    chunk_path = base / 'hikyuu_terminal_samples' / ('sample_' + chunk_hash[:24])
    bundle, manifest, confirmed = load_chunk(chunk_path, chunk_hash)
    ack_path = base / 'hikyuu_terminal_acks' / (chunk_hash + '.json')
    if ack_path.is_symlink() or not ack_path.is_file():
        raise ValueError('Verified source ACK is missing')
    validate_ack(json.loads(ack_path.read_text()), chunk_hash, bundle['code'],
                 bundle['start'], bundle['end'], len(confirmed))
    _, db = auth_and_db()
    result = compare_cache(db, snapshot['code'], rows)
    root = ROOT / 'artifacts/historical/hikyuu/terminal_acceptance/cache_target_review'
    root.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='review_', dir=root)) / 'report.json'
    report = dict(status='CACHE_TARGET_INSPECTED_NO_WRITES', production_writes=False,
                  cache_deleted=False, snapshot_sha256=args.bundle_sha256,
                  cache_file=snapshot['file'], code=snapshot['code'], **result,
                  limitation='Point-in-time SQL comparison; does not prove live deletion safe.')
    durable_json(out, report)
    print(json.dumps(dict(status=report['status'], production_writes=False, cache_deleted=False,
        cached_rows=result['cached_rows'], matching_rows=sum(r['identical_rows'] for r in result['months']),
        missing_rows=len(result['missing']), conflicting_rows=len(result['conflicts']),
        encoding_loss_rows=len(result['encoding_losses']), all_match=result['all_match'],
        months=result['months'], report=str(out)), ensure_ascii=False))


if __name__ == '__main__':
    main()
