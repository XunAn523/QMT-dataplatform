"""Single-send, resumable SQL reconciliation for a bounded minute chunk."""
import argparse
import csv
from datetime import datetime, timedelta
import hashlib
import io
import json
from pathlib import Path
import sys
import uuid

from historical.hikyuu.ingest.diagnose_minute_amount import diagnose
from historical.hikyuu.ingest.diagnose_minute_opening_gaps import diagnose_opening_gaps
from historical.hikyuu.ingest.preflight_terminal_minute import normalize_target, reconcile
from historical.hikyuu.ingest.terminal_minute_chunk_bundle import load_chunk
from historical.hikyuu.ingest.terminal_minute_ack import create_ack, write_ack

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db, durable_json
from import_first_minute_day import COLUMNS
from test_qmt_isolated import BASE

ACK_ROOT = Path('/data/projects/test_home/deliveries/historical/hikyuu_terminal_acks')


def target_snapshot(db, bundle):
    code, market = bundle['code'].split('.')
    first = datetime.strptime(bundle['start'], '%Y%m%d').date()
    end = datetime.strptime(bundle['end'], '%Y%m%d').date() + timedelta(days=1)
    if db.rows('SELECT timezone() AS timezone')[0]['timezone'] != 'Asia/Shanghai':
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
           + "' AND date>=toDateTime('" + first.isoformat() + " 00:00:00')"
           + " AND date<toDateTime('" + end.isoformat() + " 00:00:00') ORDER BY date")
    return dict(table=table[0], columns=columns, rows=normalize_target(db.rows(sql, target_scan=True)))


def publish(db, folder, digest, universe, first_receipt, control):
    bundle, manifest, rows = load_chunk(folder, digest)
    if bundle['code'] not in universe:
        raise ValueError('Symbol outside frozen holdings universe')
    if (first_receipt.get('status') != 'FIRST_TERMINAL_MINUTE_PUBLISHED_VERIFIED'
            or first_receipt.get('production_writes') is not True
            or first_receipt.get('client_readback') is not True):
        raise ValueError('First production client readback not verified')
    if not rows:
        return dict(status='EMPTY_SOURCE_UNRESOLVED', production_writes=False,
                    code=bundle['code'], start=bundle['start'], end=bundle['end'])
    control.mkdir(parents=True, exist_ok=True)
    marker, receipt_path = control / 'insert-attempt.json', control / 'completed.json'
    before = target_snapshot(db, bundle)
    comparison = reconcile(rows, before['rows'])
    if comparison['conflicts']:
        raise ValueError('Existing data conflicts with candidate; no write')
    if marker.exists():
        marker_data = json.loads(marker.read_text())
        if (marker_data.get('status') != 'VERIFIED' or not receipt_path.exists()
                or marker_data.get('bundle_sha256') != digest):
            raise ValueError('Existing attempt requires reconciliation; no retry')
        if comparison['missing']:
            raise ValueError('Previously verified keys now missing; investigate')
        receipt = json.loads(receipt_path.read_text())
        if receipt.get('bundle_sha256') != digest or receipt.get('status') != 'MINUTE_CHUNK_VERIFIED':
            raise ValueError('Existing receipt mismatch')
        return dict(receipt, replay=True, production_writes=False)
    raw = (folder / '1m-raw.csv').read_bytes()
    if hashlib.sha256(raw).hexdigest() != manifest['raw_sha256']:
        raise ValueError('Raw source changed during quality capture')
    source_rows = list(csv.DictReader(io.StringIO(raw.decode('utf-8-sig'))))
    quality = diagnose(source_rows, include_all=True)
    quality['opening_gap_diagnostic'] = diagnose_opening_gaps(source_rows)
    quality.update(bundle_sha256=digest, raw_sha256=manifest['raw_sha256'],
                   policy='SOURCE_VALUES_PRESERVED_DIAGNOSTIC_NOT_A_CORRECTION')
    durable_json(control / 'source-quality.json', quality)
    durable_json(control / 'target-before.json', before)
    missing = comparison['missing']
    again = target_snapshot(db, bundle)
    if before != again or load_chunk(folder, digest)[2] != rows:
        raise ValueError('Target or source changed before publish')
    query_id = 'terminal-minute-chunk-' + uuid.uuid4().hex
    durable_json(marker, dict(status='INSERT_PENDING_OR_ATTEMPTED', bundle_sha256=digest,
                              query_id=query_id, missing_rows=len(missing)))
    if missing:
        sql = ('INSERT INTO hku_data.min_k (market,code,date,open,high,low,close,amount,volume) '
               'FORMAT JSONEachRow\n' + ''.join(json.dumps(r, allow_nan=False) + '\n' for r in missing))
        db.request(sql, write=True, query_id=query_id)
    after = target_snapshot(db, bundle)
    expected = {(r['market'], r['code'], r['date']): r for r in before['rows']}
    expected.update({(r['market'], r['code'], r['date']): r for r in missing})
    after_map = {(r['market'], r['code'], r['date']): r for r in after['rows']}
    if (after['table'] != before['table'] or after['columns'] != before['columns']
            or len(after_map) != len(after['rows']) or after_map != expected):
        raise ValueError('Post-write reconciliation differs; do not retry')
    receipt = dict(status='MINUTE_CHUNK_VERIFIED', bundle_sha256=digest, code=bundle['code'],
        start=bundle['start'], end=bundle['end'], source_rows=len(rows),
        inserted_rows=len(missing), identical_rows=comparison['identical_rows'],
        source_quality_outlier_rows=quality['outliers'],
        encoding_loss_rows=manifest['candidate']['encoding_loss_rows'], query_id=query_id,
        production_writes=bool(missing), cache_deleted=False,
        verification='Exact SQL row reconciliation; first-batch Hikyuu client independently verified')
    durable_json(receipt_path, receipt)
    durable_json(marker, dict(status='VERIFIED', bundle_sha256=digest, query_id=query_id))
    return receipt


def main():
    import fcntl
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sample', type=Path, required=True)
    parser.add_argument('--bundle-sha256', required=True)
    parser.add_argument('--inventory', type=Path, required=True)
    parser.add_argument('--inventory-sha256', required=True)
    args = parser.parse_args()
    inventory_bytes = args.inventory.resolve(strict=True).read_bytes()
    if hashlib.sha256(inventory_bytes).hexdigest() != args.inventory_sha256:
        raise ValueError('Frozen holdings inventory hash changed')
    inventory = json.loads(inventory_bytes)
    if inventory.get('status') != 'HOLDINGS_MINUTE_INVENTORY_NO_WRITES':
        raise ValueError('Invalid holdings inventory')
    universe = {row['symbol'] for row in inventory['symbols']}
    if len(universe) != len(inventory['symbols']):
        raise ValueError('Duplicate holdings identity')
    receipt_path = BASE / 'terminal-minute-first/600519_SH_20240306/completed.json'
    first = json.loads(receipt_path.read_text())
    if first.get('bundle_sha256') != '0b98c078bd3b558338626addddadfbb3bc54a1525970eb7f234d349c916ef1ec':
        raise ValueError('Unexpected first-batch receipt')
    folder = args.sample.resolve(strict=True)
    bundle, _, _ = load_chunk(folder, args.bundle_sha256)
    control = BASE / 'terminal-minute-chunks' / (bundle['code'].replace('.', '_') + '_' + bundle['start'] + '_' + bundle['end'])
    _, db = auth_and_db()
    with (BASE / 'minute-production-writer.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        receipt = publish(db, folder, args.bundle_sha256, universe, first, control)
        ack_path = None
        if receipt['status'] == 'MINUTE_CHUNK_VERIFIED':
            # Use the persisted receipt on replay too; the ACK stays identical.
            original = json.loads((control / 'completed.json').read_text())
            if original.get('bundle_sha256') != args.bundle_sha256:
                raise ValueError('Completed receipt does not match bundle')
            if ACK_ROOT.parent.resolve() != ACK_ROOT.parent or ACK_ROOT.is_symlink():
                raise ValueError('Unexpected ACK directory path')
            ack_path = write_ack(ACK_ROOT, create_ack(original))
    print(json.dumps(dict(receipt, report=str(control / 'completed.json') if receipt['status'] == 'MINUTE_CHUNK_VERIFIED' else None,
                          ack_path=str(ack_path) if ack_path else None), ensure_ascii=False))


if __name__ == '__main__':
    main()
