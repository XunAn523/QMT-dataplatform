"""Read-only evidence for an amount schema migration. No ALTER or raw writes."""
import argparse
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import re
import sys

from ..contracts.common import read_json, sha256_file, atomic_json
from .clickhouse_daily_adapter import HttpxClickHouseTransport, RAW_TABLES
from .daily_clickhouse_import_cli import config_from_environment


def dimensions(value):
    # Preserve the established Decimal(str(source)) interpretation. Do not use
    # binary64 expansion, quantization, tolerance or context-rounded normalize().
    number = Decimal(str(value))
    if not number.is_finite() or number < 0:
        raise ValueError('amount must be finite and nonnegative')
    if not number:
        return number, 0, 0
    digits = list(number.as_tuple().digits)
    exponent = number.as_tuple().exponent
    while digits[-1] == 0:
        digits.pop()
        exponent += 1
    return number, max(len(digits) + exponent, 0), max(-exponent, 0)


def profile(control_path, incoming, state_path, emit=print):
    import pyarrow.parquet as pq
    control_sha = sha256_file(control_path)
    control = read_json(control_path)
    if control.get('status') != 'TRANSFER_FINISHED':
        raise ValueError('completed transfer required')
    state = read_json(state_path) if state_path.exists() else {}
    if state and state.get('control_sha256') != control_sha:
        raise ValueError('receipt/control identity differs')
    verified = state.get('verified', {})
    entries = control['deliveries']
    ids = [item['run_id'] for item in entries]
    if len(set(ids)) != len(ids) or set(verified) - set(ids):
        raise ValueError('duplicate deliveries or unknown verified run')
    for receipt in verified.values():
        if sha256_file(Path(receipt['receipt_path'])) != receipt['receipt_sha256']:
            raise ValueError('verified receipt hash differs')
    histogram, examples, affected = Counter(), [], []
    max_integer = max_scale = total = outside_38_16 = 0
    largest = Decimal(0)
    for index, item in enumerate(entries, 1):
        run = item['run_id']
        if re.fullmatch(r'backfill_[0-9]{8}_[0-9a-f]{16}', run) is None:
            raise ValueError('unexpected run identity')
        root = incoming / run
        manifest_path = root / 'manifest.json'
        if sha256_file(manifest_path) != item['manifest_sha256']:
            raise ValueError('manifest checksum differs: ' + run)
        manifest = read_json(manifest_path)
        if manifest['run_id'] != run or manifest['task_kind'] != 'BACKFILL':
            raise ValueError('manifest identity differs')
        affected_rows = 0
        for entry in manifest['files']:
            name = entry['file']
            if Path(name).name != name or '/' in name or '\\' in name:
                raise ValueError('unsafe delivery file')
            path = root / name
            if path.is_symlink() or sha256_file(path) != entry['sha256']:
                raise ValueError('Parquet checksum differs: ' + run + '/' + name)
            count = 0
            parquet = pq.ParquetFile(path)
            for batch in parquet.iter_batches(batch_size=8192, columns=['amount']):
                for value in batch.column(0).to_pylist():
                    number, integer, scale = dimensions(value)
                    count += 1
                    total += 1
                    histogram[scale] += 1
                    max_integer, max_scale = max(max_integer, integer), max(max_scale, scale)
                    largest = max(largest, number)
                    outside_38_16 += int(integer > 22 or scale > 16)
                    if integer > 12 or scale > 6:
                        affected_rows += 1
                        if len(examples) < 30:
                            examples.append({'run_id': run, 'file': name,
                                'source_amount': str(number), 'integer_digits': integer,
                                'scale': scale, 'previously_verified': run in verified})
            if count != int(entry['row_count']):
                raise ValueError('Parquet row count differs')
        if affected_rows:
            affected.append({'run_id': run, 'source_rows_outside_old_contract': affected_rows,
                             'previously_verified': run in verified})
        if index % 100 == 0:
            emit(json.dumps({'stage':'AMOUNT_INVENTORY', 'done':index, 'total':len(entries)}))
    if sha256_file(control_path) != control_sha:
        raise ValueError('control changed while scanning')
    return {'control_sha256':control_sha, 'delivery_count':len(entries), 'amount_rows':total,
        'exceptions_not_profiled':len(control.get('exceptions', [])),
        'max_integer_digits':max_integer, 'max_decimal_scale':max_scale,
        'largest_amount':str(largest), 'scale_histogram':dict(sorted(histogram.items())),
        'rows_outside_decimal_38_16':outside_38_16, 'outside_old_contract':affected,
        'verified_count':len(verified),
        'verified_runs_requiring_amount_audit':sum(x['previously_verified'] for x in affected),
        'examples':examples,
        'note':'Source profile only; affected does not claim a live database row was changed.'}


def database_inventory(environ):
    config = config_from_environment(environ)
    if config.database != 'qmt_history_dev':
        raise ValueError('unexpected database')
    transport = HttpxClickHouseTransport(config)
    try:
        # Read system metadata only. Do not hold the DAILY writer lock during
        # the long file scan; this snapshot is evidence, not an execution gate.
        params = {'db':config.database}
        def query(sql):
            return transport.query_rows(sql + ' FORMAT JSONEachRow', params)
        return {
            'columns':query('SELECT table, name, type FROM system.columns '
                'WHERE database={db:String} AND name IN (\'amount\',\'schema_version\') '
                'ORDER BY table, name'),
            'tables':query('SELECT name, engine, partition_key, sorting_key, primary_key, '
                'comment, total_rows, total_bytes, create_table_query FROM system.tables WHERE database={db:String} ORDER BY name'),
            'views':query('SELECT database, name, engine, create_table_query FROM system.tables '
                "WHERE engine IN ('View','MaterializedView') AND "
                '(database={db:String} OR position(create_table_query, {db:String})>0)'),
            'mutations':query('SELECT table, mutation_id, command, is_done, latest_fail_reason '
                'FROM system.mutations WHERE database={db:String} AND NOT is_done'),
            'disks':query('SELECT name, free_space, total_space FROM system.disks'),
            'expected_live_tables':list(RAW_TABLES.values()),
            'pending_publication_journal':config.single_writer_lock_path.with_suffix(
                '.current-publication.json').exists(),
            'snapshot_note':'Concurrent DAILY may progress. Recheck under shared lock before migration.'}
    finally:
        transport.close()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--control', type=Path, required=True)
    p.add_argument('--incoming', type=Path, required=True)
    p.add_argument('--state', type=Path, required=True)
    p.add_argument('--output', type=Path, required=True)
    args = p.parse_args()
    report = {'status':'INVENTORY_STARTED', 'created_at':datetime.now(timezone.utc).isoformat()}
    try:
        report['source'] = profile(args.control, args.incoming, args.state,
                                   emit=lambda s:print(s, flush=True))
        # Persist successful source scan even if a metadata permission is missing.
        atomic_json(args.output, report)
        report['database'] = database_inventory(os.environ)
        report['status'] = 'INVENTORY_COMPLETE_REQUIRES_MIGRATION_DESIGN'
    except Exception as exc:
        message = str(exc)
        if os.environ.get('CLICKHOUSE_PASSWORD'):
            message = message.replace(os.environ['CLICKHOUSE_PASSWORD'], '[REDACTED]')
        report.update(status='INVENTORY_FAILED', error=message)
    atomic_json(args.output, report)
    summary = {k:v for k,v in report.get('source',{}).items() if k not in ('outside_old_contract','examples')}
    summary.update(status=report['status'], report_path=str(args.output), error=report.get('error'))
    summary['amount_columns'] = [r for r in report.get('database',{}).get('columns',[]) if r['name']=='amount']
    print(json.dumps(summary, ensure_ascii=False, default=str), flush=True)
    return 1 if report['status']=='INVENTORY_FAILED' else 0


if __name__ == '__main__':
    sys.exit(main())
