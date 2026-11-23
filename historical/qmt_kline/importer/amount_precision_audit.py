"""Read-only comparison of legacy verified deliveries with current live rows."""
import argparse
from datetime import date, datetime, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
from contextlib import nullcontext

from ..contracts.common import read_json, sha256_file, atomic_json
from ..contracts.daily_import_contract import RawAudit, RawRoute, map_qmt_row_to_raw, source_row_hash
from ..contracts.parquet_backend import PyArrowParquetBackend
from ..delivery.delivery_v2 import validate_delivery_v3
from .clickhouse_daily_adapter import HttpxClickHouseTransport, RAW_COLUMNS, RAW_TABLES, SingleWriterGuard
from .current_state_adapter import CurrentStateDailyAdapter
from .daily_clickhouse_import_cli import config_from_environment


def compare_row(source, actual):
    actual = dict(actual)
    actual['trade_date'] = date.fromisoformat(str(actual['trade_date']))
    if isinstance(actual['bar_time'],str):
        from zoneinfo import ZoneInfo
        actual['bar_time'] = datetime.fromisoformat(actual['bar_time']).replace(tzinfo=ZoneInfo('Asia/Shanghai'))
    actual['amount'] = Decimal(str(actual['amount']))
    self_hash_ok = source_row_hash(actual) == actual['source_row_hash']
    # Change only amount and its schema discriminator for the comparison.
    candidate = dict(actual,amount=source['amount'],schema_version=source['schema_version'])
    other_content_matches = source_row_hash(candidate) == source['source_row_hash']
    return {
        'source_amount':str(source['amount']), 'current_amount':str(actual['amount']),
        'amount_matches':source['amount'] == actual['amount'],
        'other_content_matches':other_content_matches, 'current_hash_valid':self_hash_ok,
        'desired_schema_version':source['schema_version'], 'current_schema_version':int(actual['schema_version']),
        'desired_hash':source['source_row_hash'], 'current_hash':actual['source_row_hash'],
        'current_revision':int(actual['revision']), 'current_run_id':actual['run_id'],
        'same_source_file':actual['source_file_sha256']==source['source_file_sha256'],
        'same_manifest':actual['manifest_sha256']==source['manifest_sha256']}


def inspect(config, transport, state_path, control_path, incoming, *, lock_held=False):
    state_sha = sha256_file(state_path)
    state = read_json(state_path)
    control = read_json(control_path)
    if state['control_sha256'] != sha256_file(control_path):
        raise ValueError('control identity differs')
    entries = {x['run_id']:x for x in control['deliveries']}
    backend = PyArrowParquetBackend()
    differences, checked, runs = [], 0, []
    for run_id, receipt in state['verified'].items():
        if run_id not in entries or Path(run_id).name != run_id or '/' in run_id or '\\' in run_id:
            raise ValueError('invalid verified run identity')
        if sha256_file(Path(receipt['receipt_path'])) != receipt['receipt_sha256']:
            raise ValueError('verified receipt changed')
        item = entries[run_id]
        root = incoming/run_id
        validation = validate_delivery_v3(root,expected_task_kind='BACKFILL')
        if validation['manifest_sha256'] != item['manifest_sha256']:
            raise ValueError('source manifest differs')
        manifest = read_json(root/'manifest.json')
        if manifest['run_id'] != run_id or manifest['target_trade_date'] != item['date']:
            raise ValueError('source identity differs')
        collected = datetime.fromisoformat(manifest['collection_completed_at'].replace('Z','+00:00'))
        with (nullcontext() if lock_held else SingleWriterGuard(config.single_writer_lock_path)):
            if config.single_writer_lock_path.with_suffix('.current-publication.json').exists():
                raise ValueError('pending publication; retry after completion')
            CurrentStateDailyAdapter(config,transport)._schema_gate()
            start_count = len(differences)
            for file in manifest['files']:
                period, adjustment = file['period'],file['adjustment']
                rows = transport.query_rows('SELECT ' + ', '.join(RAW_COLUMNS) + ' FROM ' +
                    config.database+'.'+RAW_TABLES[period] +
                    ' WHERE trade_date={day:Date} AND symbol={symbol:String} '
                    'AND adjustment={adjustment:String} FORMAT JSONEachRow',
                    {'day':datetime.strptime(item['date'],'%Y%m%d').date().isoformat(),
                     'symbol':item['symbol'],'adjustment':adjustment})
                keyed = {str(r['qmt_index']):r for r in rows}
                if len(keyed) != len(rows):
                    raise ValueError('duplicate current rows')
                seen = set()
                audit = RawAudit(run_id,manifest['universe_snapshot_id'],validation['manifest_sha256'],
                    file['file'],file['sha256'],collected,datetime.now(timezone.utc),1)
                for batch in backend.iter_records(root/file['file'],8192):
                    for raw in batch:
                        expected = map_qmt_row_to_raw(raw,RawRoute(period,adjustment,
                            datetime.strptime(item['date'],'%Y%m%d').date()),audit)
                        index = expected['qmt_index']
                        if expected['symbol'] != item['symbol'] or index in seen:
                            raise ValueError('source scope or duplicate mismatch')
                        seen.add(index)
                        actual = keyed.get(index)
                        checked += 1
                        identity = dict(run_id=run_id,symbol=item['symbol'],date=item['date'],
                                        period=period,adjustment=adjustment,qmt_index=index)
                        if actual is None:
                            differences.append(dict(identity,issue='MISSING_CURRENT_ROW'))
                            continue
                        result = compare_row(expected,actual)
                        if not all(result[k] for k in ('amount_matches','other_content_matches','current_hash_valid')):
                            differences.append(dict(identity,**result))
                for index in keyed.keys()-seen:
                    differences.append(dict(run_id=run_id,period=period,adjustment=adjustment,
                        qmt_index=index,issue='EXTRA_CURRENT_ROW'))
            runs.append({'run_id':run_id,'differences':len(differences)-start_count})
        print(json.dumps({'stage':'VERIFIED_AMOUNT_AUDIT','done':len(runs),'total':len(state['verified'])}),flush=True)
    if sha256_file(state_path) != state_sha:
        raise ValueError('batch state changed during audit')
    return {'status':'AMOUNT_AUDIT_COMPLETE_REPAIR_NOT_EXECUTED','state_sha256':state_sha,
        'control_sha256':state['control_sha256'],'checked_rows':checked,'verified_runs':len(runs),
        'affected_runs':sum(bool(r['differences']) for r in runs),
        'difference_count':len(differences),'runs':runs,'differences':differences,
        'note':'Per-run locked snapshots; no INSERT/UPDATE/ALTER or receipt edits. Recheck before repair.'}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('state','control','incoming','output'):
        p.add_argument('--'+name,type=Path,required=True)
    args=p.parse_args()
    config=config_from_environment(os.environ)
    if config.database!='qmt_history_dev':
        raise ValueError('unexpected database')
    transport=HttpxClickHouseTransport(config)
    try:
        report=inspect(config,transport,args.state,args.control,args.incoming)
        atomic_json(args.output,report)
        summary={k:v for k,v in report.items() if k not in ('runs','differences')}
        summary['examples']=report['differences'][:6]
        summary['report_path']=str(args.output)
        print(json.dumps(summary,ensure_ascii=False),flush=True)
    except Exception as exc:
        message=str(exc)
        if config.password:
            message=message.replace(config.password,'[REDACTED]')
        print(json.dumps({'status':'AMOUNT_AUDIT_FAILED','error':message}),flush=True)
        return 1
    finally:
        transport.close()
    return 0


if __name__=='__main__':
    raise SystemExit(main())
