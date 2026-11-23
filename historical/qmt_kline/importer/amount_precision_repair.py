"""Correct only the audited same-source amount rows using staged partitions.

No new acquisition, watermark change, ledger rewrite, receipt deletion or
background mutation of live tables. Preserve source lineage and increment revision.
"""
import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import uuid

from ..contracts.common import read_json, atomic_json, sha256_file
from ..contracts.daily_ack import canonical_sha256
from ..contracts.daily_import_contract import source_row_hash
from .amount_precision_audit import inspect
from .clickhouse_daily_adapter import (HttpxClickHouseTransport, RAW_COLUMNS, RAW_TABLES,
                                      SingleWriterGuard, _parse_bar_time, _parse_datetime)
from .current_state_adapter import CurrentStateDailyAdapter
from .daily_clickhouse_import_cli import config_from_environment


def serial(value):
    return json.loads(json.dumps(value,default=str))


def typed(row):
    row = dict(row)
    from datetime import date
    row['trade_date']=date.fromisoformat(str(row['trade_date']))
    row['bar_time']=_parse_bar_time(row['bar_time'])
    for key in ('collected_at','ingested_at'):
        row[key]=_parse_datetime(row[key])
    for key in ('open','high','low','close','pre_close','settlement_price','amount'):
        row[key]=Decimal(str(row[key]))
    for key in ('qmt_time_ms','volume','open_interest','suspend_flag','is_final','schema_version','revision'):
        row[key]=int(row[key])
    return row


def exact_rows(rows):
    # Decimal('1.2300') and Decimal('1.23') are the same exact value.
    # JSON stringification incorrectly made scale formatting part of equality.
    # Counter retains multiplicity so duplicate/missing rows still fail.
    return Counter(tuple(row[k] for k in RAW_COLUMNS) for row in map(typed,rows))


def corrected(current, finding):
    row=typed(current)
    if (not all(finding.get(k) is True for k in ('other_content_matches','current_hash_valid',
                                               'same_source_file','same_manifest'))
            or finding.get('amount_matches') is not False or finding.get('issue')
            or finding['period']!='1d' or finding['desired_schema_version']!=2
            or row['run_id']!=finding['run_id'] or row['source_row_hash']!=finding['current_hash']
            or row['revision']!=finding['current_revision']
            or row['amount']!=Decimal(finding['current_amount'])
            or source_row_hash(row)!=row['source_row_hash']
            or row['symbol']!=finding['symbol'] or row['qmt_index']!=finding['qmt_index']
            or row['adjustment']!=finding['adjustment']):
        raise ValueError('repair scope/content/provenance changed; refusing correction')
    new=dict(row,amount=Decimal(finding['source_amount']),schema_version=2,
             source_row_hash=finding['desired_hash'],revision=row['revision']+1)
    if new['revision']>=2**64 or source_row_hash(new)!=new['source_row_hash']:
        raise ValueError('corrected row hash or revision invalid')
    return new


def equal_partition(transport,left,right,part):
    columns=', '.join(RAW_COLUMNS)
    sql=('WITH a AS (SELECT '+columns+' FROM '+left+' WHERE _partition_id={part:String}), '
         'b AS (SELECT '+columns+' FROM '+right+' WHERE _partition_id={part:String}) '
         'SELECT (SELECT count() FROM (SELECT * FROM a EXCEPT ALL SELECT * FROM b)) + '
         '(SELECT count() FROM (SELECT * FROM b EXCEPT ALL SELECT * FROM a)) AS differences FORMAT JSONEachRow')
    return int(transport.query_rows(sql,{'part':part})[0]['differences'])==0


def verify_candidate(adapter, item):
    live=adapter._raw_table(item['period'])
    token=item['token']
    if len(token)!=32 or any(c not in '0123456789abcdef' for c in token):
        raise ValueError('invalid repair token')
    for key,suffix in [('live',''),('delta','_delta_'+token),('candidate','_candidate_'+token),('backup','_before_'+token)]:
        if item[key]!=live+suffix:
            raise ValueError('repair table identity changed')
    if item['period']!='1d' or datetime.strptime(item['partition'],'%Y%m%d').strftime('%Y%m%d')!=item['partition']:
        raise ValueError('invalid repair partition')
    rows=adapter.transport.query_rows('SELECT '+', '.join(RAW_COLUMNS)+' FROM '+item['delta']+' FORMAT JSONEachRow',{})
    if exact_rows(rows)!=exact_rows(item['corrected_rows']):
        raise ValueError('repair delta no longer matches journal')
    cols=', '.join(RAW_COLUMNS)
    desired=('SELECT '+cols+' FROM '+item['backup']+" WHERE _partition_id='"+item['partition']+"' "
             'AND (symbol, adjustment, bar_time) NOT IN (SELECT symbol, adjustment, bar_time FROM '+item['delta']+') '
             'UNION ALL SELECT '+cols+' FROM '+item['delta'])
    adapter._assert_same(item['candidate'],item['partition'],desired)
    stats=adapter._partition_stats(item['candidate'],item['partition'])
    if int(stats['rows'])!=int(stats['keys']) or int(stats['rows'])!=item['rows']:
        raise ValueError('repair candidate row count/uniqueness changed')


def execute(config,transport,state_path,control_path,incoming,journal_path):
    if config.database!='qmt_history_dev':
        raise ValueError('unexpected database')
    with SingleWriterGuard(state_path.parent/'batch.lock'):
      with SingleWriterGuard(config.single_writer_lock_path):
        adapter=CurrentStateDailyAdapter(config,transport)
        adapter._schema_gate()
        if adapter.journal_path.exists():
            raise ValueError('existing DAILY/backfill publication must finish first')
        pending=transport.query_rows("SELECT table FROM system.mutations WHERE database='qmt_history_dev' AND NOT is_done FORMAT JSONEachRow",{})
        if pending:
            raise ValueError('database mutation pending; repair deferred')
        if journal_path.exists():
            saved=read_json(journal_path)
            payload=saved['payload']
            if saved['sha256']!=canonical_sha256(payload):
                raise ValueError('repair journal checksum mismatch')
        else:
            audit=inspect(config,transport,state_path,control_path,incoming,lock_held=True)
            if (audit['verified_runs']!=71 or audit['checked_rows']!=67734
                    or audit['affected_runs']!=11 or audit['difference_count']!=33):
                raise ValueError('fresh audit differs from approved 71-run/33-row scope')
            state=read_json(state_path)
            changes=[]
            # Verify ALL corrections before constructing any publication.
            for finding in audit['differences']:
                if finding.get('issue') or finding.get('period')!='1d':
                    raise ValueError('unexpected missing/extra/non-daily discrepancy')
                rows=transport.query_rows('SELECT '+', '.join(RAW_COLUMNS)+' FROM '+adapter._raw_table('1d')+
                    ' WHERE symbol={symbol:String} AND adjustment={adj:String} AND qmt_index={idx:String} FORMAT JSONEachRow',
                    {'symbol':finding['symbol'],'adj':finding['adjustment'],'idx':finding['qmt_index']})
                if len(rows)!=1:
                    raise ValueError('repair business key is not unique')
                changes.append({'before':serial(typed(rows[0])), 'after':serial(corrected(rows[0],finding)),
                                'date':finding['date']})
            payload={'repair_id':'same_source_amount_v2_20260908', 'created_at':datetime.now(timezone.utc).isoformat(),
                     'control_sha256':sha256_file(control_path), 'original_state':state,
                     'original_state_sha256':sha256_file(state_path), 'original_audit':audit,
                     'changes':changes,'partitions':[], 'status':'PREPARING'}
            save(journal_path,payload)
            grouped=defaultdict(list)
            for change in changes:
                grouped[change['date']].append(typed(change['after']))
            for day,rows in sorted(grouped.items()):
                adapter._token=uuid.uuid4().hex
                adapter._target=day
                adapter._deltas={}
                adapter._candidates={}
                adapter._changed=Counter()
                adapter._write_raw_rows('1d',rows)
                items=adapter._prepare_partitions()
                for item in items:
                    item.update(token=adapter._token,corrected_rows=serial(rows))
                    payload['partitions'].append(item)
                save(journal_path,payload)
            payload['status']='PREPARED'
            save(journal_path,payload)
        if payload['repair_id']!='same_source_amount_v2_20260908' or payload['control_sha256']!=sha256_file(control_path):
            raise ValueError('repair identity differs')
        if payload['status']=='COMPLETE':
            current=read_json(state_path)
            if current.get('amount_repair',{}).get('sha256')!=sha256_file(journal_path):
                if sha256_file(state_path)!=payload['original_state_sha256']:
                    raise ValueError('state changed after repair; manual review required')
                finalize(state_path,journal_path,payload)
            return {'status':'AMOUNT_REPAIR_COMPLETE','changed_rows':33,'note':'Already completed; no republish.'}
        if payload['status']!='PREPARED':
            raise ValueError('interrupted preparation; no live replacement authorized, preserve staging')
        if sha256_file(state_path)!=payload['original_state_sha256']:
            raise ValueError('batch state changed while repair pending')
        for item in payload['partitions']:
            verify_candidate(adapter,item)
            live,candidate,backup,part=(item[k] for k in ('live','candidate','backup','partition'))
            if equal_partition(transport,live,candidate,part):
                continue # lost response after atomic replacement
            if not equal_partition(transport,live,backup,part):
                raise ValueError('live partition changed since repair staging; refusing overwrite')
            transport.query_rows('ALTER TABLE '+live+" REPLACE PARTITION ID '"+part+"' FROM "+candidate,{})
            if not equal_partition(transport,live,candidate,part):
                raise ValueError('repair publication readback mismatch')
            print(json.dumps({'stage':'AMOUNT_REPAIR_PARTITION_VERIFIED','date':part}),flush=True)
        final=inspect(config,transport,state_path,control_path,incoming,lock_held=True)
        if final['difference_count'] or final['checked_rows']!=67734:
            raise ValueError('post-repair full 71-run audit failed; keep resume blocked')
        payload.update(status='COMPLETE',final_audit=final,completed_at=datetime.now(timezone.utc).isoformat())
        save(journal_path,payload)
        finalize(state_path,journal_path,payload)
        return {'status':'AMOUNT_REPAIR_COMPLETE','changed_rows':33,'verified_runs':71,
                'difference_count':0,'report_path':str(journal_path),
                'note':'Original receipts and backup partitions retained; backfill may be resumed separately.'}


def save(path,payload):
    atomic_json(path,{'payload':payload,'sha256':canonical_sha256(payload)})


def finalize(state_path,journal_path,payload):
    state=read_json(state_path)
    state['amount_contract']='lossless_amount_v2'
    state['amount_repair']={'path':str(journal_path.resolve()),'sha256':sha256_file(journal_path)}
    atomic_json(state_path,state)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('state','control','incoming','journal'):
        p.add_argument('--'+name,type=Path,required=True)
    args=p.parse_args()
    config=config_from_environment(os.environ)
    transport=HttpxClickHouseTransport(config)
    try:
        result=execute(config,transport,args.state,args.control,args.incoming,args.journal)
        print(json.dumps(result),flush=True)
    except Exception as exc:
        message=str(exc)
        if config.password:
            message=message.replace(config.password,'[REDACTED]')
        print(json.dumps({'status':'AMOUNT_REPAIR_REQUIRES_REVIEW','error':message}),flush=True)
        return 1
    finally:
        transport.close()
    return 0


if __name__=='__main__':
    raise SystemExit(main())
