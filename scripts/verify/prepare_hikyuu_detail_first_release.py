"""Read-only production preflight for seven pinned securities on 2026-10-23.

Creates file evidence only. Not a publisher, not a lock or source-quality proof.
"""
import argparse
from collections import Counter
import gzip
import json
from pathlib import Path
import sys
import tempfile
import uuid

from probe_hikyuu_detail_captured_sample import prepare,DAY
from probe_hikyuu_detail_isolated import signature
from probe_hikyuu_detail_market_day import save
from review_hikyuu_detail_mapping import canonical,sha

ROOT=Path(__file__).resolve().parents[2]
BASE=ROOT/'artifacts/historical/hikyuu/migration_20240307'
SELECTED=('SH600030','SZ000001','BJ920799','SH000001','SH510300','SZ160105','SH511880')
HELD=('SH501023','SH512390')
COLUMNS=[('market','String'),('code','String'),('date','DateTime'),('price','UInt32'),('vol','UInt32')]


def schema(db):
    if not db.readonly: raise ValueError('Preflight requires a read-only connection')
    server=db.rows('SELECT version() AS version,timezone() AS timezone')
    if len(server)!=1 or server[0]['timezone']!='Asia/Shanghai':
        raise ValueError('Expected reviewed server timezone Asia/Shanghai')
    tables=db.rows("SELECT name,toString(uuid) AS uuid,engine,sorting_key,primary_key,partition_key,create_table_query "
        "FROM system.tables WHERE database='hku_data' AND name IN ('timeline','transdata') ORDER BY name")
    if len(tables)!=2 or {t['name'] for t in tables}!={'timeline','transdata'}:
        raise ValueError('Expected both formal detail tables')
    columns={}
    for table in tables:
        name=table['name']
        key=''.join(table['sorting_key'].split()).strip('()')
        if table['engine']!='MergeTree' or key!='market,code,date' or uuid.UUID(table['uuid']).int==0:
            raise ValueError('Unexpected formal engine, sorting key or UUID: '+name)
        values=db.rows("SELECT name,type,default_kind,default_expression FROM system.columns "
            "WHERE database='hku_data' AND table='"+name+"' ORDER BY position")
        wanted=COLUMNS+([('buyorsell','UInt8')] if name=='transdata' else [])
        if [(v['name'],v['type']) for v in values]!=wanted or any(v['default_kind'] or v['default_expression'] for v in values):
            raise ValueError('Formal detail columns differ from reviewed mapping: '+name)
        columns[name]=values
    return dict(server=server[0],tables=tables,columns=columns)


def candidates(case):
    evidence={r['identity']:r for r in case['evidence']['securities']}
    if len(evidence)!=9 or set(evidence)!=set(SELECTED+HELD):
        raise ValueError('Unexpected pinned sample identities')
    values={name:[r for r in rows if r['market']+r['code'] in SELECTED]
            for name,rows in case['expected'].items()}
    if set(values)!={'timeline','transdata'}: raise ValueError('Unexpected candidate tables')
    return values,evidence


def read_target(db,table,identity):
    if not db.readonly or table not in ('timeline','transdata') or identity not in SELECTED:
        raise ValueError('Read scope is outside fixed preflight')
    fields='market,code,toUnixTimestamp(date) AS date,price,vol'+(',buyorsell' if table=='transdata' else '')
    return db.rows('SELECT '+fields+' FROM hku_data.'+table+
        " WHERE market='"+identity[:2]+"' AND code='"+identity[2:]+"'"
        ' AND date>=toDateTime(1792684800) AND date<toDateTime(1792771200)')


def target_summary(wanted,actual):
    expected,current=signature(wanted),signature(actual)
    state='EMPTY_CANDIDATE' if not actual else ('EXACT_REUSABLE' if expected==current else 'CONFLICT')
    # Multiset counts preserve fully identical records; no key-based deduplication.
    return dict(state=state,source_rows=len(wanted),target_rows=len(actual),
                missing_records=sum((expected-current).values()),unexpected_records=sum((current-expected).values()),
                target_multiset_sha256=sha(canonical(sorted(current.items()))))


def inspect(db,case):
    before=schema(db)
    values,evidence=candidates(case)
    symbols={m+c:t for m,c,t in case['symbols']}
    units=[]
    metadata=[]
    for identity in SELECTED:
        current=db.rows("SELECT market,code,type,valid,startDate,endDate FROM hku_base.stock WHERE market='"+
            identity[:2]+"' AND code='"+identity[2:]+"'")
        metadata.append(dict(identity=identity,rows=current))
        reasons=[]
        if (len(current)!=1 or current[0]['type']!=symbols[identity] or current[0]['valid']!=1
                or not current[0]['startDate']<=DAY<=current[0]['endDate']):
            reasons.append('METADATA_REQUIRES_REVIEW')
        source=evidence[identity]
        if any(source['flags'].values()): reasons.append('SOURCE_FLAGS_REQUIRE_REVIEW')
        both={table:[r for r in rows if r['market']+r['code']==identity] for table,rows in values.items()}
        if len(both['timeline'])!=240 or not both['transdata'] or any(r['price']<=0 for rows in both.values() for r in rows):
            reasons.append('SOURCE_SHAPE_OR_PRICE_REQUIRES_REVIEW')
        for table,wanted in both.items():
            actual=read_target(db,table,identity)
            unit=dict(table='hku_data.'+table,identity=identity,day=DAY,
                candidate_sha256=sha(canonical(wanted)),**target_summary(wanted,actual),blockers=list(reasons))
            if unit['state']=='CONFLICT': unit['blockers'].append('EXISTING_TARGET_CONFLICT')
            if signature(read_target(db,table,identity))!=signature(actual):
                unit['blockers'].append('TARGET_CHANGED_DURING_READ')
            units.append(unit)
    # Atomic table exchange or concurrent metadata edits invalidate this snapshot.
    if schema(db)!=before: raise ValueError('Formal schema or UUID changed during preflight')
    for record in metadata:
        identity=record['identity']
        again=db.rows("SELECT market,code,type,valid,startDate,endDate FROM hku_base.stock WHERE market='"+
            identity[:2]+"' AND code='"+identity[2:]+"'")
        if signature(again)!=signature(record['rows']):
            raise ValueError('Metadata changed during preflight: '+identity)
    # A conflict in one table holds both tables for that security/day.
    blocked={u['identity'] for u in units if u['blockers']}
    for unit in units:
        if unit['identity'] in blocked and not unit['blockers']:
            unit['blockers'].append('PAIRED_DATASET_REQUIRES_REVIEW')
    return dict(schema=before,metadata=metadata,units=units,
        reviewed_candidate_scope_clear=not blocked,
        held_identities=[dict(identity=i,reason='EXCLUDED_PENDING_SOURCE_REVIEW',evidence=evidence[i]) for i in HELD]),values


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory',required=True,type=Path)
    args=parser.parse_args()
    parent=BASE/'detail_first_release_preflight_20261026'
    parent.mkdir(parents=True,exist_ok=True)
    output=Path(tempfile.mkdtemp(prefix='run_',dir=parent))
    report=dict(production_writes=False,publication_authorized=False,production_ready=False,
                report_directory=str(output))
    auth={}
    try:
        case=prepare(args.source_directory.resolve())
        sys.path.insert(0,str(ROOT/'historical/hikyuu/migration'))
        from hikyuu_clickhouse_auth import load_auth
        from test_qmt_isolated import Connection
        auth=load_auth()
        db=Connection(auth['url'],auth['usr'],auth['pwd'],True)
        plan,values=inspect(db,case)
        plan.update(day=DAY,source_evidence=case['evidence'],publication_authorized=False,
            target_recheck_required_before_publish=True,
            prior_write_intents_checked=False,exclusive_writer_verified=False,
            code_sha256={name:sha((Path(__file__).parent/name).read_bytes()) for name in
                ('prepare_hikyuu_detail_first_release.py','probe_hikyuu_detail_captured_sample.py',
                 'review_hikyuu_detail_mapping.py','replay_hikyuu_detail_time_rules.py')})
        # File artifacts are evidence, not mutable database staging tables.
        selected_order=[r for r in case['source_order'] if r['identity'] in SELECTED]
        for name,content in [('candidates.json.gz',values),('source-order.json.gz',selected_order)]:
            raw=gzip.compress(canonical(content),mtime=0)
            (output/name).write_bytes(raw)
            plan.setdefault('artifact_sha256',{})[name]=sha(raw)
        save(output/'plan.json',plan)
        report.update(status='TDX_DETAIL_FIRST_RELEASE_PREFLIGHT_CHECKED_NO_WRITES' if plan['reviewed_candidate_scope_clear']
            else 'TDX_DETAIL_FIRST_RELEASE_PREFLIGHT_REQUIRES_REVIEW_NO_WRITES',
            day=DAY,securities=len(SELECTED),units=len(plan['units']),
            target_states=dict(Counter(u['state'] for u in plan['units'])),
            blocked_units=[{k:u[k] for k in ('table','identity','blockers')} for u in plan['units'] if u['blockers']],
            held_identities=list(HELD),plan_sha256=sha(canonical(plan)),
            target_recheck_required_before_publish=True)
    except Exception as exc:
        message=str(exc)
        if auth.get('pwd'): message=message.replace(auth['pwd'],'[REDACTED]')
        report.update(status='TDX_DETAIL_FIRST_RELEASE_PREFLIGHT_STOPPED_NO_WRITES',error_type=type(exc).__name__,error=message)
    save(output/'report.json',report)
    print(json.dumps(report,ensure_ascii=False),flush=True)
    if 'error' in report or report.get('blocked_units'): raise SystemExit(1)


if __name__=='__main__': main()
