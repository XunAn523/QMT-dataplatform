"""Read-only full captured-day detail candidate review. Never a publisher."""
import argparse
from collections import Counter,defaultdict
import gzip
import json
from pathlib import Path
import re
import sys
import tempfile
import time

from prepare_hikyuu_detail_first_release import BASE,ROOT,SELECTED,schema,target_summary
from probe_hikyuu_detail_captured_sample import PLAN_SHA,DAY,convert
from probe_hikyuu_detail_market_day import save
from review_hikyuu_detail_mapping import canonical,read,sha,verify_receipt
from replay_hikyuu_detail_time_rules import ordered_pages

TABLES=('timeline','transdata')


def source_scope(root):
    plan,report=read(root/'plan.json'),read(root/'report.json')
    if (sha(canonical(plan))!=PLAN_SHA or plan['day']!=DAY or report['plan_sha256']!=PLAN_SHA
            or report['status']!='TDX_DETAIL_MARKET_DAY_STUDIED_NO_WRITES' or report['errors']
            or report['completed_jobs']!=report['planned_jobs']):
        raise ValueError('Require the pinned completed all-market capture')
    scope={r['market']+r['code']:r for r in plan['scope']}
    if len(scope)!=len(plan['scope']) or any(not re.fullmatch('(SH|SZ|BJ)[0-9]{6}',i) for i in scope):
        raise ValueError('Invalid captured scope')
    return scope


def stock_metadata(db,scope):
    rows=db.rows('SELECT market,code,type,valid,startDate,endDate FROM hku_base.stock ORDER BY market,code')
    result=defaultdict(list)
    for row in rows:
        identity=row['market']+row['code']
        if identity in scope: result[identity].append(row)
    return dict(result)


def inventory(db):
    if not db.readonly: raise ValueError('Only read-only database access permitted')
    result={}
    for table in TABLES:
        rows=db.rows('SELECT market,code,count() AS rows FROM hku_data.'+table+
            ' WHERE date>=toDateTime(1792684800) AND date<toDateTime(1792771200) GROUP BY market,code ORDER BY market,code')
        result[table]={}
        for row in rows:
            identity=row['market']+row['code']
            if not re.fullmatch('(SH|SZ|BJ)[0-9]{6}',identity) or identity in result[table]:
                raise ValueError('Unexpected target identity')
            result[table][identity]=int(row['rows'])
    return result


def target_rows(db,table,identity):
    if not db.readonly or table not in TABLES or not re.fullmatch('(SH|SZ|BJ)[0-9]{6}',identity):
        raise ValueError('Invalid read scope')
    fields='market,code,toUnixTimestamp(date) AS date,price,vol'+(',buyorsell' if table=='transdata' else '')
    return db.rows('SELECT '+fields+' FROM hku_data.'+table+" WHERE market='"+identity[:2]+"' AND code='"+identity[2:]+"'"
        ' AND date>=toDateTime(1792684800) AND date<toDateTime(1792771200)')


def classify(identity,row,receipt,payload,transactions,metadata):
    reasons=[]
    if receipt['kind']!=row['kind']: raise ValueError('Captured kind mismatch: '+identity)
    kinds={'EQUITY':(1,8,9,11),'INDEX':(2,),'FUND':(4,5)}
    if row['kind'] not in kinds or int(row['type']) not in kinds[row['kind']]:
        reasons.append('UNREVIEWED_SECURITY_TYPE')
    if (len(metadata)!=1 or metadata[0]['type']!=int(row['type']) or metadata[0]['valid']!=1
            or not metadata[0]['startDate']<=DAY<=metadata[0]['endDate']):
        reasons.append('METADATA_REQUIRES_REVIEW')
    flags={k:v['flags'] for k,v in receipt['datasets'].items()}
    reasons.extend(sorted({flag for values in flags.values() for flag in values}))
    if receipt['datasets']['TRANSACTION']['status'] not in ('EMPTY','EMPTY_END_OBSERVED'):
        reasons.append('TRANSACTION_BOUNDARY_UNVERIFIED')
    empty=[name for name in ('TIMELINE','TRANSACTION') if not payload[name]]
    if empty: reasons.append('EMPTY_SOURCE_NOT_CLASSIFIED')
    if len(payload['TRANSACTION'])==1: reasons.append('SINGLE_RECORD_REVIEW')
    for name in ('TIMELINE','TRANSACTION'):
        if payload[name] and all(r.get('vol')==0 for r in payload[name]): reasons.append('ALL_ZERO_VOLUME_REVIEW')
    if len(payload['DAY_reference'])!=1: reasons.append('DAY_REFERENCE_MISSING_OR_MULTIPLE_REVIEW')
    values=None
    try:
        values,_,_=convert(identity,int(row['type']),payload,transactions)
        if any(r['price']<=0 for rows in values.values() for r in rows): reasons.append('NONPOSITIVE_PRICE_REVIEW')
    except (ValueError,KeyError,TypeError) as exc:
        reasons.append('ENCODING_REVIEW: '+str(exc))
    return dict(identity=identity,kind=row['kind'],day=DAY,source_files=receipt['files'],source_flags=flags,
        source_rows={k:len(payload[k]) for k in ('TIMELINE','TRANSACTION')},empty_datasets=empty,
        reasons=sorted(set(reasons))),values


def build(db,root,output,scope):
    baseline=schema(db)
    metadata=stock_metadata(db,scope)
    before=inventory(db)
    counts=Counter()
    by_kind=defaultdict(Counter)
    totals=Counter()
    targets=Counter()
    existing_hashes={}
    pilot={}
    candidates=[]
    candidate_dir=output/'candidates'
    candidate_dir.mkdir()
    started=time.monotonic()
    with (output/'sessions.jsonl').open('w',encoding='utf-8') as stream:
        for index,(identity,row) in enumerate(sorted(scope.items()),1):
            folder=root/identity/str(DAY)
            receipt,payload=verify_receipt(folder,PLAN_SHA,identity,DAY)
            transactions=ordered_pages(folder/'requests.jsonl.gz',identity,DAY,payload['TRANSACTION'])
            item,values=classify(identity,row,receipt,payload,transactions,metadata.get(identity,[]))
            item['targets']={}
            for table in TABLES:
                actual=target_rows(db,table,identity) if before[table].get(identity,0) else []
                if len(actual)!=before[table].get(identity,0): raise ValueError('Target count changed: '+identity)
                if before[table].get(identity,0):
                    existing_hashes[(table,identity)]=target_summary([],actual)['target_multiset_sha256']
                if values is not None:
                    summary=target_summary(values[table],actual)
                    item['targets'][table]=summary
                    if summary['state']=='CONFLICT': item['reasons'].append('TARGET_CONFLICT:'+table)
                    targets[summary['state']]+=1
                else:
                    item['targets'][table]=dict(state='NOT_COMPARED_ENCODING_HELD',target_rows=len(actual))
            item['reasons']=sorted(set(item['reasons']))
            if not item['reasons']:
                item['disposition']='CANDIDATE_NOT_AUTHORIZED'
                raw=gzip.compress(canonical(values),mtime=0)
                name=identity+'.json.gz'
                (candidate_dir/name).write_bytes(raw)
                item['candidate_file']='candidates/'+name
                item['candidate_file_sha256']=sha(raw)
                candidates.append({k:item[k] for k in ('identity','kind','candidate_file','candidate_file_sha256','source_files','targets')})
                totals.update({t:len(r) for t,r in values.items()})
            else:
                item['disposition']='HELD_SOURCE_EMPTY' if item['empty_datasets'] else 'HELD_REVIEW_REQUIRED'
            if identity in SELECTED:
                pilot[identity]=not item['reasons'] and all(v['state']=='EXACT_REUSABLE' for v in item['targets'].values())
            counts[item['disposition']]+=1
            by_kind[row['kind']][item['disposition']]+=1
            stream.write(canonical(item).decode()+'\n')
            if index%100==0:
                stream.flush()
                print(json.dumps(dict(phase='REVIEWING_CAPTURED_DAY',completed=index,total=len(scope),dispositions=dict(counts))),flush=True)
    if set(pilot)!=set(SELECTED) or not all(pilot.values()): raise ValueError('Published pilot is not intact and exactly reusable')
    if inventory(db)!=before: raise ValueError('Target counts changed during review; regenerate snapshot')
    for (table,identity),digest in existing_hashes.items():
        if target_summary([],target_rows(db,table,identity))['target_multiset_sha256']!=digest:
            raise ValueError('Existing target content changed during review')
    if schema(db)!=baseline or stock_metadata(db,scope)!=metadata:
        raise ValueError('Schema or captured-scope metadata changed during review')
    plan=dict(day=DAY,source_directory=str(root),source_plan_sha256=PLAN_SHA,scope_count=len(scope),
        schema=baseline,metadata=metadata,initial_target_inventory=before,candidates=candidates,
        sessions_sha256=sha((output/'sessions.jsonl').read_bytes()),
        target_recheck_required_before_publish=True,publication_authorized=False,
        code_sha256={name:sha((Path(__file__).parent/name).read_bytes()) for name in (
            'prepare_hikyuu_detail_market_release.py','prepare_hikyuu_detail_first_release.py',
            'probe_hikyuu_detail_captured_sample.py','review_hikyuu_detail_mapping.py','replay_hikyuu_detail_time_rules.py')})
    save(output/'plan.json',plan)
    return dict(status='TDX_DETAIL_MARKET_RELEASE_CANDIDATES_REVIEWED_NO_WRITES',production_writes=False,
        publication_authorized=False,day=DAY,scope_count=len(scope),dispositions=dict(counts),
        by_kind={k:dict(v) for k,v in by_kind.items()},candidate_rows=dict(totals),target_states=dict(targets),
        published_pilot_reusable_securities=len(pilot),plan_sha256=sha(canonical(plan)),
        elapsed_seconds=round(time.monotonic()-started,2),report_directory=str(output))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory',required=True,type=Path)
    args=parser.parse_args()
    parent=BASE/'detail_market_release_preflight_20261026'
    parent.mkdir(parents=True,exist_ok=True)
    output=Path(tempfile.mkdtemp(prefix='run_',dir=parent))
    print(json.dumps(dict(phase='STARTING_READ_ONLY_MARKET_REVIEW',report_directory=str(output))),flush=True)
    auth={}
    try:
        root=args.source_directory.resolve()
        scope=source_scope(root)
        sys.path.insert(0,str(ROOT/'historical/hikyuu/migration'))
        from hikyuu_clickhouse_auth import load_auth
        from test_qmt_isolated import Connection
        auth=load_auth()
        result=build(Connection(auth['url'],auth['usr'],auth['pwd'],True),root,output,scope)
    except Exception as exc:
        message=str(exc)
        if auth.get('pwd'): message=message.replace(auth['pwd'],'[REDACTED]')
        result=dict(status='TDX_DETAIL_MARKET_RELEASE_REVIEW_STOPPED_NO_WRITES',production_writes=False,
            publication_authorized=False,error_type=type(exc).__name__,error=message,report_directory=str(output))
    save(output/'report.json',result)
    print(json.dumps(result,ensure_ascii=False),flush=True)
    if 'error' in result: raise SystemExit(1)


if __name__=='__main__': main()
