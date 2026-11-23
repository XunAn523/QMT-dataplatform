"""Read-only target recheck for the fixed 6,618 reviewed detail units."""
import argparse
from collections import Counter
import gzip
import json
from pathlib import Path
import sys
import tempfile

from prepare_hikyuu_detail_market_release import (BASE,ROOT,source_scope,stock_metadata,inventory,
    target_rows,ordered_pages,convert,schema,target_summary)
from probe_hikyuu_detail_captured_sample import PLAN_SHA,DAY
from probe_hikyuu_detail_market_day import save
from review_hikyuu_detail_mapping import read,canonical,sha,verify_receipt

CANDIDATES_SHA='0b859fb530378eae3baf9e491e7572a253580c639d7bb34db86ab6af81adb78a'
TABLES={'TIMELINE':'timeline','TRANSACTION':'transdata'}


def load_candidates(root):
    report=read(root/'report.json')
    raw=(root/'target-recheck-candidates.jsonl').read_bytes()
    if (report['status']!='TDX_DETAIL_ACCEPTANCE_REVIEW_PREPARED_NO_WRITES'
            or sha(raw)!=CANDIDATES_SHA or report['output_sha256']['target-recheck-candidates.jsonl']!=CANDIDATES_SHA):
        raise ValueError('Require pinned acceptance candidates')
    rows=[json.loads(line) for line in raw.splitlines()]
    if len(rows)!=6618 or len({(r['identity'],r['dataset']) for r in rows})!=len(rows):
        raise ValueError('Candidate unit scope differs')
    if any(r['review_state']!='READY_FOR_TARGET_RECHECK' or r['review_blockers'] or r['dataset'] not in TABLES for r in rows):
        raise ValueError('Candidate contains unresolved blockers')
    return rows


def build(db,source,output,candidates):
    if not db.readonly: raise ValueError('Read-only connection required')
    scope=source_scope(source)
    selected={r['identity'] for r in candidates}
    if not selected<=set(scope): raise ValueError('Identity outside captured scope')
    baseline=schema(db)
    metadata=stock_metadata(db,selected)
    before=inventory(db)
    existing={}
    for table,identities in before.items():
        for identity,count in identities.items():
            actual=target_rows(db,table,identity)
            if len(actual)!=count: raise ValueError('Target count changed')
            existing[(table,identity)]=target_summary([],actual)['target_multiset_sha256']
    (output/'candidates').mkdir()
    units=[]
    states=Counter()
    last=None
    for index,item in enumerate(sorted(candidates,key=lambda r:(r['identity'],r['dataset'])),1):
        identity=item['identity']
        if identity!=last:
            row=scope[identity]
            folder=source/identity/str(DAY)
            receipt,payload=verify_receipt(folder,PLAN_SHA,identity,DAY)
            transactions=ordered_pages(folder/'requests.jsonl.gz',identity,DAY,payload['TRANSACTION'])
            values,_,_=convert(identity,int(row['type']),payload,transactions)
            last=identity
        table=TABLES[item['dataset']]
        wanted=values[table]
        if len(wanted)!=item['counts']['rows']: raise ValueError('Candidate count differs from reviewed scope')
        actual=target_rows(db,table,identity) if before[table].get(identity,0) else []
        if len(actual)!=before[table].get(identity,0): raise ValueError('Target changed')
        summary=target_summary(wanted,actual)
        current=metadata.get(identity,[])
        blockers=[]
        if (len(current)!=1 or current[0]['type']!=int(row['type']) or current[0]['valid']!=1
                or not current[0]['startDate']<=DAY<=current[0]['endDate']): blockers.append('METADATA_REQUIRES_REVIEW')
        if summary['state']=='CONFLICT': blockers.append('EXISTING_TARGET_CONFLICT')
        filename='candidates/'+table+'_'+identity+'.json.gz'
        packed=gzip.compress(canonical(wanted),mtime=0)
        (output/filename).write_bytes(packed)
        units.append(dict(identity=identity,table=table,day=DAY,source_files=receipt['files'],
            candidate_file=filename,candidate_file_sha256=sha(packed),candidate_sha256=sha(canonical(wanted)),
            annotations=item['annotations'],blockers=blockers,**summary))
        states[summary['state']]+=1
        if index%200==0: print(canonical(dict(phase='RECHECKING_REVIEWED_TARGET_UNITS',completed=index,total=len(candidates))).decode(),flush=True)
    if inventory(db)!=before or schema(db)!=baseline or stock_metadata(db,selected)!=metadata:
        raise ValueError('Target inventory, schema or metadata changed during review')
    for (table,identity),digest in existing.items():
        if target_summary([],target_rows(db,table,identity))['target_multiset_sha256']!=digest:
            raise ValueError('Existing detail content changed')
    plan=dict(day=DAY,review_candidates_sha256=CANDIDATES_SHA,source_plan_sha256=PLAN_SHA,source_directory=str(source),
        schema=baseline,metadata=metadata,initial_inventory=before,units=units,
        publication_authorized=False,target_recheck_required_before_publish=True)
    save(output/'plan.json',plan)
    blocked=[u for u in units if u['blockers']]
    return dict(status='TDX_DETAIL_QUALITY_TARGETS_RECHECKED_NO_WRITES' if not blocked else 'TDX_DETAIL_QUALITY_TARGETS_BLOCKED_NO_WRITES',
        production_writes=False,publication_authorized=False,units=len(units),target_states=dict(states),
        blocked_units=len(blocked),blocked_examples=blocked[:3],
        candidate_rows=sum(u['source_rows'] for u in units),
        new_rows_if_published=sum(u['source_rows'] for u in units if u['state']=='EMPTY_CANDIDATE' and not u['blockers']),
        existing_scope_rechecked=len(existing),plan_sha256=sha(canonical(plan)))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory',required=True,type=Path)
    parser.add_argument('--review-directory',required=True,type=Path)
    args=parser.parse_args()
    parent=BASE/'detail_quality_target_preflight_20261027'
    parent.mkdir(parents=True,exist_ok=True)
    output=Path(tempfile.mkdtemp(prefix='run_',dir=parent))
    auth={}
    try:
        candidates=load_candidates(args.review_directory)
        sys.path.insert(0,str(ROOT/'historical/hikyuu/migration'))
        from hikyuu_clickhouse_auth import load_auth
        from test_qmt_isolated import Connection
        auth=load_auth()
        result=build(Connection(auth['url'],auth['usr'],auth['pwd'],True),args.source_directory,output,candidates)
    except Exception as exc:
        message=str(exc)
        if auth.get('pwd'): message=message.replace(auth['pwd'],'[REDACTED]')
        result=dict(status='TDX_DETAIL_QUALITY_TARGET_RECHECK_STOPPED_NO_WRITES',production_writes=False,
                    error_type=type(exc).__name__,error=message)
    result['report_directory']=str(output)
    save(output/'report.json',result)
    print(canonical(result).decode(),flush=True)
    if 'error' in result or result.get('blocked_units'): raise SystemExit(1)


if __name__=='__main__': main()
