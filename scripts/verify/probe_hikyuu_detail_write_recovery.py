"""Offline anomaly summary plus isolated uncertain-write recovery experiment.

Never a production publisher. Assumes exclusive access to the disposable server.
An injected exception models loss of acknowledgement, not a real network fault.
"""
import argparse
from collections import Counter,defaultdict
import json
from pathlib import Path
import re

from review_hikyuu_detail_mapping import read,canonical,sha
from probe_hikyuu_detail_continuity import review
from probe_hikyuu_detail_market_day import save
from probe_hikyuu_detail_captured_sample import prepare
from probe_hikyuu_detail_isolated import main as run_isolated,signature

CONTINUITY_SHA='a9423adeb017931332a3df142808df7c620e9d4c0adc9059b87ee3fbd1a95027'
TABLES=('timeline','transdata','recovery_partial','recovery_conflict')


class LostAcknowledgement(RuntimeError):
    pass


def reconcile(rows,read_target,insert,folder,after_insert=None):
    """Full multiset compare. Never subtract/deduplicate or retry pending empties."""
    expected_hash=sha(canonical(rows))
    intent,receipt=folder/'intent.json',folder/'receipt.json'
    folder.mkdir(parents=True,exist_ok=True)
    for marker in (intent,receipt):
        if marker.exists() and read(marker)['candidate_sha256']!=expected_hash:
            raise ValueError('Pinned candidate changed')
    actual=read_target()
    if signature(actual)==signature(rows):
        save(receipt,dict(candidate_sha256=expected_hash,status='EXACT',rows=len(rows)))
        return 'REUSED'
    if actual:
        raise ValueError('Target is partial or conflicting; no write permitted')
    if intent.exists() or receipt.exists():
        raise ValueError('Pending or previously verified empty target requires review')
    save(intent,dict(candidate_sha256=expected_hash,status='INTENT'))
    insert(rows)
    if after_insert: after_insert()
    if signature(read_target())!=signature(rows):
        raise ValueError('Readback differs; inspect intent, do not blindly retry')
    save(receipt,dict(candidate_sha256=expected_hash,status='EXACT',rows=len(rows)))
    return 'INSERTED'


def callbacks(db,table,rows):
    if table not in TABLES or not rows: raise ValueError('Unexpected probe table or empty unit')
    market,code=rows[0]['market'],rows[0]['code']
    if market not in ('SH','SZ','BJ') or not re.fullmatch('[0-9]{6}',code):
        raise ValueError('Invalid probe identity')
    if any((r['market'],r['code'])!=(market,code) or not 1792684800<=r['date']<1792771200 for r in rows):
        raise ValueError('Expected single identity on pinned 2026-10-23')
    fields='market,code,toUnixTimestamp(date) AS date,price,vol'+(',buyorsell' if table!='timeline' else '')
    sql=(f"SELECT {fields} FROM hku_data.{table} WHERE market='{market}' AND code='{code}' "
         'AND date>=toDateTime(1792684800) AND date<toDateTime(1792771200)')
    return (lambda:db.rows(sql),lambda values:db.query('INSERT INTO hku_data.'+table+
        ' SETTINGS async_insert=0 FORMAT JSONEachRow\n'+'\n'.join(map(json.dumps,values))))


def exercise(db,expected,out):
    if db.readonly: raise ValueError('Experiment requires the isolated writable connection')
    units=[]
    for table,rows in expected.items():
        grouped=defaultdict(list)
        for row in rows: grouped[(row['market'],row['code'])].append(row)
        for key,values in sorted(grouped.items()): units.append((table,''.join(key),values))
    work=out/'write-recovery'
    work.mkdir()
    table,identity,rows=units[0]
    get,put=callbacks(db,table,rows)
    def lose_ack(): raise LostAcknowledgement('Controlled failure after synchronous insert')
    try:
        reconcile(rows,get,put,work/(table+'_'+identity),lose_ack)
        raise AssertionError('Expected injected stop')
    except LostAcknowledgement:
        pass
    missing_receipt=not (work/(table+'_'+identity)/'receipt.json').exists()
    if not missing_receipt: raise AssertionError('Injected stop unexpectedly committed receipt')
    def run():
        results=Counter()
        for table,identity,values in units:
            get,put=callbacks(db,table,values)
            results[reconcile(values,get,put,work/(table+'_'+identity))]+=1
        return dict(results)
    resumed=run()
    if resumed.get('REUSED')!=1 or resumed.get('INSERTED',0)!=len(units)-1:
        raise ValueError('Unexpected resume writes')
    replay=run()
    if replay!={'REUSED':len(units)}: raise ValueError('Replay performed a new insert')
    controls={}
    source=next(values for table,_,values in units if table=='transdata' and len(values)>2)
    for name,bad_rows in [('recovery_partial',source[:1]),
                          ('recovery_conflict',[{**r,'price':r['price']+1} for r in source])]:
        db.query('CREATE TABLE hku_data.'+name+' AS hku_data.transdata')
        get,put=callbacks(db,name,source)
        put(bad_rows)
        before=signature(get())
        attempted=[]
        def forbidden_write(_):
            attempted.append(True)
            raise AssertionError('Conflicting target must not be written')
        try:
            reconcile(source,get,forbidden_write,work/name)
            raise AssertionError('Expected refusal of inconsistent target')
        except ValueError as exc:
            if 'partial or conflicting' not in str(exc): raise
        if attempted or signature(get())!=before: raise AssertionError('Negative control changed target')
        controls[name]='BLOCKED_WITHOUT_WRITE'
    return dict(simulated_ack_loss=True,actual_process_kill_tested=False,
        missing_receipt_after_insert=missing_receipt,units=len(units),resume=resumed,replay=replay,
        negative_controls=controls,concurrent_writers_tested=False,production_ready=False)


def summarize(root):
    plan,report=read(root/'plan.json'),read(root/'report.json')
    if (sha(canonical(plan))!=CONTINUITY_SHA or report['plan_sha256']!=CONTINUITY_SHA
            or report['status']!='TDX_DETAIL_CONTINUITY_AND_FILE_REPLAY_STUDIED_NO_WRITES'
            or report['completed_sessions']!=120 or report['replay_network_connections']!=0):
        raise ValueError('Expected verified continuity study')
    sessions=[]
    for day in plan['dates']:
        for row in plan['scope']:
            identity=row['market']+row['code']
            receipt=read(root/identity/str(day)/'receipt.json')
            if receipt['identity']!=identity or receipt['day']!=day or receipt['kind']!=row['kind']:
                raise ValueError('Continuity receipt belongs to another session')
            sessions.append(review(root,receipt,CONTINUITY_SHA))
    if sessions!=read(root/'sessions.json'): raise ValueError('Saved session review changed')
    counts=dict(Counter(r['disposition'] for r in sessions))
    if counts!=report['dispositions']: raise ValueError('Continuity counts changed')
    grouped=defaultdict(list)
    for r in sessions:
        if r['disposition']=='RETAIN_RAW_REVIEW_REQUIRED': grouped[r['identity']].append(r)
    summary=[]
    for identity,values in sorted(grouped.items()):
        summary.append(dict(identity=identity,dates=[r['day'] for r in values],
            reasons=dict(Counter(flag for r in values for flag in
                set(r['encoding_review']+[f for flags in r['flags'].values() for f in flags]))),
            empty_dates={k:[r['day'] for r in values if r['rows'][k]==0] for k in ('TIMELINE','TRANSACTION')}))
    return dict(source_directory=str(root),plan_sha256=CONTINUITY_SHA,dispositions=counts,
                all_reviewed_identities=summary,publication_authorized=False)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory',required=True,type=Path)
    parser.add_argument('--continuity-directory',required=True,type=Path)
    args=parser.parse_args()
    summary=summarize(args.continuity_directory.resolve())
    print(json.dumps(dict(phase='FULL_ANOMALY_SUMMARY_VERIFIED',production_writes=False,**summary),ensure_ascii=False),flush=True)
    case=prepare(args.source_directory.resolve())
    case['evidence']['continuity_review']=summary
    case['publish_probe']=exercise
    run_isolated(case)


if __name__=='__main__':
    main()
