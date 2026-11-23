"""Publish and audit the native history extension in one serialized run.

Audits the changed K-line scope and accepted release chains, not independently
changing intraday reference sources. The regular final migration audit retains
its existing live-reference checks.
"""
import json
import argparse
import os
from pathlib import Path
import subprocess
import tempfile
import re
import urllib.error

import publish_hikyuu_tdx_extended_history as publish
from hikyuu_daily_incremental import durable_json
from audit_cross_account_availability import accepted_snapshot, validate_snapshot
from audit_hikyuu_daily_release import accepted_expectations, verify_daily_targets
import audit_hikyuu_migration_final as baseline
from hikyuu_extended_history import verify_targets as verify_extension, assert_resolved
from hikyuu_fund_release import load_fund_release, verify_fund_targets
from hikyuu_acceptance_transport import ReadOnlyAuditDB

ACCOUNT_WORKER = r'''
import json,os,pwd,sys
sys.dont_write_bytecode=True
payload=json.load(sys.stdin)
sys.path.insert(0,payload['module_path'])
from audit_cross_account_availability import check_table,validate_snapshot
from hikyuu_acceptance_transport import ReadOnlyAuditDB
login=pwd.getpwuid(os.getuid()).pw_name
if login!='chenhao': raise ValueError('Expected the chenhao operator account')
snapshot=validate_snapshot(payload['snapshot'])
db=ReadOnlyAuditDB(payload['auth'])
rows={}
for table,expected in snapshot['expected'].items():
    result=check_table(db,table,expected,snapshot['accepted_through'],first=snapshot['first_dates'][table] if table in snapshot['first_dates'] else '2024-03-07')
    rows[table]=sum(int(row['rows']) for row in result)
print(json.dumps(dict(status='CROSS_ACCOUNT_FULL_TABLE_READ_VERIFIED',login=login,table_rows=rows)))
'''


def account_read(db,output):
    snapshot=validate_snapshot(accepted_snapshot())
    payload=dict(auth=db.auth,snapshot=snapshot,module_path=str(publish.stage.additions.ROOT/'historical/hikyuu/migration'))
    result=subprocess.run(['sudo','-n','-H','-u','chenhao','--','/usr/bin/python3','-c',ACCOUNT_WORKER],
        input=json.dumps(payload),capture_output=True,text=True,timeout=3600)
    if result.returncode:
        detail=(result.stdout+result.stderr).replace(db.auth['pwd'],'[REDACTED]') if db.auth['pwd'] else result.stdout+result.stderr
        (output/'cross-account.log').write_text(detail,encoding='utf-8')
        raise ValueError('Cross-account read failed; see redacted cross-account.log')
    report=json.loads(result.stdout)
    if report.get('status')!='CROSS_ACCOUNT_FULL_TABLE_READ_VERIFIED' or report.get('login')!='chenhao':
        raise ValueError('Cross-account child acceptance differs')
    durable_json(output/'cross-account.json',report)
    return report


def resume_receipt(db):
    accepted=publish.release.load_release()
    if accepted is None:
        raise ValueError('Read-only acceptance requires a verified publication receipt')
    journal=publish.release.read(publish.stage.CONTROL/'publish-attempt.json')
    plan_sha=publish.sha256_file(publish.stage.CONTROL/'publication-plan.json')
    if (journal.get('status') not in ('PUBLISHED_PENDING_ACCEPTANCE','COMPLETE')
            or journal.get('plan_sha256')!=plan_sha
            or set(journal.get('batches',{}))!={row['file'] for row in accepted['source']['batches']}
            or set(journal.get('metadata',{}))!={str(offset) for offset in range(0,len(accepted['plan']['metadata_proposals']),128)}
            or any(value.get('state')!='EXACT' for value in journal.get('batches',{}).values())
            or any(value.get('state')!='EXACT' for value in journal.get('metadata',{}).values())):
        raise ValueError('Read-only acceptance cannot resolve unfinished publication writes')
    publish.schema_and_pending(db,accepted['source'])
    plan=accepted['plan']
    actual,before,after=publish.metadata(db,accepted['source'],plan['metadata_proposals'])
    if (any(actual[key]!=after[key] for key in after)
            or [row for key,row in sorted(actual.items()) if key not in before]!=plan['other_metadata']
            or db.rows('SELECT market,lastDate FROM hku_base.market ORDER BY market')!=plan['watermark']):
        raise ValueError('Published metadata or market watermark changed before acceptance')
    return dict(accepted['receipt'],database_writes_this_run=False)


def run(db,output,*,resume_acceptance=False):
    context={}
    def progress(value):
        if 'query_id' in value and value['query_id']!=context.get('query_id'):
            for key in ('error','http_status'):
                context.pop(key,None)
        context.update(value)
        durable_json(output/'progress.json',context)
    def phase(name):
        context.clear()
        progress(dict(phase=name))
        print(json.dumps(dict(phase=name),separators=(',',':')),flush=True)
    if isinstance(db,ReadOnlyAuditDB):
        db.progress=progress
    if resume_acceptance:
        phase('VERIFYING_PUBLISHED_RECEIPT_READ_ONLY')
        published=resume_receipt(db)
    else:
        publisher_out=output/'publication'
        publisher_out.mkdir(mode=0o755)
        published=publish.publish(db,publisher_out)
        durable_json(publisher_out/'report.json',published)
    assert_resolved(publish.stage.PLAN_SHA256)
    phase('AUDITING_EXTENDED_AND_ORIGINAL_KLINES')
    extension=verify_extension(db,progress=progress)
    phase('AUDITING_ACCEPTED_DAILY_RELEASES')
    _,daily=accepted_expectations(baseline.BASE_EXPECTED)
    daily_result=verify_daily_targets(db,daily)
    phase('AUDITING_ORIGINAL_INDEX_BASELINES')
    from replace_index_klines_with_tdx import replacement_receipt
    keys,identity_hash=baseline.source_identity(db)
    if identity_hash!=baseline.EXPECTED_IDENTITY_SHA256:
        raise ValueError('Reviewed index directory differs')
    indices=baseline.audit_tdx_only_indices(db,keys,replacement_receipt(required=True),daily)
    phase('AUDITING_FUND_BASELINES_AND_DAILY_RELEASES')
    funds=verify_fund_targets(db,load_fund_release(required=True),extension_verified=True)
    phase('AUDITING_CHENHAO_FULL_TABLE_READS')
    account=account_read(db,output)
    phase('AUDITING_STOCK_HISTORY_RECEIPTS')
    stock=baseline.audit_stock_receipts(db,account['table_rows'],
        {name:value['rows'] for name,value in indices.items()},daily['totals'],funds)
    durable_json(output/'acceptance-details.json',dict(extension=extension,daily=daily_result,
        indices=indices,funds=funds,stock=stock,cross_account=account))
    result=dict(status='HIKYUU_TDX_EXTENDED_HISTORY_PUBLISHED_AND_ACCEPTED',production_writes=not resume_acceptance,
        database_writes_this_run=published['database_writes_this_run'],
        captured_through=published['captured_through'],accepted_daily_through=daily_result['through'],
        appended_rows=published['candidate_rows'],held_timestamp_rows=published['held_timestamp_rows'],
        metadata_updated=published['metadata_updated'],client_sample_rows=published['client_sample_rows'],
        existing_values_preserved=True,formal_schema_uuids_unchanged=True,market_watermark_unchanged=True,
        cross_account_read=account['status'],periods=list(publish.stage.TARGETS),
        report_directory=str(output))
    durable_json(output/'report.json',result)
    attempt_path=publish.stage.CONTROL/'publish-attempt.json'
    attempt=publish.release.read(attempt_path)
    attempt.update(status='COMPLETE',acceptance_report=str(output/'report.json'),
                   acceptance_sha256=publish.sha256_file(output/'report.json'))
    durable_json(attempt_path,attempt)
    assert_resolved()
    return result


def main():
    if os.name!='posix' or os.environ.get('SUDO_USER')!='chenhao':
        raise ValueError('Run with sudo from chenhao')
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--reviewed-commit',required=True)
    parser.add_argument('--resume-acceptance',action='store_true',
                        help='Verify the published receipt and run SELECT-only acceptance; never call the publisher')
    args=parser.parse_args()
    publish.stage.CONTROL.mkdir(parents=True,exist_ok=True)
    output=Path(tempfile.mkdtemp(prefix='acceptance_run_',dir=publish.stage.CONTROL))
    os.chmod(output,0o755)
    report=dict(status='HIKYUU_TDX_EXTENDED_ACCEPTANCE_STOPPED_REQUIRES_REVIEW',production_writes=False,
                report_directory=str(output))
    code=0
    try:
        if not re.fullmatch('[0-9a-f]{40}',args.reviewed_commit):
            raise ValueError('Expected the reviewed full commit SHA')
        repository=publish.stage.additions.ROOT
        subprocess.run(['git','-c','safe.directory='+str(repository),'-C',str(repository),'diff','--quiet',
            args.reviewed_commit,'--','historical/hikyuu/migration','scripts/verify'],check=True)
        with publish.publication_locks():
            auth=publish.stage.additions.load_auth()
            db=ReadOnlyAuditDB(auth) if args.resume_acceptance else publish.stage.additions.MinuteDB(auth)
            report=run(db,output,resume_acceptance=args.resume_acceptance)
    except Exception as exc:
        detail=str(exc)
        if isinstance(exc,urllib.error.HTTPError):
            try:
                detail+=': '+exc.read(4096).decode(errors='replace')
            except (OSError,ValueError):
                pass
        if 'auth' in locals() and auth.get('pwd'):
            detail=detail.replace(auth['pwd'],'[REDACTED]')
        report.update(production_writes=False if args.resume_acceptance else
                      None if (publish.stage.CONTROL/'publish-attempt.json').exists() else False,
                      database_writes_this_run=False if args.resume_acceptance else None,
                      error_type=type(exc).__name__,error=detail[:900])
        if (output/'progress.json').exists():
            progress=publish.release.read(output/'progress.json')
            report['failed_stage']=progress['phase']
            report['last_observed_check']=progress
        code=1
    durable_json(output/'report.json',report)
    print(json.dumps(report,ensure_ascii=False,separators=(',',':')),flush=True)
    return code


if __name__=='__main__':
    raise SystemExit(main())
