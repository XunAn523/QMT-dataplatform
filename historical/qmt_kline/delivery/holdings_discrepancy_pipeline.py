"""Publish/import seventeen explicitly marked source-discrepancy batches."""
import argparse
import json
import os
import time
from pathlib import Path

from ..contracts.common import atomic_json, read_json, sha256_file
from .backfill_delivery_cli import BackfillSftpPublisher
from .windows_daily_sftp_cli import config_from_environment, connect_sftp
from .holdings_backfill_pipeline import _remote_json
from ..importer.clickhouse_daily_adapter import SingleWriterGuard
from ..importer.linux_backfill_import_cli import run_one
from ..importer.backfill_current_state_adapter import BackfillScope

from ..contracts.source_quality_review import SCOPE, validate_review
TASK='holdings_source_discrepancy_17_v1'
EXPECTED=SCOPE


def validate(entries):
    if len(entries)!=17 or {(e['date'],e['symbol']) for e in entries}!=EXPECTED:
        raise ValueError('exact seventeen reviewed days required')
    ids=[e['run_id'] for e in entries]
    if len(set(ids))!=17 or any('/' in x or '\\' in x or not x.startswith('backfill_') for x in ids):
        raise ValueError('invalid delivery identities')


def send(root, env):
    plan=read_json(root/'plan.json')
    if (read_json(root/'plan.json.seal')['sha256']!=sha256_file(root/'plan.json')
            or plan['policy']!='source_cross_period_mismatch'):
        raise ValueError('followup plan changed')
    entries=[]
    for row in plan['resolved']:
        path=Path(row['delivery_dir'])
        if sha256_file(path/'manifest.json')!=row['manifest_sha256']:
            raise ValueError('prepared manifest changed')
        manifest=read_json(path/'manifest.json')
        if manifest['source_manifest_sha256']!=row['source_quality_review']['repeat_report_sha256']:
            raise ValueError('source identity differs')
        validate_review(row['source_quality_review'],manifest,[row['symbol']],row['manifest_sha256'])
        entries.append(dict(date=row['date'],symbol=row['symbol'],run_id=manifest['run_id'],
                            manifest_sha256=row['manifest_sha256'],source_quality_review=row['source_quality_review']))
    validate(entries)
    control=dict(task_id=TASK,status='TRANSFER_FINISHED',deliveries=entries,
                 plan_sha256=sha256_file(root/'plan.json'))
    settings=dict(env)
    daily=settings['QMT_SFTP_REMOTE_ROOT'].rstrip('/')
    settings['QMT_SFTP_REMOTE_ROOT']=daily+'_backfill'
    with SingleWriterGuard(root/'followup_sender.lock'):
        ssh,sftp=connect_sftp(config_from_environment(settings))
        try:
            publisher=BackfillSftpPublisher(sftp,settings['QMT_SFTP_REMOTE_ROOT'])
            for i,row in enumerate(plan['resolved'],1):
                publisher.publish(Path(row['delivery_dir']))
                print(json.dumps(dict(stage='DISCREPANCY_SEND',done=i,total=17)),flush=True)
            remote=daily+'_backfill_control'
            publisher._mkdir_if_missing(remote)
            _remote_json(sftp,remote+'/'+TASK+'.json',control)
            atomic_json(root/'followup_send_status.json',control)
        finally:
            sftp.close()
            ssh.close()
    return dict(status='DISCREPANCY_SFTP_PUBLISHED',sent_count=17)


def import_all(control_path,incoming,receipts,env,*,importer=run_one):
    control=read_json(control_path)
    if control['task_id']!=TASK or control['status']!='TRANSFER_FINISHED':
        raise ValueError('unexpected followup control')
    validate(control['deliveries'])
    receipts.mkdir(parents=True,exist_ok=True)
    with SingleWriterGuard(receipts/'batch.lock'):
        state_path=receipts/(TASK+'.json')
        digest=sha256_file(control_path)
        state=read_json(state_path) if state_path.exists() else dict(control_sha256=digest,verified={},failed={})
        if state['control_sha256']!=digest:
            raise ValueError('followup control changed')
        for row in sorted(control['deliveries'],key=lambda r:(r['date'],r['symbol'])):
            run=row['run_id']
            delivery=incoming/run
            if sha256_file(delivery/'manifest.json')!=row['manifest_sha256']:
                raise ValueError('uploaded manifest changed')
            if read_json(delivery/'manifest.json')['source_manifest_sha256']!=row['source_quality_review']['repeat_report_sha256']:
                raise ValueError('source report binding differs')
            validate_review(row['source_quality_review'],read_json(delivery/'manifest.json'),[row['symbol']],row['manifest_sha256'])
            if run in state['verified']:
                saved=state['verified'][run]
                if sha256_file(Path(saved['receipt_path']))!=saved['receipt_sha256']:
                    raise ValueError('verified receipt changed')
                continue
            try:
                while True:
                    result=importer(delivery,BackfillScope(row['date'],(row['symbol'],)),env,
                        execute=True,receipt_root=receipts,cleanup_intermediates=True,
                        allow_empty_scope_older_acquisition=True,source_quality_review=row['source_quality_review'])
                    if result['status']!='WAITING_FOR_DAILY':
                        break
                    print(json.dumps(result),flush=True)
                    time.sleep(10)
                if result['status']!='BACKFILL_VERIFIED':
                    raise ValueError('followup audit did not pass')
                state['verified'][run]={k:result[k] for k in ('receipt_path','receipt_sha256')}
                state['failed'].pop(run,None)
                state['status']='IMPORTING'
            except Exception as exc:
                message=str(exc)
                if env.get('CLICKHOUSE_PASSWORD'):
                    message=message.replace(env['CLICKHOUSE_PASSWORD'],'[REDACTED]')
                state['failed'][run]=message
                state['status']='DISCREPANCY_REQUIRES_REVIEW'
                atomic_json(state_path,state)
                raise
            atomic_json(state_path,state)
            print(json.dumps(dict(stage='DISCREPANCY_IMPORT',done=len(state['verified']),total=17)),flush=True)
        state.update(status='DISCREPANCY_VERIFIED',verified_count=17,remaining_quality_count=0)
        atomic_json(state_path,state)
        return dict(status=state['status'],verified_count=17,remaining_quality_count=0,report_path=str(state_path))


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('mode',choices=['send','import'])
    for arg in ('root','control','incoming','receipts'):
        p.add_argument('--'+arg,type=Path)
    a=p.parse_args()
    try:
        result=send(a.root,os.environ) if a.mode=='send' else import_all(a.control,a.incoming,a.receipts,os.environ)
        print(json.dumps(result),flush=True)
    except Exception as exc:
        message=str(exc)
        if os.environ.get('CLICKHOUSE_PASSWORD'):
            message=message.replace(os.environ['CLICKHOUSE_PASSWORD'],'[REDACTED]')
        if os.environ.get('QMT_SFTP_PASSWORD'):
            message=message.replace(os.environ['QMT_SFTP_PASSWORD'],'[REDACTED]')
        print(json.dumps(dict(status='DISCREPANCY_REQUIRES_REVIEW',error=message)),flush=True)
        raise SystemExit(1)


if __name__=='__main__':
    main()
