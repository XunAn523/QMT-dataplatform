"""Finite Windows sender and Linux importer for the frozen holdings task."""
import argparse
import json
import os
import posixpath
import time
from pathlib import Path

from ..collection.holdings_backfill_collector import TASK_ID, END_DATE, verify_checkpoint, classify
from ..prototypes.backfill import PROTOTYPE_holdings_probe as probe
from ..prototypes.backfill.PROTOTYPE_holdings_probe import HOLDINGS, LISTED_DATES, FIXED_START_DATE
from ..contracts.common import atomic_json, read_json, sha256_file
from .backfill_delivery_cli import prepare, BackfillSftpPublisher
from .windows_daily_sftp_cli import config_from_environment, connect_sftp
from ..importer.backfill_current_state_adapter import BackfillScope
from ..importer.linux_backfill_import_cli import run_one
from ..importer.clickhouse_daily_adapter import SingleWriterGuard
from ..contracts.daily_ack import canonical_sha256


def validate_amount_repair(state, control_sha):
    evidence=state.get('amount_repair')
    if not evidence:
        return
    path=Path(evidence['path'])
    if sha256_file(path)!=evidence['sha256']:
        raise ValueError('amount repair evidence changed')
    saved=read_json(path)
    payload=saved['payload']
    if (canonical_sha256(payload)!=saved['sha256'] or payload['status']!='COMPLETE'
            or payload['control_sha256']!=control_sha or payload['final_audit']['difference_count']!=0):
        raise ValueError('amount repair evidence is not complete')
    original=payload['original_state']['verified']
    if any(state['verified'].get(k)!=v for k,v in original.items()):
        raise ValueError('legacy verified receipts differ from repair evidence')


def _remote_json(sftp, path, value):
    text = json.dumps(value, ensure_ascii=False, sort_keys=True)
    try:
        with sftp.open(path, 'r') as stream:
            old = json.loads(stream.read())
    except FileNotFoundError:
        old = None
    if old is not None:
        if old != value:
            raise ValueError('remote completion differs; do not overwrite')
        return
    temporary = path + '.partial'
    with sftp.open(temporary, 'w') as stream:
        stream.write(text)
    sftp.rename(temporary, path)


def validate_plan(plan):
    if (plan['task_id'] != TASK_ID or plan['end_date'] != END_DATE or
            plan['start_date'] != FIXED_START_DATE or plan['symbols'] != list(HOLDINGS) or
            plan['listed_dates'] != LISTED_DATES):
        raise ValueError('frozen plan identity mismatch')
    for dates in plan['calendars'].values():
        if not dates or dates != sorted(set(dates)) or dates[0] != FIXED_START_DATE or dates[-1] != END_DATE:
            raise ValueError('frozen calendar bounds/order invalid')
    expected = sorted((d,s) for s in HOLDINGS for d in plan['calendars'][s[-2:]] if d >= max(FIXED_START_DATE,LISTED_DATES[s]))
    if [(t['date'],t['symbol']) for t in plan['tasks']] != expected:
        raise ValueError('frozen plan coverage differs from calendar/listing dates')
    return expected


def send_all(state_root, output_root, environ, *, follow=False):
    state_root, output_root = Path(state_root), Path(output_root)
    while not (state_root/'plan.json').exists():
        if not follow:
            return {'status':'WAITING_FOR_COLLECTOR'}
        time.sleep(5)
    plan = read_json(state_root/'plan.json')
    validate_plan(plan)
    if read_json(state_root/'plan.json.seal')['sha256'] != sha256_file(state_root/'plan.json'):
        raise ValueError('frozen plan seal changed')
    env = dict(environ)
    daily_root = env['QMT_SFTP_REMOTE_ROOT'].rstrip('/')
    env['QMT_SFTP_REMOTE_ROOT'] = daily_root + '_backfill'
    config = config_from_environment(env)
    output_root.mkdir(parents=True, exist_ok=True)
    # Sender lock is separate from QMT collection and the DAILY sender.
    with SingleWriterGuard(output_root/'sender.lock'):
        ssh, sftp = connect_sftp(config)
        try:
            publisher = BackfillSftpPublisher(sftp, config.remote_root)
            deliveries, exceptions = [], []
            for index, task in enumerate(plan['tasks']):
                key = task['date'] + '_' + task['symbol']
                marker = state_root/'tasks'/(key+'.json')
                while not marker.exists():
                    status = read_json(state_root/'status.json') if (state_root/'status.json').exists() else {}
                    if not follow or status.get('status') in {'PAUSED','STOPPED_ERROR','COLLECTION_FINISHED'}:
                        return {'status':'WAITING_FOR_COLLECTOR','task':key,'collector_status':status.get('status')}
                    # Keep the SFTP session alive while the next source day runs.
                    time.sleep(5)
                    sftp.stat(config.remote_root)
                record = read_json(marker)
                verify_checkpoint(record)
                if record['status'] == 'CONFIRMED_SUSPENSION' and classify(read_json(Path(record['report_path'])),probe) != 'CONFIRMED_SUSPENSION':
                    raise ValueError('suspension checkpoint does not match source evidence')
                if record['status'] != 'COLLECTED':
                    exceptions.append({k:record[k] for k in ('date','symbol','status','report_sha256')})
                    if record.get('evidence_url'):
                        exceptions[-1]['evidence_url'] = record['evidence_url']
                else:
                    try:
                        ready = prepare(record['report_path'],output_root)
                    except ValueError as exc:
                        exceptions.append(dict(task,status='CONVERSION_REQUIRES_REVIEW',error=str(exc)))
                    else:
                        publisher.publish(ready)
                        manifest = read_json(ready/'manifest.json')
                        deliveries.append(dict(task,run_id=manifest['run_id'],manifest_sha256=sha256_file(ready/'manifest.json')))
                atomic_json(output_root/'send_status.json', {'status':'SENDING','task_id':TASK_ID,
                            'completed_count':index+1,'task_count':len(plan['tasks']),
                            'sent_count':len(deliveries),'exception_count':len(exceptions)})
                print(json.dumps({'stage':'SEND','done':index+1,'total':len(plan['tasks']),'task':key}),flush=True)
            control = daily_root + '_backfill_control'
            publisher._mkdir_if_missing(control)
            result = {'task_id':TASK_ID,'status':'TRANSFER_FINISHED','plan':plan,'plan_sha256':sha256_file(state_root/'plan.json'),
                      'task_count':len(plan['tasks']), 'deliveries':deliveries,'exceptions':exceptions}
            _remote_json(sftp,posixpath.join(control,TASK_ID+'.json'),result)
            atomic_json(output_root/'send_status.json',result)
            return result
        finally:
            sftp.close()
            ssh.close()


def import_all(control_path, incoming, receipt_root, environ, *, follow=False, importer=run_one):
    control_path, incoming, receipt_root = Path(control_path), Path(incoming), Path(receipt_root)
    while not control_path.exists():
        if not follow:
            return {'status':'WAITING_FOR_TRANSFER'}
        time.sleep(10)
    control = read_json(control_path)
    if control['task_id'] != TASK_ID or control['status'] != 'TRANSFER_FINISHED':
        raise ValueError('unexpected transfer completion')
    entries = control['deliveries']
    keys = [(x['date'],x['symbol']) for x in entries + control['exceptions']]
    expected = validate_plan(control['plan'])
    if len(keys) != control['task_count'] or len(keys) != len(set(keys)) or sorted(keys) != expected:
        raise ValueError('transfer task coverage mismatch')
    receipt_root.mkdir(parents=True, exist_ok=True)
    with SingleWriterGuard(receipt_root/'batch.lock'):
        state_path = receipt_root/(TASK_ID+'.json')
        state = read_json(state_path) if state_path.exists() else {'task_id':TASK_ID,'verified':{},'failed':{}}
        control_sha = sha256_file(control_path)
        if state.get('control_sha256',control_sha) != control_sha:
            raise ValueError('transfer completion changed during resume')
        if state.get('verified') and state.get('amount_contract') != 'lossless_amount_v2':
            raise ValueError('legacy verified backfill needs amount audit/repair before resume; keep receipts')
        validate_amount_repair(state, control_sha)
        state['amount_contract'] = 'lossless_amount_v2'
        state['control_sha256'] = control_sha
        # Preserve sender acquisition order. Date watermarks reject stale arrivals.
        for item in entries:
            run_id = item['run_id']
            if Path(run_id).name != run_id or '/' in run_id or '\\' in run_id:
                raise ValueError('unsafe run id')
            delivery = incoming/run_id
            if sha256_file(delivery/'manifest.json') != item['manifest_sha256']:
                raise ValueError('received manifest differs from completion')
            if run_id in state['verified']:
                saved = state['verified'][run_id]
                if sha256_file(Path(saved['receipt_path'])) != saved['receipt_sha256']:
                    raise ValueError('verified receipt changed')
                continue
            try:
                while True:
                    result = importer(delivery,BackfillScope(item['date'],(item['symbol'],)),environ,
                                      execute=True,receipt_root=receipt_root,cleanup_intermediates=True)
                    if result['status'] != 'WAITING_FOR_DAILY':
                        break
                    state.update(status='WAITING_FOR_DAILY',current_run=run_id)
                    atomic_json(state_path,state)
                    if not follow:
                        return state
                    time.sleep(10)
                if result['status'] != 'BACKFILL_VERIFIED':
                    raise ValueError('batch did not verify')
                state['verified'][run_id] = {k:result[k] for k in ('receipt_path','receipt_sha256')}
                state['failed'].pop(run_id,None)
            except Exception as exc:
                # Stop here: recovery journals/watermarks must not be bypassed.
                message = str(exc)
                password = environ.get('CLICKHOUSE_PASSWORD')
                if password:
                    message = message.replace(password,'[REDACTED]')
                state['failed'][run_id] = message
                state.update(status='IMPORT_REQUIRES_REVIEW',current_run=run_id)
                atomic_json(state_path,state)
                return state
            state.update(status='IMPORTING',current_run=run_id)
            atomic_json(state_path,state)
            print(json.dumps({'stage':'IMPORT','done':len(state['verified']),'total':len(entries)}),flush=True)
        exceptions = control['exceptions']
        pending = [x for x in exceptions if x['status'] != 'CONFIRMED_SUSPENSION']
        state.update(status='FINISHED_WITH_REVIEW' if pending else 'BACKFILL_COMPLETE',
                     exceptions=exceptions,review_count=len(pending),task_count=control['task_count'])
        atomic_json(state_path,state)
        return state


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode',choices=['send','import'])
    parser.add_argument('--state-root',type=Path)
    parser.add_argument('--output-root',type=Path)
    parser.add_argument('--control',type=Path)
    parser.add_argument('--incoming',type=Path)
    parser.add_argument('--receipts',type=Path)
    parser.add_argument('--follow',action='store_true')
    args = parser.parse_args(argv)
    try:
        if args.mode == 'send':
            result = send_all(args.state_root,args.output_root,os.environ,follow=args.follow)
        else:
            result = import_all(args.control,args.incoming,args.receipts,os.environ,follow=args.follow)
        summary = {k:result[k] for k in ('status','task_id','task_count','review_count','task','collector_status') if k in result}
        if 'verified' in result:
            summary.update(verified_count=len(result['verified']),failed_count=len(result['failed']),
                           report_path=str(args.receipts/(TASK_ID+'.json')))
        if 'deliveries' in result:
            summary.update(sent_count=len(result['deliveries']),exception_count=len(result['exceptions']),
                           report_path=str(args.output_root/'send_status.json'))
        print(json.dumps(summary,ensure_ascii=False,default=str),flush=True)
        return 1 if result['status']=='IMPORT_REQUIRES_REVIEW' else 0
    except Exception as exc:
        message = str(exc)
        password = os.environ.get('CLICKHOUSE_PASSWORD') or os.environ.get('QMT_SFTP_PASSWORD')
        if password:
            message = message.replace(password,'[REDACTED]')
        print(json.dumps({'status':'REQUIRES_REVIEW','error':message}),flush=True)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
