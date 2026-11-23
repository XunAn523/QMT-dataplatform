"""Append the reviewed five native history stages and align DAY visibility.

No replacement/deletion/schema changes. Every original row must retain its
exact accepted fingerprint; uncertain INSERTs are never blindly resent.
"""
from contextlib import ExitStack, contextmanager
import datetime as dt
import gzip
import json
import os
from pathlib import Path
import tempfile
import subprocess
import uuid
from zoneinfo import ZoneInfo

import prepare_hikyuu_tdx_extended_stage as stage
from hikyuu_daily_incremental import durable_json, encode_rowbinary, FIELDS, sha256_file
import hikyuu_extended_history as release
from publish_hikyuu_fund_history import client_check, execute
from hikyuu_daily_recovery import assert_no_unresolved_writes

BUILD = stage.CONTROL/'run_e9xjouse'


def payloads(path,name,policy='ZONEINFO'):
    return release.candidate_payloads(path,name,policy)


def digest_rows(identity,rows,name):
    digest = stage.DigestSink()
    for row in sorted(rows):
        digest.write(encode_rowbinary(dict(zip(FIELDS,(*identity,*row))),name))
    return digest.proof()


def reconcile(db,directory,source,batch,policy='ZONEINFO'):
    name = batch['period']
    added = payloads(directory/batch['file'],name,policy)
    current = stage.additions.read_live(db,dict(name=name,target_table=stage.TARGETS[name]),batch['market'],
        [row['code'] for row in batch['identities']],source['captured_through'])
    if len(current)!=len({row['code'] for row in current}) or set(row['code'] for row in current)-{
            row['code'] for row in batch['identities']}:
        raise ValueError('Unexpected formal identities during reconciliation')
    current = {row['code']:row['payloads'] for row in current}
    after = stage.DigestSink()
    present = 0
    for proof in batch['identities']:
        key = proof['market'],proof['code']
        candidates = added.get(key,{})
        existing = []
        observed = set()
        for value in current.get(key[1],[]):
            value = tuple(int(item) for item in value)
            if value[0] in candidates:
                if value != candidates[value[0]] or value[0] in observed:
                    raise ValueError('An extended key is conflicting or duplicated')
                observed.add(value[0])
            else:
                existing.append(value)
        fingerprint = digest_rows(key,existing,name)
        if len(existing)!=proof['live_rows'] or fingerprint['sha256']!=proof['live_before_sha256']:
            raise ValueError('Existing formal payload changed: '+name+' '+''.join(key))
        present += len(observed)
        for value in sorted(existing+list(candidates.values())):
            after.write(encode_rowbinary(dict(zip(FIELDS,(*key,*value))),name))
    wanted = sum(len(rows) for rows in added.values())
    if present not in (0,wanted):
        raise ValueError('A prior extended INSERT is partial; never resend')
    return ('EXACT' if present==wanted else 'EMPTY'),after.proof()


def metadata(db,source,proposals):
    rows = db.rows('SELECT market,code,name,type,valid,startDate,endDate FROM hku_base.stock ORDER BY market,code')
    actual = {(row['market'],row['code']):row for row in rows}
    before = {(row['market'],row['code']):row for row in source['metadata_before']}
    after = dict(before)
    for row in proposals:
        after[(row['market'],row['code'])] = row['proposed']
    if len(actual)!=len(rows) or any(actual.get(key) not in (value,after[key]) for key,value in before.items()):
        raise ValueError('Security metadata has an unreviewed change')
    return actual,before,after


def metadata_sql(changes):
    if not changes or len(changes)>128:
        raise ValueError('Invalid DAY metadata update batch')
    cases,keys = [],[]
    for change in changes:
        old,new = change['before'],change['proposed']
        market,code = old['market'],old['code']
        if (market not in stage.additions.MARKETS or not stage.additions.re.fullmatch('[0-9]{6}',code)
                or old['valid']!=1 or new != dict(old,startDate=new['startDate'])
                or type(new['startDate']) is not int or new['startDate']>=old['startDate']):
            raise ValueError('Metadata update may only move a reviewed active DAY start earlier')
        dt.datetime.strptime(str(new['startDate']),'%Y%m%d')
        cases += ["market='"+market+"' AND code='"+code+"'",'toInt32('+str(new['startDate'])+')']
        keys.append("('"+market+"','"+code+"',"+str(old['startDate'])+')')
    return ('ALTER TABLE hku_base.stock UPDATE startDate=multiIf('+','.join(cases)+',startDate) '
            'WHERE valid=1 AND (market,code,startDate) IN ('+','.join(keys)+') SETTINGS mutations_sync=2')


def fixed_stage(db):
    report = release.read(BUILD/'report.json')
    if (report.get('status')!=stage.SUCCESS or report.get('plan_sha256')!=stage.PLAN_SHA256
            or report.get('builder_sha256')!=sha256_file(Path(stage.__file__))
            or report.get('preflight_sha256')!=sha256_file(BUILD/'preflight.json')
            or report.get('formal_kline_writes') is not False or report.get('metadata_writes') is not False):
        raise ValueError('Expected the accepted five-stage build receipt')
    preflight = release.read(BUILD/'preflight.json')
    directory,source,receipt,proposals,sources = stage.pinned_inputs(preflight['review_directory'])
    journal = release.read(stage.CONTROL/'build-attempt.json')
    if (journal.get('status')!=stage.SUCCESS or journal.get('plan_sha256')!=stage.PLAN_SHA256
            or report['stage_uuids']!=stage.stage_metadata(db)
            or any(journal['tables'].get(table,{}).get('uuid')!=value for table,value in report['stage_uuids'].items())):
        raise ValueError('Extended stage ownership or UUID changed')
    for name in stage.TARGETS:
        stage.stage_columns(db,name)
        for market in stage.additions.MARKETS:
            if stage.rowbinary_query(db,stage.stage_query(name,market=market),max_rows=50000000) != preflight['market_proofs'][name][market]:
                raise ValueError('Accepted stage payload changed')
    return directory,source,proposals,report['stage_uuids']


def schema_and_pending(db,source):
    registry = [dict(name=name,target_table=table) for name,table in stage.TARGETS.items()]
    if stage.additions.schema_snapshot(db,registry)!=source['schema']:
        raise ValueError('Formal schema or UUID changed')
    key = db.rows("SELECT sum(is_in_partition_key+is_in_sorting_key+is_in_primary_key) AS uses "
        "FROM system.columns WHERE database='hku_base' AND table='stock' AND name='startDate'")
    if len(key)!=1 or int(key[0]['uses'])!=0:
        raise ValueError('DAY startDate is part of a table key')
    pending = db.rows("SELECT database,table,mutation_id FROM system.mutations WHERE NOT is_done AND "
        "((database='hku_base' AND table='stock') OR (database='hku_data' AND table IN ("
        +','.join("'"+table+"'" for table in stage.TARGETS.values())+')))')
    if pending:
        raise ValueError('An affected table still has pending mutations')


def prepare(db,directory,source,proposals,uuids,policy):
    path = stage.CONTROL/'publication-plan.json'
    preflight_path = stage.CONTROL/'publication-preflight.json'
    if path.exists():
        plan = release.read(path)
        proof = release.read(preflight_path)
        if (proof.get('publication_plan_sha256')!=sha256_file(path)
                or plan['source_plan_sha256']!=stage.PLAN_SHA256 or plan['publisher_sha256']!=sha256_file(Path(__file__))
                or plan['timestamp_policy']!=policy):
            raise ValueError('Immutable extended publication plan changed')
        return plan
    if (stage.CONTROL/'publish-attempt.json').exists():
        raise ValueError('Publication journal exists without its plan')
    kinds = {(row['market'],row['code']):row['kind'] for row in source['scope']}
    counts = {name:{kind:{market:0 for market in stage.additions.MARKETS}
                   for kind in ('EQUITY','INDEX','FUND')} for name in stage.TARGETS}
    first,proofs,selected,day_first,held_keys = [],{},{},{},[]
    held = 0
    for batch in source['batches']:
        data = payloads(directory/batch['file'],batch['period'],policy)
        selected[batch['file']] = sum(len(rows) for rows in data.values())
        held += batch['missing']-selected[batch['file']]
        if selected[batch['file']]!=batch['missing']:
            import numpy as np
            values = np.fromfile(directory/batch['file'],dtype=release.dtype(batch['period']))
            for value in values[~release.eligible(values,policy)]:
                held_keys.append(dict(period=batch['period'],market=bytes(value['market']).decode(),
                    code=bytes(value['code']).decode(),source_epoch=int(value['date']),
                    source_date=dt.datetime.fromtimestamp(int(value['date']),ZoneInfo('Asia/Shanghai')).date().isoformat(),
                    reason='DATE_CODEC_MISMATCH_WITH_INSTALLED_SDK_NO_SOURCE_REWRITE'))
        state,proof = reconcile(db,directory,source,batch,policy)
        if selected[batch['file']] and state!='EMPTY':
            raise ValueError('Extended keys already exist outside this publication journal')
        proofs[batch['file']] = proof
        for key,rows in data.items():
            counts[batch['period']][kinds[key]][key[0]] += len(rows)
            if batch['period']=='DAY' and rows:
                first.append(min(rows))
                day_first[key] = dt.datetime.fromtimestamp(min(rows),ZoneInfo('Asia/Shanghai')).date().isoformat()
    with gzip.open(directory/'comparisons.jsonl.gz','rt',encoding='utf-8') as stream:
        for line in stream:
            row = json.loads(line)
            key = row['market'],row['code']
            if row['period']=='DAY' and row['live_first']:
                day_first[key] = min(day_first.get(key,row['live_first']),row['live_first'])
    adjusted = []
    for proposal in proposals:
        key = proposal['market'],proposal['code']
        if key in day_first:
            start = int(day_first[key].replace('-',''))
            if start<proposal['before']['startDate']:
                adjusted.append(dict(proposal,proposed=dict(proposal['before'],startDate=start)))
    proposals = adjusted
    if len(held_keys)!=held:
        raise ValueError('Held timestamp evidence count differs')
    held_path = stage.CONTROL/'held-timestamps.jsonl.gz'
    with gzip.open(held_path,'wt',encoding='utf-8') as stream:
        for row in held_keys:
            stream.write(json.dumps(row,separators=(',',':'))+'\n')
    actual,before,after = metadata(db,source,proposals)
    if any(actual[key]!=value for key,value in before.items()):
        raise ValueError('DAY metadata changed before this publication')
    plan = dict(source_plan_sha256=stage.PLAN_SHA256,publisher_sha256=sha256_file(Path(__file__)),
        captured_through=source['captured_through'],stage_uuids=uuids,counts=counts,after_proofs=proofs,
        timestamp_policy=policy,selected_counts=selected,held_timestamp_rows=held,
        held_timestamps_sha256=sha256_file(held_path),
        metadata_proposals=proposals,other_metadata=[row for key,row in sorted(actual.items()) if key not in before],
        watermark=db.rows('SELECT market,lastDate FROM hku_base.market ORDER BY market'),
        first_day=dt.datetime.fromtimestamp(min(first),ZoneInfo('Asia/Shanghai')).date().isoformat())
    durable_json(path,plan)
    durable_json(preflight_path,dict(status='EXTENDED_PUBLICATION_PLAN_PINNED_NO_WRITES',
        publication_plan_sha256=sha256_file(path),source_plan_sha256=stage.PLAN_SHA256))
    return plan


def append_sql(batch,policy='ZONEINFO'):
    name = batch['period']
    if batch['target_table']!=stage.TARGETS.get(name):
        raise ValueError('Unsafe formal history append table')
    query = stage.stage_query(name,batch=batch)
    if policy=='HIKYUU_SDK_FIXED_UTC8_HOLD_DST':
        query = query.replace(' ORDER BY', ' WHERE modulo(toUInt64(date)+28800,86400)=0 ORDER BY')
    elif policy!='ZONEINFO':
        raise ValueError('Unsafe timestamp selection policy')
    return 'INSERT INTO hku_data.'+stage.TARGETS[name]+' ('+','.join(FIELDS)+') '+query


def verify_sql_selection(db,source,plan):
    for name,table in stage.STAGES.items():
        predicate=' WHERE modulo(toUInt64(date)+28800,86400)=0' if plan['timestamp_policy']=='HIKYUU_SDK_FIXED_UTC8_HOLD_DST' else ''
        rows=db.rows('SELECT count() AS rows FROM hku_data.'+table+predicate,max_rows_to_read=50000000)
        expected=sum(plan['selected_counts'][batch['file']] for batch in source['batches'] if batch['period']==name)
        if len(rows)!=1 or int(rows[0]['rows'])!=expected:
            raise ValueError('Server timestamp selection differs from the exact original-byte plan')


def samples(directory,source,policy):
    cases,expected,seen = [],{},set()
    kinds = {(row['market'],row['code']):row for row in source['scope']}
    for batch in source['batches']:
        name = batch['period']
        for key,rows in payloads(directory/batch['file'],name,policy).items():
            identity = kinds[key]
            group = name,key[0],identity['kind']
            if not rows or group in seen or identity['valid']!=1:
                continue
            seen.add(group)
            value = rows[min(rows)]
            moment = dt.datetime.fromtimestamp(value[0],ZoneInfo('Asia/Shanghai'))
            end = moment+dt.timedelta(days=1)
            table = stage.TARGETS[name]
            cases.append(dict(table=table,market=key[0],code=key[1],start=int(moment.strftime('%Y%m%d%H%M')),
                              end=int(end.strftime('%Y%m%d%H%M'))))
            expected.setdefault(table,[]).append(dict(zip(FIELDS,(*key,*value))))
    if set(row['table'] for row in cases)!=set(stage.TARGETS.values()):
        raise ValueError('Missing old-history client cases')
    return cases,expected


def client_timestamp_policy(output):
    from hikyuu_daily_incremental import CLIENT_USER
    from test_qmt_isolated import PYTHON
    stamps = (199012190000,199106030000,199109160000,202610210000)
    worker = ('import json; import hikyuu as h; print("HKU_DATE_CODEC "+json.dumps('
        '{str(s):int(h.Datetime(s).timestamp_utc())//1000000 for s in '+repr(stamps)+'}))')
    result = subprocess.run(['sudo','-n','-H','-u',CLIENT_USER,'--',str(PYTHON),'-c',worker],
                            capture_output=True,text=True,timeout=120)
    (output/'datetime-codec.log').write_text(result.stdout+result.stderr,encoding='utf-8')
    markers = [line[len('HKU_DATE_CODEC '):] for line in result.stdout.splitlines() if line.startswith('HKU_DATE_CODEC ')]
    if result.returncode or len(markers)!=1:
        raise ValueError('Installed Hikyuu timestamp codec probe failed before formal writes')
    actual = json.loads(markers[0])
    wall = [dt.datetime.strptime(str(stamp),'%Y%m%d%H%M') for stamp in stamps]
    historical = {str(stamp):int(moment.replace(tzinfo=ZoneInfo('Asia/Shanghai')).timestamp()) for stamp,moment in zip(stamps,wall)}
    fixed = {str(stamp):int(moment.replace(tzinfo=dt.timezone(dt.timedelta(hours=8))).timestamp()) for stamp,moment in zip(stamps,wall)}
    if actual==historical:
        return 'ZONEINFO'
    if actual==fixed:
        return 'HIKYUU_SDK_FIXED_UTC8_HOLD_DST'
    raise ValueError('Unrecognized installed Hikyuu historical date codec; no formal writes attempted')


def publish(db,output):
    print('{"phase":"VERIFYING_STAGE_SOURCE_AND_RUNTIME"}',flush=True)
    directory,source,proposals,uuids = fixed_stage(db)
    schema_and_pending(db,source)
    policy = client_timestamp_policy(output)
    plan = prepare(db,directory,source,proposals,uuids,policy)
    verify_sql_selection(db,source,plan)
    proposals = plan['metadata_proposals']
    plan_sha = sha256_file(stage.CONTROL/'publication-plan.json')
    attempt_path = stage.CONTROL/'publish-attempt.json'
    attempt = release.read(attempt_path) if attempt_path.exists() else dict(plan_sha256=plan_sha,batches={},metadata={})
    if attempt.get('plan_sha256')!=plan_sha:
        raise ValueError('Extended publication journal belongs to another plan')
    # Test the same licensed SDK process before making formal writes.
    runtime = output/'client-preflight'
    runtime.mkdir(mode=0o755)
    from hikyuu_daily_incremental import client_verify, enabled_periods, load_registry
    client_verify(db,db.auth,runtime,enabled_periods(load_registry()),source['captured_through'])
    print('{"phase":"RECONCILING_TARGETS_BEFORE_APPEND"}',flush=True)
    # Reconcile all batches before resuming any previous operation.
    states = {}
    for batch in source['batches']:
        state,proof = reconcile(db,directory,source,batch,policy)
        if proof!=plan['after_proofs'][batch['file']]:
            raise ValueError('Expected post-append fingerprint changed')
        if plan['selected_counts'][batch['file']] and state=='EMPTY' and batch['file'] in attempt['batches']:
            raise ValueError('Prior extended INSERT is uncertain and empty; never resend')
        states[batch['file']] = state
    inserted=reused=metadata_writes=0
    for name in stage.TARGETS:
        if stage.stage_metadata(db)!=uuids:
            raise ValueError('Owned stage identity changed before append')
        for batch in (row for row in source['batches'] if row['period']==name):
            marker = batch['file']
            if states[marker]=='EMPTY':
                query_id = 'hikyuu-extended-publish-'+uuid.uuid4().hex
                attempt['batches'][marker] = dict(query_id=query_id,state='MAYBE')
                durable_json(attempt_path,attempt)
                execute(db,append_sql(batch,policy),query_id)
                inserted += 1
            else:
                reused += 1
            state,proof = reconcile(db,directory,source,batch,policy)
            if state!='EXACT' or proof!=plan['after_proofs'][marker]:
                raise ValueError('Extended formal batch failed exact readback')
            attempt['batches'][marker] = dict(attempt['batches'].get(marker,{}),state='EXACT')
            durable_json(attempt_path,attempt)
        print(json.dumps(dict(period=name,live_status='EXACT'),separators=(',',':')),flush=True)
    for offset in range(0,len(proposals),128):
        group = proposals[offset:offset+128]
        current,before,after = metadata(db,source,proposals)
        keys = [(row['market'],row['code']) for row in group]
        marker = str(offset)
        if not all(current[key]==after[key] for key in keys):
            if marker in attempt['metadata'] or any(current[key]!=before[key] for key in keys):
                raise ValueError('DAY metadata update is uncertain or partial')
            query_id = 'hikyuu-extended-start-'+uuid.uuid4().hex
            attempt['metadata'][marker] = dict(query_id=query_id,state='MAYBE')
            durable_json(attempt_path,attempt)
            execute(db,metadata_sql(group),query_id)
            metadata_writes += 1
        current,_,after = metadata(db,source,proposals)
        if any(current[key]!=after[key] for key in keys):
            raise ValueError('DAY visibility update readback differs')
        attempt['metadata'][marker] = dict(attempt['metadata'].get(marker,{}),state='EXACT')
        durable_json(attempt_path,attempt)
    cases,expected = samples(directory,source,policy)
    client_rows = client_check(db,output,cases,expected)
    for batch in source['batches']:
        state,proof = reconcile(db,directory,source,batch,policy)
        if state!='EXACT' or proof!=plan['after_proofs'][batch['file']]:
            raise ValueError('Final extended payload/protected original fingerprint differs')
    schema_and_pending(db,source)
    current,before,after = metadata(db,source,proposals)
    if any(current[key]!=after[key] for key in after):
        raise ValueError('Final DAY metadata differs')
    if [row for key,row in sorted(current.items()) if key not in before]!=plan['other_metadata']:
        raise ValueError('Unrelated metadata changed during publication')
    if db.rows('SELECT market,lastDate FROM hku_base.market ORDER BY market')!=plan['watermark']:
        raise ValueError('Historical append changed the market watermark')
    result = dict(status=release.SUCCESS,production_writes=True,source_plan_sha256=stage.PLAN_SHA256,
        publication_plan_sha256=plan_sha,captured_through=source['captured_through'],counts=plan['counts'],
        candidate_rows=21903777-plan['held_timestamp_rows'],held_timestamp_rows=plan['held_timestamp_rows'],
        source_candidate_rows=21903777,
        timestamp_policy=policy,metadata_updated=len(proposals),client_sample_rows=client_rows,
        existing_values_preserved=True,formal_schema_uuids_unchanged=True,market_watermark_unchanged=True,
        database_writes_this_run=bool(inserted+metadata_writes),
        inserted_batches=inserted,reused_batches=reused,report_directory=str(output))
    durable_json(stage.CONTROL/'publish.json',result)
    release.load_release()
    attempt['status']='PUBLISHED_PENDING_ACCEPTANCE'
    durable_json(attempt_path,attempt)
    return result


@contextmanager
def publication_locks():
    import fcntl
    stage.SYSTEMD_LOCK.parent.mkdir(parents=True,exist_ok=True)
    stage.DAILY_CONTROL.mkdir(parents=True,exist_ok=True)
    with ExitStack() as stack:
        for path in (stage.SYSTEMD_LOCK,stage.DAILY_CONTROL/'runner.lock',stage.DAILY_CONTROL/'writer.lock',
                     stage.CONTROL/'writer.lock'):
            lock = stack.enter_context(path.open('a'))
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        assert_no_unresolved_writes(stage.DAILY_CONTROL,extended_plan=stage.PLAN_SHA256)
        yield


def main():
    stage.CONTROL.mkdir(parents=True,exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='publish_run_',dir=stage.CONTROL))
    os.chmod(output,0o755)
    report = dict(status='HIKYUU_TDX_EXTENDED_PUBLICATION_STOPPED_REQUIRES_REVIEW',production_writes=False,
                  report_directory=str(output))
    code=0
    try:
        # Share the stage/daily locks, while permitting reconciliation of this exact publication.
        with publication_locks():
            report = publish(stage.additions.MinuteDB(stage.additions.load_auth()),output)
    except Exception as exc:
        report.update(production_writes=None if (stage.CONTROL/'publish-attempt.json').exists() else False,
                      error_type=type(exc).__name__,error=str(exc)[:900])
        code=1
    durable_json(output/'report.json',report)
    print(json.dumps({key:value for key,value in report.items() if key!='counts'},ensure_ascii=False,separators=(',',':')),flush=True)
    return code


if __name__=='__main__':
    raise SystemExit(main())
