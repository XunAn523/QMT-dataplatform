"""Publish only the reviewed five-minute-period missing keys, preserving old rows.

Frozen RowBinary files serve as the staging payload; no auxiliary SQL tables,
metadata changes, replacements, deletes or local aggregation are needed.
"""
import argparse
from contextlib import ExitStack, contextmanager
import datetime as dt
import os
from pathlib import Path
import sys
import tempfile
from zoneinfo import ZoneInfo

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'historical/hikyuu/migration'))
import prepare_hikyuu_tdx_all_period_gaps as source
import hikyuu_minute_gap_release as release
from hikyuu_daily_incremental import (CONTROL, FIELDS, client_verify, durable_json,
    enabled_periods, load_registry, schema_snapshot, send_rowbinary, sha256_file)
from hikyuu_daily_recovery import assert_no_unresolved_writes
from publish_hikyuu_daily_incremental import insert_or_reuse, pending_mutations
from publish_hikyuu_fund_history import client_check


def fixed_candidates():
    directory = release.SOURCE
    if sha256_file(directory/'plan.json')!=release.SOURCE_SHA or sha256_file(directory/'details.json')!=release.DETAILS_SHA:
        raise ValueError('Expected the reviewed full_depth_v1 source evidence')
    plan,report = release.read(directory/'plan.json'),release.read(directory/'report.json')
    if (report.get('status')!=source.SUCCESS or report.get('source_errors')!=0
            or report.get('missing_rows')!=273323 or report.get('plan_sha256')!=release.SOURCE_SHA):
        raise ValueError('Source collection is incomplete or changed')
    scope = {(v['market'],v['code']):v for v in plan['scope']}
    totals = dict.fromkeys(release.TABLES,0)
    batches,seen = [],set()
    for entry in release.read(directory/'details.json'):
        name,market,code = entry['period'],entry['market'],entry['code']
        if name not in release.TABLES:
            continue
        key = name,market,code
        if key in seen or entry['path']!=name+'/'+market+code:
            raise ValueError('Duplicate or unsafe source detail')
        seen.add(key)
        path = directory/entry['path']
        if (sha256_file(path/'source.json')!=entry['source_sha256']
                or sha256_file(path/'comparison.json')!=entry['comparison_sha256']):
            raise ValueError('Source detail changed')
        comparison,receipt = release.read(path/'comparison.json'),release.read(path/'source.json')
        if comparison['timestamp_review_rows'] or receipt['issues'].get('UNENCODABLE_SOURCE',0):
            raise ValueError('Minute source has an unreviewed encoding issue')
        if not comparison['missing']:
            continue
        identity = scope[(market,code)]
        batch = dict(period=name,market=market,code=code,kind=identity['kind'],valid=identity['valid'],
            rows=comparison['missing'],file=entry['path']+'/missing.rowbinary',
            sha256=comparison['files']['missing.rowbinary']['sha256'])
        candidates = release.decode(release.payload_path(batch),batch)
        if len(candidates)!=batch['rows']:
            raise ValueError('Minute candidate count differs')
        if sha256_file(path/'source.rowbinary')!=receipt['files']['source.rowbinary']['sha256']:
            raise ValueError('Captured native source changed')
        native = source.source_values(path,name,identity,receipt)
        if any(native.get(epoch)!=value for epoch,value in candidates.items()):
            raise ValueError('Candidate is not the unchanged native TDX payload')
        batch['source_bounds'] = [min(native),max(native)]
        batch['comparison'] = comparison
        batches.append(batch)
        totals[name] += batch['rows']
    if totals!=release.COUNTS:
        raise ValueError('Reviewed minute candidate totals differ')
    return plan,sorted(batches,key=lambda b:(b['period'],b['market'],b['code']))


def watermarks(db):
    return db.rows('SELECT market,lastDate FROM hku_base.market ORDER BY market')


def prepare(db):
    pinned,batches = fixed_candidates()
    registry = enabled_periods(load_registry())
    if schema_snapshot(db,registry)!=pinned['schema']:
        raise ValueError('Formal schema or UUID changed since full-depth capture')
    periods = [v for v in registry if v['name'] in release.TABLES]
    if {v['name']:v['target_table'] for v in periods}!=release.TABLES:
        raise ValueError('Unexpected direct minute registry')
    pending_mutations(db,periods)
    schema = schema_snapshot(db,periods)
    path = release.ROOT/'plan.json'
    if path.exists():
        plan = release.read(path)
        expected = {(b['period'],b['market'],b['code']):(b['rows'],b['sha256']) for b in batches}
        actual = {(b['period'],b['market'],b['code']):(b['rows'],b['sha256']) for b in plan['batches']}
        if (schema!=plan['schema'] or expected!=actual or len(plan['batches'])!=len(batches)
                or plan['source_plan_sha256']!=release.SOURCE_SHA
                or plan['release_module_sha256']!=sha256_file(Path(release.__file__))
                or plan['publisher_sha256']!=sha256_file(Path(__file__))):
            raise ValueError('Immutable minute publication plan differs')
        return plan
    if (release.ROOT/'attempt.json').exists():
        raise ValueError('Publication journal exists without plan')
    through = pinned['snapshot']['through']
    for batch in batches:
        comparison = batch.pop('comparison')
        rows = release.live_rows(db,batch,through)
        candidates = release.decode(release.payload_path(batch),batch)
        if any(row[0] in candidates for row in rows):
            raise ValueError('A candidate key appeared since capture; review before creating plan')
        # Recheck the capture-window old fingerprint, then protect the entire
        # older history for this affected identity as well.
        lo,hi = batch['source_bounds']
        proof = release.fingerprint(batch,[r for r in rows if lo<=r[0]<=hi])
        if proof!=dict(rows=comparison['live_rows'],sha256=comparison['live_before_sha256']):
            raise ValueError('Existing values changed since the source comparison')
        batch['protected'] = release.fingerprint(batch,rows)
    plan = dict(source_plan_sha256=release.SOURCE_SHA,details_sha256=release.DETAILS_SHA,
        through=through,periods=periods,schema=schema,batches=batches,counts=release.COUNTS,
        publisher_sha256=sha256_file(Path(__file__)),watermarks=watermarks(db))
    plan['release_module_sha256'] = sha256_file(Path(release.__file__))
    durable_json(path,plan)
    return plan


def samples(plan):
    cases,expected,seen = [],{},set()
    for batch in plan['batches']:
        group = batch['period'],batch['market'],batch['kind']
        if group in seen or batch['valid']!=1:
            continue
        seen.add(group)
        values = release.decode(release.payload_path(batch),batch)
        value = values[min(values)]
        moment = dt.datetime.fromtimestamp(value[0],ZoneInfo('Asia/Shanghai'))
        end = moment+dt.timedelta(minutes=1)
        table = release.TABLES[batch['period']]
        cases.append(dict(table=table,market=batch['market'],code=batch['code'],
            start=int(moment.strftime('%Y%m%d%H%M')),end=int(end.strftime('%Y%m%d%H%M'))))
        expected.setdefault(table,[]).append(dict(zip(FIELDS,(batch['market'],batch['code'],*value))))
    if {c['table'] for c in cases}!=set(release.TABLES.values()):
        raise ValueError('Minute client cases do not cover all five periods')
    return cases,expected


def publish(db,plan,output):
    before = watermarks(db)
    plan_sha = sha256_file(release.ROOT/'plan.json')
    attempt_path = release.ROOT/'attempt.json'
    if attempt_path.exists() and release.read(attempt_path).get('plan_sha256')!=plan_sha:
        raise ValueError('Minute append journal belongs to another plan')
    pre = output/'client-preflight'
    pre.mkdir(mode=0o755)
    client_verify(db,db.auth,pre,plan['periods'],plan['through'])
    # Reconcile ALL batches before the first send, not only the next batch.
    for batch in plan['batches']:
        state = release.reconcile(db,batch,plan['through'])
        marker = release.ROOT/'attempts'/(batch['period']+'-'+batch['market']+batch['code']+'.json')
        if state=='EMPTY' and marker.exists():
            raise ValueError('Earlier minute send is uncertain; no new batches may be sent')
    durable_json(attempt_path,dict(status='PUBLISHING',plan_sha256=plan_sha))
    inserted = reused = 0
    for name in release.TABLES:
        for batch in (b for b in plan['batches'] if b['period']==name):
            marker = release.ROOT/'attempts'/(name+'-'+batch['market']+batch['code']+'.json')
            marker.parent.mkdir(exist_ok=True)
            state = release.reconcile(db,batch,plan['through'])
            action = insert_or_reuse(marker,state,batch['sha256'],
                lambda query_id,b=batch:send_rowbinary(db,release.TABLES[b['period']],release.payload_path(b),query_id))
            inserted += action=='INSERTED'
            reused += action=='REUSED'
            if release.reconcile(db,batch,plan['through'])!='EXACT':
                raise ValueError('Minute append exact readback failed')
        print(source.json.dumps(dict(period=name,status='EXACT')),flush=True)
    cases,expected = samples(plan)
    client_rows = client_check(db,output,cases,expected)
    for batch in plan['batches']:
        if release.reconcile(db,batch,plan['through'])!='EXACT':
            raise ValueError('Final minute append verification failed')
    if schema_snapshot(db,plan['periods'])!=plan['schema'] or watermarks(db)!=before:
        raise ValueError('Schema/UUID or market watermark changed during append')
    result = dict(status=release.SUCCESS,production_writes=bool(inserted),database_writes_this_run=bool(inserted),
        plan_sha256=plan_sha,counts=release.COUNTS,appended_rows=sum(release.COUNTS.values()),
        captured_through=plan['through'],held_timestamp_rows=1497,client_sample_rows=client_rows,
        existing_values_preserved=True,market_watermark_unchanged=True,schema_uuids_unchanged=True,
        inserted_batches=inserted,reused_batches=reused,report_directory=str(output))
    durable_json(release.ROOT/'publish.json',result)
    release.load_release()
    durable_json(attempt_path,dict(status='COMPLETE',plan_sha256=plan_sha))
    return result


@contextmanager
def locks():
    import fcntl
    paths = [Path('/run/lock/data-platform/hikyuu-daily-incremental.lock'),CONTROL/'runner.lock',
             CONTROL/'writer.lock',release.ROOT/'writer.lock',release.SOURCE/'lock']
    with ExitStack() as stack:
        for path in paths:
            path.parent.mkdir(parents=True,exist_ok=True)
            fcntl.flock(stack.enter_context(path.open('a')),fcntl.LOCK_EX|fcntl.LOCK_NB)
        assert_no_unresolved_writes(CONTROL,minute_gaps=True)
        yield


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute',action='store_true')
    args = parser.parse_args()
    release.ROOT.mkdir(parents=True,exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_',dir=release.ROOT))
    os.chmod(output,0o755)
    try:
        with locks():
            db = source.MinuteDB(source.load_auth())
            print('{"phase":"RECHECKING_PINNED_SOURCE_AND_EXISTING_VALUES"}',flush=True)
            plan = prepare(db)
            result = publish(db,plan,output) if args.execute else dict(
                status='HIKYUU_MINUTE_GAP_PREFLIGHT_VERIFIED_NO_WRITES',production_writes=False,
                counts=release.COUNTS,plan_sha256=sha256_file(release.ROOT/'plan.json'))
        code=0
    except Exception as exc:
        result = dict(status='HIKYUU_MINUTE_GAP_APPEND_STOPPED_REQUIRES_REVIEW',
            production_writes=None if (release.ROOT/'attempt.json').exists() else False,
            error_type=type(exc).__name__,error=str(exc)[:700],report_directory=str(output))
        code=1
    durable_json(output/'report.json',result)
    print(source.json.dumps(result,ensure_ascii=False,separators=(',',':')),flush=True)
    return code


if __name__=='__main__':
    raise SystemExit(main())
