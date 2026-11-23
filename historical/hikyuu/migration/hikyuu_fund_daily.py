"""Independent, journaled native-TDX fund progress inside the daily service."""
from contextlib import contextmanager
import datetime as dt
import json
import os
from pathlib import Path
import subprocess
import tempfile
import uuid
from zoneinfo import ZoneInfo

from hikyuu_daily_incremental import (
    CLIENT_USER, CLIENT_WORKER, CONTROL as DAILY_CONTROL, FIELDS, LONG_PERIODS,
    MODULE_SHA256, PYTHON, client_verify as client_preflight, connect_tdx, durable_json, enabled_periods,
    epoch_from_stamp, load_registry, rowbinary_query, schema_snapshot,
    send_rowbinary, sha256_bytes, sha256_file, strict_day, tdx_daily_dates, tdx_dates_ready)
from hikyuu_daily_recovery import DailyStageError
from hikyuu_fund_daily_source import baseline_edge, bounds, capture_period, units_for
from hikyuu_fund_release import HELD, MARKETS, PERIOD_TABLES, POLICY, load_fund_release, read, scope
from publish_hikyuu_direct_tdx_backfill import read_rows
from test_qmt_isolated import compare_client


CONTROL = DAILY_CONTROL / 'funds'
BASELINE = '2026-10-20'
SUCCESS = 'HIKYUU_FUND_DAILY_PUBLISHED_AND_EXACTLY_VERIFIED'
NO_NEW = 'HIKYUU_FUND_DAILY_NO_NEW_DATES_VERIFIED_NO_WRITES'
READY = 'HIKYUU_FUND_DAILY_PLAN_READY_NO_WRITES'


def digest(value):
    return sha256_bytes(json.dumps(value, ensure_ascii=False, sort_keys=True,
                                  allow_nan=False, separators=(',', ':')).encode())


def identities(release):
    return [(row['market'], row['code']) for row in release['plan']['identities']]


def periods():
    values = enabled_periods(load_registry())
    if {row['name']:row['target_table'] for row in values} != PERIOD_TABLES:
        raise ValueError('Fund native-period registry differs from its accepted baseline')
    return values


def artifact(directory, name):
    directory = Path(directory).resolve()
    path = (directory / name).resolve()
    if not path.is_relative_to(directory) or path == directory:
        raise ValueError('Fund daily artifact escaped its plan directory')
    return path


def load_plan(directory, release, full=False):
    directory = Path(directory).resolve()
    if directory.parent != (CONTROL/'plans').resolve() or not directory.name.startswith('run_'):
        raise ValueError('Fund plan is outside the dedicated daily evidence root')
    plan, proof = read(directory/'plan.json'), read(directory/'report.json')
    if (proof.get('status') != READY or proof.get('plan_sha256') != sha256_file(directory/'plan.json')
            or plan.get('source_policy') != POLICY or plan.get('local_kline_aggregation_allowed') is not False
            or plan.get('baseline_publication_sha256') != release['receipt']['publication_plan_sha256']
            or plan.get('identity_sha256') != digest(identities(release))
            or plan.get('official_module_sha256') != MODULE_SHA256
            or plan.get('report_directory') != str(directory)
            or not plan.get('accepted_dates')
            or plan['accepted_dates'] != sorted(set(plan['accepted_dates']))
            or plan.get('through') != plan['accepted_dates'][-1]
            or any(day <= BASELINE for day in plan['accepted_dates'])
            or {row['name']:row['target_table'] for row in plan['periods']} != PERIOD_TABLES
            or len(plan['periods']) != len(PERIOD_TABLES)):
        raise ValueError('Fund daily plan or baseline proof differs')
    for period in plan['periods']:
        seen = set()
        for item in period['files']:
            start, end = bounds(period['name'], item['start'])
            if (item['unit'] != start.isoformat() or item['start'] != start.isoformat()
                    or item['end'] != end.isoformat() or item['unit'] in seen
                    or start < baseline_edge(period['name'])
                    or end > dt.date.fromisoformat(plan['through'])+dt.timedelta(days=1)
                    or (period['name'] not in LONG_PERIODS and item['unit'] not in plan['accepted_dates'])
                    or item['bytes'] != item['rows']*(44 if period['name']=='DAY' else 46)
                    or set(item['rows_by_market']) != set(MARKETS)
                    or sum(item['rows_by_market'].values()) != item['rows']):
                raise ValueError('Invalid or overlapping native fund interval')
            seen.add(item['unit'])
            path = artifact(directory, item['file'])
            if full:
                if path.stat().st_size != item['bytes'] or sha256_file(path) != item['sha256']:
                    raise ValueError('Fund daily RowBinary source changed')
                verify_binary(path, period, item, identities(release))
        if period['name'] not in LONG_PERIODS and seen != set(plan['accepted_dates']):
            raise ValueError('Fund daily plan skipped an accepted trading date')
        if full:
            manifest = artifact(directory, period['source_manifest'])
            if sha256_file(manifest) != period['source_manifest_sha256']:
                raise ValueError('Fund daily raw manifest changed')
            for row in read(manifest)['receipts']:
                raw = artifact(directory, str(Path(period['source_manifest']).parent/row['raw_file']))
                if raw.stat().st_size != row['raw_bytes'] or sha256_file(raw) != row['raw_sha256']:
                    raise ValueError('Fund daily raw TDX reply changed')
    return plan, proof


def accepted(release, exclude=None):
    entries, dates, occupied = [], [], set()
    totals = {name:{market:0 for market in MARKETS} for name in PERIOD_TABLES}
    for path in sorted((CONTROL/'plans').glob('run_*/publish.json')):
        if exclude is not None and path.parent.resolve() == Path(exclude).resolve():
            continue
        report = read(path)
        plan, proof = load_plan(path.parent, release)
        expected_steps = sum(len(row['files']) for row in plan['periods'])
        if (report.get('status') != SUCCESS or report.get('plan_sha256') != proof['plan_sha256']
                or report.get('accepted_dates') != plan['accepted_dates']
                or report.get('through') != plan['through'] or report.get('completed_steps') != expected_steps
                or report.get('metadata_unchanged') is not True or report.get('market_watermark_unchanged') is not True
                or report.get('client_sample_rows', 0) <= 0):
            raise ValueError('Fund daily publication receipt differs')
        journal = read(path.parent/'publish-attempt.json')
        if journal.get('plan_sha256') != proof['plan_sha256'] or journal.get('status') != 'COMPLETE':
            raise ValueError('Fund daily publication journal is incomplete')
        expected_markers = {period['name']+'/'+item['unit'] for period in plan['periods'] for item in period['files']}
        if set(journal['batches']) != expected_markers or any(
                value.get('state') != 'EXACT' for value in journal['batches'].values()):
            raise ValueError('Fund daily step acceptance differs')
        for period in plan['periods']:
            for item in period['files']:
                key = period['name'], item['unit']
                if key in occupied:
                    raise ValueError('Overlapping accepted fund native periods')
                occupied.add(key)
                for market in MARKETS:
                    totals[period['name']][market] += item['rows_by_market'][market]
        dates.extend(plan['accepted_dates'])
        entries.append(dict(plan=plan, proof=proof, directory=path.parent, report=report))
    if len(dates) != len(set(dates)):
        raise ValueError('Overlapping accepted fund daily dates')
    ordered = sorted(entries, key=lambda entry:entry['plan']['accepted_dates'][0])
    previous = []
    earlier_units = set()
    for entry in ordered:
        if entry['plan'].get('previous_chain_sha256') != digest(previous):
            raise ValueError('Fund daily release chain has a missing or conflicting link')
        for period in entry['plan']['periods']:
            wanted = units_for(period['name'],entry['plan']['accepted_dates'],entry['plan']['through'],
                               {unit for name,unit in earlier_units if name==period['name']})
            if [{key:item[key] for key in ('unit','start','end')} for item in period['files']] != wanted:
                raise ValueError('Accepted fund native-period coverage is incomplete')
            earlier_units.update((period['name'],unit['unit']) for unit in wanted)
        previous.append(entry['proof']['plan_sha256'])
    return dict(entries=ordered, dates=sorted(dates), units=occupied, totals=totals,
                through=max(dates) if dates else BASELINE, chain_sha256=digest(previous))


def pending_dates(source_dates, progress, through):
    candidates = [day for day in source_dates if BASELINE < day <= through]
    published = [day for day in progress['dates'] if day<=through]
    if candidates != sorted(set(candidates)) or candidates[:len(published)] != published:
        raise ValueError('TDX trading dates and accepted fund progress differ')
    return candidates[len(published):]


def assert_clear(directory=None):
    for path in (CONTROL/'plans').glob('run_*/publish-attempt.json'):
        if directory is not None and path.parent.resolve() == Path(directory).resolve():
            continue
        value = read(path)
        if value.get('batches') and (value.get('status') != 'COMPLETE' or not (path.parent/'publish.json').is_file()):
            raise DailyStageError(dict(status='HIKYUU_DAILY_RUN_STOPPED_REQUIRES_REVIEW',
                production_writes=False, do_not_rerun=True, failed_stage='fund_unresolved_prior_write',
                error_type='ValueError', error='Earlier fund write needs its pinned plan reconciled',
                report_directory=str(path.parent)))


def metadata(db, release):
    rows = db.rows('SELECT market,code,type FROM hku_base.stock WHERE (market,code) IN '
                   +scope(identities(release))+' ORDER BY market,code')
    expected = [dict(market=row['market'],code=row['code'],type=row['classified_type'])
                for row in release['plan']['identities']]
    if rows != expected:
        raise ValueError('Accepted fund identities or types changed; review directory additions separately')
    return digest(rows)


def fund_schema(db,release):
    snapshot=schema_snapshot(db,periods())
    if snapshot != release['schema']:
        raise ValueError('Fund formal schema differs from its accepted historical baseline')
    return snapshot


def target_state(db, period, item, keys, *, accepted_audit=False):
    query = ('SELECT '+','.join(FIELDS)+' FROM hku_data.'+period['target_table']
             +' WHERE (market,code) IN '+scope(keys)+" AND date>=toDateTime('"+item['start']
             +" 00:00:00') AND date<toDateTime('"+item['end']+" 00:00:00') ORDER BY market,code,date")
    if accepted_audit:
        from hikyuu_extended_history import baseline_query
        result = baseline_query(db,query,period['name'],original=rowbinary_query)
    else:
        result = rowbinary_query(db, query)
    expected = {name:item[name] for name in ('bytes','sha256')}
    return 'EXACT' if result == expected else 'EMPTY' if result['bytes']==0 else 'CONFLICT'


def verify_binary(path, period, item, keys):
    import numpy as np
    fields = [('market','S2'),('code','S6')] if period['name']=='DAY' else [
        ('market_size','u1'),('market','S2'),('code_size','u1'),('code','S6')]
    dtype = np.dtype(fields+[(name,'<u4') for name in FIELDS[2:7]]
                     +[('amount','<u8'),('volume','<u8')])
    values = np.fromfile(path, dtype=dtype)
    if len(values) != item['rows'] or path.stat().st_size != len(values)*dtype.itemsize:
        raise ValueError('Fund daily binary record width/count differs')
    if period['name']!='DAY' and (np.any(values['market_size']!=2) or np.any(values['code_size']!=6)):
        raise ValueError('Fund daily String prefix differs')
    allowed = np.array([(market+code).encode() for market,code in keys],dtype='S8')
    symbols = np.char.add(values['market'],values['code'])
    lo, hi = [epoch_from_stamp(int(item[key].replace('-',''))*10000) for key in ('start','end')]
    if (np.any(~np.isin(symbols,allowed)) or np.any(values['date']<lo) or np.any(values['date']>=hi)
            or any(np.any(values[field]==0) for field in ('open','high','low','close'))):
        raise ValueError('Fund daily binary identity, window or numeric scope differs')
    if 'rows_by_market' in item and {market:int(np.count_nonzero(values['market']==market.encode()))
                                    for market in MARKETS} != item['rows_by_market']:
        raise ValueError('Fund daily binary market counts differ')
    if len(values)>1 and np.any((symbols[1:]<symbols[:-1]) | (
            (symbols[1:]==symbols[:-1]) & (values['date'][1:]<=values['date'][:-1]))):
        raise ValueError('Fund daily binary is unordered or duplicate')
    return values


def cross_period_coverage(captured, dates):
    daily = {(row['market'],row['code']):row for row in captured['DAY']['receipts']}
    for period in ('1MIN','5MIN','15MIN','30MIN','60MIN'):
        minute = {(row['market'],row['code']):row for row in captured[period]['receipts']}
        if set(minute) != set(daily):
            raise ValueError('Fund cross-period identity set differs')
        for key, source in daily.items():
            for day in dates:
                count = minute[key]['day_counts'].get(day,0)
                if (day in source['active_days'] and not count) or (count and not source['day_counts'].get(day,0)):
                    raise ValueError('Native fund DAY/minute coverage differs: '+period+' '+''.join(key)+' '+day)


def prepare(db, release, source_dates, through, emit=False):
    root = CONTROL/'plans'
    root.mkdir(parents=True,exist_ok=True)
    os.chmod(CONTROL,0o755)
    os.chmod(root,0o755)
    directory = Path(tempfile.mkdtemp(prefix='run_',dir=root)).resolve()
    os.chmod(directory,0o755)
    try:
        result,proof = prepare_in_directory(db,release,source_dates,through,directory,emit)
        if result is None:
            proof['report_directory']=str(directory)
            durable_json(directory/'report.json',proof)
        return result,proof
    except Exception as exc:
        report=dict(status='HIKYUU_DAILY_RUN_STOPPED_REQUIRES_REVIEW',production_writes=False,
                    do_not_rerun=False,failed_stage='fund_prepare',error_type=type(exc).__name__,
                    error=str(exc),report_directory=str(directory))
        durable_json(directory/'report.json',report)
        raise DailyStageError(report) from exc


def prepare_in_directory(db, release, source_dates, through, directory, emit=False):
    progress = accepted(release)
    dates = pending_dates(source_dates, progress, through)
    if not dates:
        return None, dict(status=NO_NEW, production_writes=False, source_policy=POLICY,
                          through=progress['through'], accepted_dates=[],
                          funds=len(identities(release)), held_identities=sorted(m+c for m,c in HELD))
    package = Path(PYTHON).parent.parent/'lib/python3.12/site-packages/hikyuu/data/pytdx_to_clickhouse.py'
    if sha256_file(package) != MODULE_SHA256:
        raise ValueError('Installed official fund encoder changed')
    registry = periods()
    if db.rows('SELECT timezone() AS timezone') != [{'timezone':'Asia/Shanghai'}]:
        raise ValueError('Fund database timezone differs from its accepted encoding')
    schema = fund_schema(db,release)
    if {row['name']:row['uuid'] for row in schema['tables']} != release['receipt']['live_uuids']:
        raise ValueError('Fund formal table UUID changed after history acceptance')
    before_metadata = metadata(db,release)
    api = connect_tdx()
    try:
        if not tdx_dates_ready(api,dates,registry):
            raise ValueError('Official TDX source is not yet complete for fund dates')
    finally:
        api.disconnect()
    result, captured = [], {}
    for period in registry:
        units = units_for(period['name'],dates,dates[-1],
                          {unit for name,unit in progress['units'] if name==period['name']})
        output = directory/'source'/period['name']
        data = (capture_period(period,units,identities(release),output) if units else
                dict(files=[],receipts=[],issues=[],requests=0,nonstandard_session_counts=0))
        output.mkdir(parents=True,exist_ok=True)
        durable_json(output/'manifest.json',data | {'files':data['files']})
        captured[period['name']] = data
        for item in data['files']:
            verify_binary(artifact(directory,item['file']),period,item,identities(release))
            state = target_state(db,period,item,identities(release))
            if state != 'EMPTY' and not (state=='EXACT' and item['bytes']==0):
                raise ValueError('Unaccepted fund interval already has formal rows: '+period['name']+' '+item['unit'])
        result.append(dict(name=period['name'],target_table=period['target_table'],tdx_category=period['tdx_category'],
                           files=data['files'],source_manifest=str((output/'manifest.json').relative_to(directory)),
                           source_manifest_sha256=sha256_file(output/'manifest.json'),
                           source_requests=data['requests'],source_issues=len(data['issues']),
                           nonstandard_session_counts=data['nonstandard_session_counts']))
        if emit and units:
            print(json.dumps(dict(fund_period=period['name'],status='SOURCE_PINNED'),separators=(',',':')),flush=True)
    cross_period_coverage(captured,dates)
    for item in captured['DAY']['files']:
        if not all(item['rows_by_market'].get(market,0)>0 for market in ('SH','SZ')):
            raise ValueError('Native fund DAY has no market coverage: '+item['unit'])
    plan = dict(schema_version=1,source_policy=POLICY,local_kline_aggregation_allowed=False,
                official_module_sha256=MODULE_SHA256,
                baseline_publication_sha256=release['receipt']['publication_plan_sha256'],
                identity_sha256=digest(identities(release)),previous_chain_sha256=progress['chain_sha256'],
                accepted_dates=dates,through=dates[-1],schema=schema,metadata_sha256=before_metadata,
                periods=result,report_directory=str(directory))
    durable_json(directory/'plan.json',plan)
    proof = dict(status=READY,production_writes=False,plan_sha256=sha256_file(directory/'plan.json'),
                 report_directory=str(directory))
    durable_json(directory/'report.json',proof)
    return directory,proof


def client_cases(plan,directory,release):
    cases,expected = [],{}
    kinds = {(row['market'],row['code']):row['classified_type'] for row in release['plan']['identities']}
    for period in plan['periods']:
        selected = {}
        for item in period['files']:
            rows = verify_binary(artifact(directory,item['file']),period,item,identities(release))
            for row in rows:
                key = row['market'].decode(),row['code'].decode()
                group = key[0],kinds[key]
                if group not in selected:
                    selected[group] = dict(zip(FIELDS,(*key,*(int(row[field]) for field in FIELDS[2:]))))
                if len(selected)==4:
                    break
        if not selected:
            continue
        expected[period['target_table']] = list(selected.values())
        for row in selected.values():
            moment = dt.datetime.fromtimestamp(row['date'],ZoneInfo('Asia/Shanghai'))
            end = moment + (dt.timedelta(days=1) if period['name']=='DAY' or period['name'] in LONG_PERIODS
                            else dt.timedelta(minutes=1))
            cases.append(dict(table=period['target_table'],market=row['market'],code=row['code'],
                              start=int(moment.strftime('%Y%m%d%H%M')),end=int(end.strftime('%Y%m%d%H%M'))))
    return cases,expected


def verify_client(db,directory,plan,release):
    cases,expected = client_cases(plan,directory,release)
    if not cases:
        raise ValueError('No nonempty native fund client sample')
    run = Path(tempfile.mkdtemp(prefix='client_run_',dir=directory))
    os.chmod(run,0o755)
    output = run/'values'
    output.mkdir(mode=0o700)
    import pwd
    account = pwd.getpwnam(CLIENT_USER)
    if account.pw_uid==0:
        raise ValueError('Licensed fund client must not run as root')
    os.chown(output,account.pw_uid,account.pw_gid)
    payload = dict(host=db.host,port=9000,user=db.auth['usr'],password=db.auth['pwd'],out=str(output),cases=cases)
    result = subprocess.run(['sudo','-n','-H','-u',CLIENT_USER,'--',str(PYTHON),'-c',CLIENT_WORKER],
                            input=json.dumps(payload),text=True,capture_output=True,timeout=900)
    log = result.stdout+result.stderr
    if db.auth['pwd']:
        log = log.replace(db.auth['pwd'],'[REDACTED]')
    (run/'client.log').write_text(log,encoding='utf-8')
    if result.returncode:
        raise ValueError('Fund client exact readback failed; see its redacted client log')
    values = read(output/'client-rows.json')
    compare_client(expected,values)
    return len(values)


@contextmanager
def writer_lock():
    CONTROL.mkdir(parents=True,exist_ok=True)
    with (DAILY_CONTROL/'writer.lock').open('a') as lock:
        if os.name=='posix':
            import fcntl
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        yield


def publish(db,directory,release):
    try:
        return publish_pinned(db,directory,release)
    except Exception as exc:
        report = dict(exc.report) if isinstance(exc,DailyStageError) else dict(
            status='HIKYUU_DAILY_RUN_STOPPED_REQUIRES_REVIEW',production_writes=False,
            do_not_rerun=False,failed_stage='fund_preflight',error_type=type(exc).__name__,
            error=str(exc),report_directory=str(directory))
        directory=Path(directory).resolve()
        if directory.parent==(CONTROL/'plans').resolve() and directory.is_dir():
            marker=directory/'publish-attempt.json'
            if marker.is_file() and read(marker).get('batches'):
                report['do_not_rerun']=True
            durable_json(directory/'last-publish-error.json',report)
        raise DailyStageError(report) from exc


def publish_pinned(db,directory,release):
    directory = Path(directory).resolve()
    plan,proof = load_plan(directory,release,full=True)
    assert_clear(directory)
    if accepted(release,exclude=directory)['chain_sha256'] != plan['previous_chain_sha256']:
        raise ValueError('Fund progress advanced after preparation; replay its own ordered chain')
    keys = identities(release)
    marker = directory/'publish-attempt.json'
    attempt = read(marker) if marker.exists() else dict(plan_sha256=proof['plan_sha256'],batches={})
    if attempt['plan_sha256'] != proof['plan_sha256']:
        raise ValueError('Fund send journal belongs to another pinned plan')
    with writer_lock():
        if db.rows('SELECT timezone() AS timezone') != [{'timezone':'Asia/Shanghai'}]:
            raise ValueError('Fund database timezone changed after preparation')
        if fund_schema(db,release) != plan['schema'] or metadata(db,release) != plan['metadata_sha256']:
            raise ValueError('Fund target schema or identity types changed after preparation')
        pending = db.rows("SELECT count() AS rows FROM system.mutations WHERE database='hku_data' "
                          "AND `table` IN ("+','.join("'"+table+"'" for table in PERIOD_TABLES.values())+") AND NOT is_done")
        if pending != [{'rows':0}]:
            raise ValueError('A native fund target has a pending mutation')
        watermark = db.rows("SELECT market,lastDate FROM hku_base.market WHERE market IN ('BJ','SH','SZ') ORDER BY market")
        if ({row['market'] for row in watermark} != set(MARKETS)
                or any(int(row['lastDate'])<int(plan['through'].replace('-','')) for row in watermark)):
            raise ValueError('Fund plan exceeds the already accepted shared market completion')
        inserted = reused = 0
        stage = 'fund_preflight'
        try:
            preflight = Path(tempfile.mkdtemp(prefix='preflight_run_',dir=directory))
            os.chmod(preflight,0o755)
            client_preflight(db,db.auth,preflight,periods(),plan['through'])
            stage = 'fund_publish'
            for period in plan['periods']:
                for item in period['files']:
                    key = period['name']+'/'+item['unit']
                    state = target_state(db,period,item,keys)
                    if state=='EXACT':
                        if item['bytes'] and key not in attempt['batches']:
                            raise ValueError('Exact fund bytes appeared without this plan owning the write')
                        reused += 1
                    elif state=='EMPTY' and key not in attempt['batches']:
                        query_id = 'hikyuu-fund-daily-'+uuid.uuid4().hex
                        attempt['batches'][key] = dict(state='MAYBE',query_id=query_id)
                        durable_json(marker,attempt)
                        send_rowbinary(db,period['target_table'],artifact(directory,item['file']),query_id)
                        inserted += 1
                    else:
                        raise ValueError('Fund batch is partial, conflicting or uncertain; never resend an empty attempted batch')
                    if target_state(db,period,item,keys) != 'EXACT':
                        raise ValueError('Native fund batch failed exact readback')
                    attempt['batches'][key] = dict(attempt['batches'].get(key,{}),state='EXACT')
                    durable_json(marker,attempt)
            stage = 'fund_client_verify'
            client_rows = verify_client(db,directory,plan,release)
            if metadata(db,release) != plan['metadata_sha256']:
                raise ValueError('Fund directory changed during delta publication')
            if db.rows("SELECT market,lastDate FROM hku_base.market WHERE market IN ('BJ','SH','SZ') ORDER BY market") != watermark:
                raise ValueError('Shared market watermark changed during fund publication')
            result = dict(status=SUCCESS,production_writes=bool(inserted),source_policy=POLICY,
                          through=plan['through'],accepted_dates=plan['accepted_dates'],funds=len(keys),
                          held_identities=sorted(m+c for m,c in HELD),plan_sha256=proof['plan_sha256'],
                          completed_steps=inserted+reused,inserted_steps=inserted,reused_steps=reused,
                          client_sample_rows=client_rows,metadata_unchanged=True,market_watermark_unchanged=True,
                          periods={period['name']:dict(fund_rows=sum(item['rows'] for item in period['files']),
                              source_issues=period['source_issues'],
                              nonstandard_session_counts=period['nonstandard_session_counts']) for period in plan['periods']},
                          report_directory=str(directory))
            attempt['status']='COMPLETE'
            durable_json(marker,attempt)
            durable_json(directory/'publish.json',result)
            return result
        except Exception as exc:
            raise DailyStageError(dict(status='HIKYUU_DAILY_RUN_STOPPED_REQUIRES_REVIEW',
                production_writes=None if attempt['batches'] else False,do_not_rerun=bool(attempt['batches']),
                failed_stage=stage,error_type=type(exc).__name__,error=str(exc),report_directory=str(directory))) from exc


def run(through=None,execute=False,plan_directory=None,emit=False):
    release = load_fund_release()
    if release is None:
        return None
    assert_clear(plan_directory)
    from hikyuu_daily_incremental import auth_and_db
    _,db = auth_and_db()
    if plan_directory:
        if not execute:
            raise ValueError('Pinned fund replay requires --execute')
        return publish(db,plan_directory,release)
    # Never infer fund progress from the shared market watermark. It only limits
    # this run to dates already accepted for stocks and indices.
    from audit_hikyuu_daily_release import accepted_daily_release
    core = accepted_daily_release()
    cutoff = (min(max(core['dates']),strict_day(through).isoformat())
              if through else max(core['dates']))
    api = connect_tdx()
    try:
        source_dates = tdx_daily_dates(api,cutoff)
    finally:
        api.disconnect()
    directory,proof = prepare(db,release,source_dates,cutoff,emit=emit)
    if directory is None or not execute:
        return proof
    return publish(db,directory,release)


def verify_targets(db,release,progress=None):
    progress = accepted(release) if progress is None else progress
    keys = identities(release)
    for entry in progress['entries']:
        for period in entry['plan']['periods']:
            for item in period['files']:
                if target_state(db,period,item,keys,accepted_audit=True) != 'EXACT':
                    raise ValueError('Accepted fund daily payload differs: '+period['name']+' '+item['unit'])
    for name,table in PERIOD_TABLES.items():
        rows = read_rows(db,'SELECT count() AS rows FROM hku_data.'+table+' WHERE (market,code) IN '
                         +scope(keys)+" AND date>=toDateTime('"+baseline_edge(name).isoformat()+" 00:00:00')")
        from hikyuu_minute_gap_release import count as gap_count
        edge = epoch_from_stamp(int(baseline_edge(name).strftime('%Y%m%d'))*10000)
        extra = gap_count(name,kind='FUND')-gap_count(name,kind='FUND',before=edge)
        if rows != [{'rows':sum(progress['totals'][name].values())+extra}]:
            raise ValueError('Unaccepted extra fund delta rows: '+name)
    return progress
