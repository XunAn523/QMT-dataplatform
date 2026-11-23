"""Isolated ClickHouse/Hikyuu rehearsal for pinned multi-period evidence."""
import argparse
import csv
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import io
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile
import time

from historical.hikyuu.ingest.prepare_terminal_sample import convert
from historical.hikyuu.ingest.period_encoding_evidence import classify_losses

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT/'historical/hikyuu/migration'))
from hikyuu_clickhouse_auth import load_auth
from test_qmt_isolated import Connection, TABLES, compare_client, docker, scratch_pool_mount, save_container_diagnostics

CODE = '600519.SH'
PERIOD_TABLE = {'1m':'min_k', '5m':'min5_k', '15m':'min15_k', '30m':'min30_k',
                '1h':'min60_k', '2h':'hour2_k', '1d':'day_k', '1w':'week_k',
                '1mon':'month_k', '1q':'quarter_k', '1hy':'halfyear_k', '1y':'year_k'}
LONG = frozenset(('1w', '1mon', '1q', '1hy', '1y'))
FIELDS = ('time','open','high','low','close','volume','amount')


def load_evidence(folder, digest):
    if not re.fullmatch(r'[0-9a-f]{64}', digest):
        raise ValueError('Invalid bundle digest')
    folder = Path(folder)
    if folder.is_symlink() or not folder.is_dir():
        raise ValueError('Invalid evidence directory')
    bundle_path = folder/'bundle.json'
    if bundle_path.is_symlink() or not bundle_path.is_file() or bundle_path.stat().st_size > 65536:
        raise ValueError('Invalid evidence bundle file')
    raw = bundle_path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError('Evidence digest differs')
    bundle = json.loads(raw)
    if (bundle.get('schema') != 'terminal-daily-period-evidence-v1' or bundle.get('code') != CODE
            or bundle.get('adjustment') != 'none' or bundle.get('database_written') is not False
            or bundle.get('cache_deleted') is not False):
        raise ValueError('Unexpected evidence bundle')
    metas = bundle.get('files', {})
    if (not isinstance(metas, dict) or not 2 <= len(metas) <= 30
            or not {'period-source-manifest.json','period-inspection-report.json'} <= set(metas)):
        raise ValueError('Unexpected evidence file inventory')
    files, total = {}, 0
    for name, meta in metas.items():
        if name not in ('period-source-manifest.json','period-inspection-report.json') and not re.fullmatch(
                r'(1m|5m|15m|30m|1h|60m|2h|120m|1d|1w|1mon|1q|1hy|1y)-2026110[23]\.csv', name):
            raise ValueError('Unexpected evidence file name')
        path = folder/name
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 20*1024*1024:
            raise ValueError('Invalid evidence file')
        data = path.read_bytes()
        total += len(data)
        if total > 20*1024*1024 or len(data) != meta['bytes'] or hashlib.sha256(data).hexdigest() != meta['sha256']:
            raise ValueError('Evidence file mismatch')
        files[name] = data
    source = json.loads(files['period-source-manifest.json'])
    inspection = json.loads(files['period-inspection-report.json'])
    if (source.get('status') != 'PERIOD_PROBE_CAPTURED_NOT_ACCEPTED' or source.get('code') != CODE
            or source.get('adjustment') != 'none' or source.get('fill_data') is not False
            or source.get('database_written') is not False or source.get('cache_deleted') is not False
            or inspection.get('status') != 'PERIOD_EVIDENCE_INSPECTED_NOT_ACCEPTED'
            or inspection.get('code') != CODE or inspection.get('production_writes') is not False
            or inspection.get('history_download_requested') is not False or inspection.get('cache_deleted') is not False):
        raise ValueError('Unexpected source/inspection evidence')
    source_periods = source.get('periods', [])
    open_periods = inspection.get('open_end', [])
    if len(source_periods) != 14 or len(open_periods) != 5:
        raise ValueError('Unexpected evidence period counts')
    source_map = {r['period']:r for r in source_periods}
    open_map = {r['period']:r for r in open_periods}
    if (len(source_map) != 14 or len(open_map) != 5 or not set(PERIOD_TABLE).issubset(source_map)
            or set(open_map) != LONG):
        raise ValueError('Unexpected or duplicate evidence periods')
    return files, source_map, open_map


def encode_row(row, period, code=CODE):
    copy = dict(row)
    stamp = str(copy['source_index'])
    expected_length = 14 if period in ('1m','5m','15m','30m','1h','2h') else 8
    if len(stamp) != expected_length or not stamp.isascii() or not stamp.isdigit():
        raise ValueError('Unexpected terminal index format')
    number = Decimal(str(copy['time']))
    if not number.is_finite() or number != number.to_integral_value():
        raise ValueError('Terminal time is not exact integer milliseconds')
    copy['time'] = str(int(number))
    result, losses = convert(copy, code, '1m' if expected_length == 14 else '1d', stamp[:8])
    return result, {key:value for key,value in losses.items() if Decimal(value) != 0}


def prepare_candidates(files, source, opened, code=CODE):
    candidates, evidence = {}, {}
    for period, table in PERIOD_TABLE.items():
        try:
            if period in LONG:
                item = opened[period]
                if item.get('status') != 'DATA' or not isinstance(item.get('last_values'), dict):
                    raise ValueError('Open-ended period did not return a bar')
                raw_rows = [dict(item['last_values'], source_index=item['last_index'])]
            else:
                view = source[period]['views'][1]
                if view.get('end') != '20261103' or view.get('status') != 'DATA':
                    raise ValueError('Requested source view has no data')
                name = period+'-20261103.csv'
                if name not in files or hashlib.sha256(files[name]).hexdigest() != view.get('sha256'):
                    raise ValueError('Source period CSV differs from manifest')
                all_rows = list(csv.DictReader(io.StringIO(files[name].decode('utf-8-sig'))))
                raw_rows = [row for row in all_rows if str(row['source_index'])[:8] == '20261103']
            if not raw_rows or len(raw_rows) > 1000:
                raise ValueError('Unexpected source sample row count')
            rows, losses = [], []
            for row in raw_rows:
                encoded, loss = encode_row(row, period, code)
                rows.append(encoded)
                if loss:
                    losses.append(dict(source_index=row['source_index'], fields=loss,
                                       classification=classify_losses(row, loss)))
            if [r['date'] for r in rows] != sorted({r['date'] for r in rows}):
                raise ValueError('Unordered or duplicate source dates')
            candidates[table] = rows
            material = sum(any(field['classification'] == 'OTHER_PRECISION_LOSS'
                               for field in loss['classification'].values()) for loss in losses)
            evidence[table] = dict(status='ENCODED_FOR_ISOLATED_TEST', period=period,
                                   source_rows=len(rows), encoding_loss_rows=len(losses),
                                   float_compatible_only_rows=len(losses)-material, other_loss_rows=material,
                                   losses=losses[:3])
        except (ValueError, KeyError, IndexError, TypeError, ArithmeticError) as exc:
            evidence[table] = dict(status='SOURCE_REVIEW_REQUIRED', period=period,
                                   error_type=type(exc).__name__, error=str(exc)[:180])
    return candidates, evidence


CLIENT = r'''
import json,sys
from pathlib import Path
payload=json.load(sys.stdin)
import hikyuu as hku
def param(values):
    p=hku.Parameter()
    for k,v in values.items(): p[k]=v
    return p
if not hku.is_valid_license(): raise RuntimeError('Current user license invalid')
sm=hku.StockManager.instance()
sm.set_plugin_path(str(Path(hku.__file__).parent/'plugin'))
conn=param(dict(type='clickhouse',host='127.0.0.1',port=str(payload['port']),usr='probe',pwd=payload['password']))
preload=param({k:False for k in 'day week month quarter halfyear year min min5 min15 min30 min60 hour2 timeline trans'.split()})
settings=param(dict(tmpdir=payload['out'],datadir=payload['out'],load_history_finance=False,load_stock_weight=False,lazy_preload=False,use_shm_server=False))
sm.init(conn,conn,conn,preload,settings,hku.StrategyContext(['sh600519']))
stock=sm.get_stock('sh600519')
if stock.code != '600519': raise RuntimeError('Missing sample stock')
types={'min_k':'MIN','min5_k':'MIN5','min15_k':'MIN15','min30_k':'MIN30','min60_k':'MIN60','hour2_k':'HOUR2',
       'day_k':'DAY','week_k':'WEEK','month_k':'MONTH','quarter_k':'QUARTER','halfyear_k':'HALFYEAR','year_k':'YEAR'}
result={}
for table in payload['tables']:
    try:
        ktype=getattr(hku.Query,types[table])
        def values(kdata):
            return [dict(table=table,market='SH',code='600519',datetime=str(r.datetime),open=r.open,high=r.high,
                         low=r.low,close=r.close,amount=r.amount,volume=r.volume) for r in kdata]
        def query(end):
            q=hku.Query(hku.Datetime(202601010000),hku.Datetime(end),ktype,hku.Query.NO_RECOVER)
            return values(stock.get_kdata(q))
        result[table]=dict(broad=query(202701010000),asof=query(202611040000))
        try:
            result[table]['latest_index']=values(stock.get_kdata(hku.Query(-1, ktype=ktype)))
        except Exception as e:
            result[table]['latest_index_error']=dict(error_type=type(e).__name__,error=str(e)[:300])
    except Exception as e:
        result[table]=dict(error_type=type(e).__name__,error=str(e)[:300])
Path(payload['out'],'client-periods.json').write_text(json.dumps(result,ensure_ascii=True))
print('CLIENT_PERIOD_PROBE_COMPLETE',flush=True)
'''


def assess_client(table, rows, item):
    if 'error_type' in item:
        return dict(client_status='QUERY_ERROR', client_error=item)
    result = {}
    try:
        compare_client({table:rows}, item['broad'])
        result['client_status'] = 'BROAD_QUERY_MATCH'
    except ValueError as exc:
        result.update(client_status='BROAD_QUERY_MISMATCH', client_error=str(exc)[:180])
    if 'latest_index_error' in item:
        result.update(latest_index_status='QUERY_ERROR', latest_index_error=item['latest_index_error'])
    else:
        try:
            compare_client({table:[rows[-1]]}, item['latest_index'])
            result['latest_index_status'] = 'LATEST_INDEX_QUERY_MATCH'
        except ValueError as exc:
            result.update(latest_index_status='LATEST_INDEX_QUERY_MISMATCH', latest_index_error=str(exc)[:180])
    result.update(broad_rows=len(item['broad']), asof_rows=len(item['asof']),
                  latest_index_rows=len(item.get('latest_index', [])),
                  stored_last=datetime.fromtimestamp(rows[-1]['date'],timezone(timedelta(hours=8))).isoformat())
    return result


def synthetic_week_update(scratch, rows):
    """Test same-key update and replay only in an isolated scratch table."""
    if len(rows) != 1 or rows[0].get('market') != 'SH' or rows[0].get('code') != '600519':
        raise ValueError('Unexpected weekly scratch sample')
    original = rows[0]
    if type(original.get('volume')) is not int or original['volume'] > 2**64-1001:
        raise ValueError('Cannot construct bounded synthetic volume')
    query = ('SELECT market,code,toUnixTimestamp(date) AS date,open,high,low,close,amount,volume '
             'FROM hku_data.week_k ORDER BY market,code,date')
    def read_rows():
        actual = scratch.rows(query)
        for row in actual:
            for key in ('date','open','high','low','close','amount','volume'):
                row[key] = int(row[key])
        return actual
    if read_rows() != [original]:
        raise ValueError('Unexpected weekly scratch before state')
    modified = dict(original, volume=original['volume']+1000)
    guard = ' AND '.join(key+'='+str(original[key]) for key in ('open','high','low','close','amount','volume'))
    statement = ("ALTER TABLE hku_data.week_k UPDATE volume="+str(modified['volume'])
                 +" WHERE market='SH' AND code='600519' AND date=toDateTime("+str(original['date'])+") AND "
                 +guard+' SETTINGS mutations_sync=2')
    scratch.query(statement)
    if read_rows() != [modified]:
        raise ValueError('Weekly scratch mutation did not reconcile')
    # Replaying the same preimage-guarded statement must not add or change rows.
    scratch.query(statement)
    if read_rows() != [modified]:
        raise ValueError('Weekly scratch guarded replay did not reconcile')
    return dict(status='SYNTHETIC_SAME_KEY_UPDATE_AND_REPLAY_PASSED', source='SYNTHETIC_NOT_MARKET_DATA',
                source_volume=original['volume'], synthetic_volume=modified['volume'], row_count=1,
                production_writes=False), modified


def main(argv=None, evidence_loader=load_evidence, symbol=CODE, synthetic=True, verbose_all=False,
         exercise_publication=False, exercise_revision=False, candidate_bundle=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sample', required=True, type=Path)
    parser.add_argument('--bundle-sha256', required=True)
    args = parser.parse_args(argv)
    if os.name != 'posix' or os.geteuid() != 0:
        raise RuntimeError('Run on Linux via sudo')
    if not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', symbol):
        raise ValueError('Invalid symbol')
    number, market = symbol.split('.')
    files, source, opened = evidence_loader(args.sample, args.bundle_sha256)
    expected, evidence = prepare_candidates(files, source, opened, symbol)
    if not expected:
        raise ValueError('No source period can be encoded for isolated rehearsal')
    import pwd
    user = pwd.getpwnam('xuanling')
    base = ROOT/'artifacts/historical/hikyuu/terminal_acceptance'
    base.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='daily_periods_', dir=base))
    os.chown(out, user.pw_uid, user.pw_gid)
    python = ROOT/'artifacts/historical/hikyuu/migration_20240307/client_probe_v9g20tez/venv/bin/python'
    if not python.is_file():
        raise RuntimeError('Hikyuu client unavailable')
    auth = load_auth()
    prod = Connection(auth['url'], auth['usr'], auth['pwd'], True)
    password = secrets.token_hex(24)
    name = 'hikyuu-daily-period-probe-' + secrets.token_hex(6)
    envfile, cidfile = out/'scratch.env', out/'container.id'
    cid = None
    result = dict(status='STARTED', production_writes=False, sample_sha256=args.bundle_sha256,
                  source=evidence, scratch_removed=False)
    try:
        image = docker('inspect', 'quant-clickhouse', '--format', '{{.Image}}')
        if not re.fullmatch(r'sha256:[0-9a-f]{64}', image):
            raise ValueError('Unexpected production image identity')
        with os.fdopen(os.open(envfile, os.O_WRONLY|os.O_CREAT|os.O_EXCL, 0o600), 'w') as f:
            f.write('CLICKHOUSE_USER=probe\nCLICKHOUSE_PASSWORD='+password+'\nCLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1\nTZ=Asia/Shanghai\n')
        print('ISOLATED_CONTAINER_STARTING', flush=True)
        docker('run','-d','--pull=never','--name',name,'--cidfile',str(cidfile),
               '--label','hikyuu-migration-probe=true','--cpus=2','--memory=4g','--memory-swap=4g',
               '--pids-limit=512','--log-opt','max-size=10m','--log-opt','max-file=1',
               '--env-file',str(envfile),*scratch_pool_mount(out),'-p','127.0.0.1::8123','-p','127.0.0.1::9000',image)
        cid = cidfile.read_text().strip()
        envfile.unlink()
        ports = json.loads(docker('inspect',cid,'--format','{{json .NetworkSettings.Ports}}'))
        selected = {}
        for key in ('8123/tcp','9000/tcp'):
            bindings = ports[key]
            if len(bindings) != 1 or bindings[0]['HostIp'] != '127.0.0.1':
                raise ValueError('Scratch port not loopback')
            selected[key] = int(bindings[0]['HostPort'])
            if selected[key] in (8123,9000):
                raise ValueError('Scratch port overlaps production')
        scratch = Connection('http://127.0.0.1:'+str(selected['8123/tcp']),'probe',password,False)
        for attempt in range(30):
            try:
                server = scratch.rows('SELECT timezone() AS timezone')[0]
                break
            except (OSError,ValueError):
                if attempt == 29: raise
                time.sleep(1)
        if server['timezone'] != 'Asia/Shanghai':
            raise ValueError('Scratch timezone differs')
        schema = prod.rows("SELECT database,table,name,type,position FROM system.columns WHERE database IN ('hku_base','hku_data') ORDER BY database,table,position")
        layouts = {r['name']:r for r in prod.rows("SELECT name,engine,partition_key,sorting_key FROM system.tables WHERE database='hku_data'")}
        for database, tables in TABLES.items():
            scratch.query('CREATE DATABASE '+database+' ENGINE=Atomic')
            for table in tables:
                columns = [c for c in schema if c['database']==database and c['table']==table]
                if not columns or any(not re.fullmatch(r'[A-Za-z_][A-Za-z_0-9]*',c['name']) for c in columns):
                    raise ValueError('Missing or invalid schema: '+table)
                engine = 'Memory'
                if table in expected:
                    layout=layouts[table]
                    expressions=[layout['partition_key'],layout['sorting_key']]
                    if layout['engine']!='MergeTree' or any(not re.fullmatch(r'[A-Za-z0-9_(), %+*/.\-]+',x) for x in expressions):
                        raise ValueError('Unexpected target layout')
                    engine='MergeTree PARTITION BY '+expressions[0]+' ORDER BY ('+expressions[1]+')'
                scratch.query('CREATE TABLE '+database+'.'+table+' ('+','.join('`'+c['name']+'` '+c['type'] for c in columns)+') ENGINE='+engine)
        for table in ('version','market','stock','stocktypeinfo','coderuletype','holiday','historyfinancefield'):
            predicate=(" WHERE market='"+market+"' AND code='"+number+"'") if table=='stock' else ''
            data=prod.query('SELECT * FROM hku_base.'+table+predicate+' LIMIT 10001 FORMAT JSONEachRow')
            if len(data.splitlines()) > 10000: raise ValueError('Reference data exceeds sample limit')
            if data.strip(): scratch.query('INSERT INTO hku_base.'+table+' FORMAT JSONEachRow\n'+data)
        publication = {}
        coordinator = None
        if candidate_bundle is not None:
            from historical.hikyuu.ingest.daily_market_coordination import validate_layout
            from historical.hikyuu.ingest.daily_market_calendar import capture_calendar
            from historical.hikyuu.ingest.daily_market_run_plan import build_plan
            from historical.hikyuu.ingest.run_daily_market_delivery import run as run_delivery
            from historical.hikyuu.ingest.market_daily_holdings import HOLDINGS
            from types import SimpleNamespace
            from import_first_minute_day import MinuteDB
            scratch_writer = MinuteDB(dict(url=scratch.url,usr=scratch.user,pwd=scratch.password))
            target_identities = validate_layout(scratch_writer)
            # Existing identical data must remain untouched while missing keys are added.
            first_minute = expected['min_k'][0]
            scratch.query('INSERT INTO hku_data.min_k FORMAT JSONEachRow\n'+json.dumps(first_minute))
            bundle_path, bundle_sha = candidate_bundle
            universe = list(HOLDINGS) + ([] if symbol in HOLDINGS else [symbol])
            test_kind = {'510300.SH':5,'000001.SH':2,'920339.BJ':11}
            catalog=[dict(code=s[:6],market=s[-2:],type=test_kind.get(s,11 if s.endswith('.BJ') else 1),valid=1)
                     for s in universe]
            plan=build_plan(catalog,'2026-11-03')
            zone=timezone(timedelta(hours=8))
            calendar_api=SimpleNamespace(get_trading_calendar=lambda *args:['20261103'],
                get_trading_dates=lambda *args:[int(datetime(2026,11,3,tzinfo=zone).timestamp()*1000)])
            calendar=capture_calendar(calendar_api,'2026-11-03',datetime(2026,11,3,16,tzinfo=zone))
            (out/'locks').mkdir()
            minute_lock=out/'locks'/'history-minute.lock'
            first_pass = run_delivery(scratch_writer,plan,calendar,bundle_path,bundle_sha,'execute',
                                      out/'coordinator',minute_lock)
            if first_pass['status'] != 'SYMBOL_VERIFIED':
                print(json.dumps(dict(event='COORDINATOR_PARTIAL',code=symbol,result=first_pass)),flush=True)
                raise ValueError('Scratch coordinator did not verify all periods')
            minute_result = next(item for item in first_pass['periods'] if item['table']=='min_k')
            if (minute_result['identical_rows'] != 1
                    or minute_result['inserted_this_run'] != len(expected['min_k'])-1):
                raise ValueError('Scratch coordinator did not reconcile partially existing minutes')
            replay_pass = run_delivery(scratch_writer,plan,calendar,bundle_path,bundle_sha,'execute',
                                       out/'coordinator',minute_lock)
            if (replay_pass['status'] != 'SYMBOL_VERIFIED'
                    or replay_pass.get('delivery_replay') is not True
                    or replay_pass.get('production_writes_this_delivery') is not False):
                raise ValueError('Scratch coordinator replay differed')
            if validate_layout(scratch_writer) != target_identities:
                raise ValueError('Scratch target identities changed')
            coordinator = dict(status='COORDINATOR_INSERT_AND_REPLAY_PASSED',periods=12,
                               phase=first_pass['phase'],calendar='SYNTHETIC_TEST_ONLY',
                               locks='EXERCISED_WITHOUT_CONCURRENT_WRITER')
        for table,rows in expected.items():
            if candidate_bundle is not None:
                publication[table] = dict(source_rows=len(rows),replay=True)
            elif exercise_publication:
                from historical.hikyuu.ingest.daily_market_insert import insert_missing
                from import_first_minute_day import MinuteDB
                scratch_writer = MinuteDB(dict(url=scratch.url,usr=scratch.user,pwd=scratch.password))
                first = insert_missing(scratch_writer,table,symbol,'2026-11-03',rows,
                                       out/'publication'/table,args.bundle_sha256)
                replay = insert_missing(scratch_writer,table,symbol,'2026-11-03',rows,
                                        out/'publication'/table,args.bundle_sha256)
                if first['inserted_rows'] != len(rows) or not replay['replay'] or replay['inserted_this_run'] != 0:
                    raise ValueError('Scratch publication replay differs')
                publication[table] = dict(source_rows=len(rows), inserted_rows=first['inserted_rows'], replay=True)
            else:
                scratch.query('INSERT INTO hku_data.'+table+' FORMAT JSONEachRow\n'+'\n'.join(json.dumps(r) for r in rows))
            actual=scratch.rows('SELECT market,code,toUnixTimestamp(date) AS date,open,high,low,close,amount,volume FROM hku_data.'+table+' ORDER BY market,code,date')
            for row in actual:
                for key in ('date','open','high','low','close','amount','volume'): row[key]=int(row[key])
            if actual != rows: raise ValueError('Scratch SQL roundtrip differs: '+table)
        payload=dict(port=selected['9000/tcp'],password=password,out=str(out),tables=list(expected))
        client_code = (CLIENT.replace("'sh600519'", repr(market.lower()+number))
                       .replace("stock.code != '600519'", "stock.code != "+repr(number))
                       .replace("market='SH',code='600519'", "market="+repr(market)+",code="+repr(number)))
        worker=subprocess.run(['sudo','-n','-H','-u','xuanling',str(python),'-c',client_code],
                              input=json.dumps(payload),capture_output=True,text=True,timeout=240)
        log=(worker.stdout+worker.stderr).replace(password,'[REDACTED]').replace(auth['pwd'],'[REDACTED]')
        (out/'client.log').write_text(log)
        if worker.returncode: raise RuntimeError('Hikyuu client failed; see '+str(out/'client.log'))
        actual=json.loads((out/'client-periods.json').read_text())
        for table,rows in expected.items():
            item=actual.get(table,{})
            evidence[table].update(assess_client(table, rows, item))
        pilot_client_query_samples = None
        if candidate_bundle is not None:
            from historical.hikyuu.ingest.daily_market_bundle import load_bundle as load_daily_bundle
            from historical.hikyuu.ingest.publish_daily_market_pilot import CLIENT as PILOT_CLIENT, client_cases
            source_report,source_raw=load_daily_bundle(*candidate_bundle)
            cases,pilot_expected=client_cases([(symbol,source_report,source_raw)])
            pilot_payload=dict(user='probe',password=password,port=selected['9000/tcp'],out=str(out),cases=cases)
            pilot_worker=subprocess.run(['sudo','-n','-H','-u','xuanling',str(python),'-c',PILOT_CLIENT],
                                        input=json.dumps(pilot_payload),capture_output=True,text=True,timeout=240)
            pilot_log=(pilot_worker.stdout+pilot_worker.stderr).replace(password,'[REDACTED]').replace(auth['pwd'],'[REDACTED]')
            (out/'pilot-client-query.log').write_text(pilot_log)
            if pilot_worker.returncode: raise RuntimeError('Pilot client query failed; see pilot-client-query.log')
            pilot_rows=json.loads((out/'client-rows.json').read_text())
            compare_client(pilot_expected,pilot_rows)
            pilot_client_query_samples=len(pilot_rows)
        revisions = {}
        if exercise_revision:
            from historical.hikyuu.ingest.daily_market_revision import revise_owned
            from historical.hikyuu.ingest.long_period_revision_plan import digest as receipt_digest
            from import_first_minute_day import MinuteDB
            scratch_writer = MinuteDB(dict(url=scratch.url,usr=scratch.user,pwd=scratch.password))
            updated = {}
            for table in ('week_k','month_k','quarter_k','halfyear_k','year_k'):
                if table not in expected or len(expected[table]) != 1:
                    raise ValueError('Long-period revision sample missing: '+table)
                original = expected[table][0]
                if original['volume'] > 2**64-1001:
                    raise ValueError('Cannot construct synthetic revision')
                changed = dict(original,volume=original['volume']+1000)
                prior_body = dict(schema='terminal-daily-owned-period-receipt-v1',status='VERIFIED',
                                  table=table,as_of='2026-11-03',snapshot_sha256=args.bundle_sha256,row=original)
                prior = dict(data=prior_body,sha256=receipt_digest(prior_body))
                params = dict(as_of='2026-11-04', snapshot_sha256=receipt_digest(changed), prior_receipt=prior,
                              control=out/'revision'/table)
                first = revise_owned(scratch_writer,table,symbol,changed,**params)
                replay = revise_owned(scratch_writer,table,symbol,changed,**params)
                if first['mutations_this_run'] != 1 or not replay['replay'] or replay['mutations_this_run'] != 0:
                    raise ValueError('Scratch revision replay differs: '+table)
                revisions[table] = dict(status='SYNTHETIC_REVISION_AND_REPLAY_PASSED',
                                        source='SYNTHETIC_NOT_MARKET_DATA')
                updated[table] = changed
            revision_payload = dict(payload,tables=list(updated))
            worker_revision = subprocess.run(['sudo','-n','-H','-u','xuanling',str(python),'-c',client_code],
                                   input=json.dumps(revision_payload),capture_output=True,text=True,timeout=240)
            revision_log=(worker_revision.stdout+worker_revision.stderr).replace(password,'[REDACTED]').replace(auth['pwd'],'[REDACTED]')
            (out/'client-after-synthetic-revisions.log').write_text(revision_log)
            if worker_revision.returncode:
                raise RuntimeError('Hikyuu post-revision query failed; see client log')
            revision_actual = json.loads((out/'client-periods.json').read_text())
            for table,row in updated.items():
                assessed = assess_client(table,[row],revision_actual.get(table,{}))
                revisions[table]['client_after'] = assessed
                if assessed.get('client_status') != 'BROAD_QUERY_MATCH' or assessed.get('latest_index_status') != 'LATEST_INDEX_QUERY_MATCH':
                    raise ValueError('Hikyuu revision readback differs: '+table)
        mutation = dict(status='NOT_REQUESTED' if not synthetic else 'NOT_RUN_SOURCE_UNAVAILABLE', production_writes=False)
        if synthetic and symbol == CODE and 'week_k' in expected and evidence['week_k'].get('client_status') == 'BROAD_QUERY_MATCH':
            mutation, modified = synthetic_week_update(scratch,expected['week_k'])
            payload['tables']=['week_k']
            worker2=subprocess.run(['sudo','-n','-H','-u','xuanling',str(python),'-c',CLIENT],
                                   input=json.dumps(payload),capture_output=True,text=True,timeout=240)
            log2=(worker2.stdout+worker2.stderr).replace(password,'[REDACTED]').replace(auth['pwd'],'[REDACTED]')
            (out/'client-after-synthetic-update.log').write_text(log2)
            if worker2.returncode:
                raise RuntimeError('Hikyuu post-mutation query failed; see client log')
            post=json.loads((out/'client-periods.json').read_text())['week_k']
            mutation['client_after'] = assess_client('week_k',[modified],post)
        result.update(status='DAILY_PERIOD_CLIENT_EVIDENCE_RECORDED_NOT_ACCEPTED',source=evidence,
                      scratch_publication=publication,
                      scratch_revisions=revisions,
                      scratch_coordinator=coordinator,
                      pilot_client_query_samples=pilot_client_query_samples,
                      synthetic_weekly_update=mutation)
    except Exception as exc:
        result.update(status='DAILY_PERIOD_REHEARSAL_FAILED',error_type=type(exc).__name__,error=str(exc)[:300])
        if cid: save_container_diagnostics(cid,out,[password,auth.get('pwd')])
        raise
    finally:
        if envfile.exists(): envfile.unlink()
        if not cid and cidfile.exists(): cid=cidfile.read_text().strip()
        if cid:
            docker('rm','-f','-v',cid)
            result['scratch_removed']=True
        (out/'report.json').write_text(json.dumps(result,ensure_ascii=True,indent=2))
        if result['status']=='DAILY_PERIOD_CLIENT_EVIDENCE_RECORDED_NOT_ACCEPTED':
            for table,item in evidence.items():
                if verbose_all or table in ('hour2_k','week_k','month_k','quarter_k','halfyear_k','year_k') or item.get('status')=='SOURCE_REVIEW_REQUIRED':
                    print(json.dumps(dict(table=table, **item)),flush=True)
            print(json.dumps(dict(synthetic_weekly_update=result['synthetic_weekly_update'])),flush=True)
            print(json.dumps(dict(status=result['status'],production_writes=False,scratch_removed=result['scratch_removed'],
                                  report=str(out/'report.json'))),flush=True)
    return result


if __name__ == '__main__':
    main()
