"""Disposable ClickHouse + licensed SDK detail test. Never write production.

Uses the previously reviewed local image and scratch resource limits. Synthetic
records test multiplicity and official price conversion, not market accuracy.
"""
from collections import Counter
import datetime as dt
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile
import time

SYMBOLS = [('SH', '600030', 1), ('SH', '000001', 2),
           ('SH', '510300', 5), ('SZ', '160105', 4)]

WORKER = r'''
import json,sys
from pathlib import Path
p=json.load(sys.stdin)
import hikyuu as h
if not h.is_valid_license(): raise RuntimeError('Client license invalid')
def param(values):
    result=h.Parameter()
    for k,v in values.items(): result[k]=v
    return result
sm=h.StockManager.instance()
sm.set_plugin_path(str(Path(h.__file__).parent/'plugin'))
conn=param(dict(type='clickhouse',host='127.0.0.1',port=str(p['port']),usr='probe',pwd=p['password']))
preload=param({k:False for k in 'day week month quarter halfyear year min min5 min15 min30 min60 hour2 timeline trans'.split()})
settings=param(dict(tmpdir=p['out'],datadir=p['out'],load_history_finance=False,load_stock_weight=False,lazy_preload=False,use_shm_server=False))
sm.init(conn,conn,conn,preload,settings,h.StrategyContext([m.lower()+c for m,c,t in p['symbols']]))
result=[]
for m,c,t in p['symbols']:
    stock=sm.get_stock(m.lower()+c)
    if stock.code!=c or stock.type!=t: raise RuntimeError('Unexpected fixture identity/type')
    for mode,q in [('date',h.Query(h.Datetime(p['start']),h.Datetime(p['end']))),('index',h.Query(0,p['query_count']))]:
        for table,values in [('timeline',stock.get_timeline_list(q)),('transdata',stock.get_trans_list(q))]:
            for r in values:
                result.append(dict(market=m,code=c,table=table,mode=mode,date=str(r.date),price=r.price,vol=r.vol,direct=r.direct if table=='transdata' else None))
Path(p['out'],'client.json').write_text(json.dumps(result))
'''


def fixtures():
    stamp = int(dt.datetime(2026, 10, 23, 2, tzinfo=dt.timezone.utc).timestamp())
    result = {'timeline': [], 'transdata': []}
    for market, code, _ in SYMBOLS:
        for i in range(3):
            result['timeline'].append(dict(market=market, code=code, date=stamp+i*60,
                                           price=11440, vol=i+1))
        for vol in [*range(1, 22), 7]:
            result['transdata'].append(dict(market=market, code=code, date=stamp,
                                            price=11440, vol=vol, buyorsell=8))
    return result


def signature(rows):
    return Counter(json.dumps(r, sort_keys=True) for r in rows)


def scratch_ports(ports):
    for key in ('8123/tcp','9000/tcp'):
        if len(ports[key])!=1 or ports[key][0]['HostIp']!='127.0.0.1':
            raise ValueError('Scratch ports must be loopback-only')
    http, native = [int(ports[k][0]['HostPort']) for k in ('8123/tcp','9000/tcp')]
    if http in (8123,9000) or native in (8123,9000) or http==native:
        raise ValueError('Unexpected scratch port')
    return http, native


def verify_client(actual):
    wanted = []
    kinds = {(m,c): t for m,c,t in SYMBOLS}
    for table, rows in fixtures().items():
        for r in rows:
            date = (dt.datetime.fromtimestamp(r['date'], dt.timezone.utc)
                    + dt.timedelta(hours=8)).strftime('%Y-%m-%d %H:%M:%S')
            for mode in ('date', 'index'):
                wanted.append(dict(market=r['market'], code=r['code'], table=table, mode=mode,
                    date=date, price=round(r['price']/1000*(.1 if kinds[r['market'],r['code']] in (4,5) else 1),8),
                    vol=float(r['vol']), direct=8 if table=='transdata' else None))
    normalized = [{**r, 'price': round(float(r['price']),8), 'vol': float(r['vol'])} for r in actual]
    if signature(normalized) != signature(wanted):
        raise ValueError('Client multiset, timestamp, direction or price conversion differs')
    return dict(client_rows=len(actual), same_minute_rows_per_symbol=22,
                identical_duplicates_preserved=True, fund_price_conversion_verified=True,
                within_minute_order_guaranteed=False)


def query_window(case):
    window=(case.get('query_start',202610230000),case.get('query_end',202610240000)) if case else (202610230000,202610240000)
    try:
        if any(type(x) is not int or not str(x).endswith('0000') for x in window): raise ValueError()
        first,last=(dt.datetime.strptime(str(x),'%Y%m%d%H%M') for x in window)
        if not (2000<=first.year<=2099 and last-first==dt.timedelta(days=1)): raise ValueError()
    except (ValueError,TypeError):
        raise ValueError('Invalid isolated client one-day window') from None
    return window


def main(case=None):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]/'historical/hikyuu/migration'))
    from test_qmt_isolated import (BASE, PYTHON, IMAGE, TABLES, Connection, docker,
                                   scratch_pool_mount, save_container_diagnostics)
    from hikyuu_clickhouse_auth import load_auth
    from hikyuu_daily_incremental import CLIENT_USER
    import pwd
    if os.name != 'posix' or os.geteuid() != 0:
        raise RuntimeError('Run through sudo on the Linux server')
    auth = load_auth()
    production = Connection(auth['url'], auth['usr'], auth['pwd'], True)
    if docker('inspect','quant-clickhouse','--format','{{.Image}}') != IMAGE:
        raise RuntimeError('Reviewed local ClickHouse image differs')
    out = Path(tempfile.mkdtemp(prefix='detail_isolated_', dir=BASE))
    password, name = secrets.token_hex(24), 'hikyuu-detail-probe-'+secrets.token_hex(6)
    cidfile, envfile = out/'container.id', out/'scratch.env'
    success_status = ('TDX_DETAIL_CAPTURED_SAMPLE_ISOLATED_VERIFIED_NO_PRODUCTION_WRITES'
                      if case else 'TDX_DETAIL_ISOLATED_CLIENT_VERIFIED_NO_PRODUCTION_WRITES')
    report = dict(status='STARTED', production_writes=False, synthetic_fixture=case is None,
                  report_directory=str(out), within_minute_order_guaranteed=False)
    account = pwd.getpwnam(CLIENT_USER)
    if account.pw_uid == 0: raise ValueError('Expected non-root licensed client')
    # Allow licensed child to traverse this new directory, not any other artifact.
    out.chmod(0o711)
    try:
        if case:
            report['source_evidence'] = case['evidence']
            (out/'source-evidence.json').write_text(json.dumps(case['evidence'],ensure_ascii=False,indent=2))
            import gzip
            with gzip.open(out/'source-order.jsonl.gz','wt',encoding='utf-8') as stream:
                for row in case['source_order']:
                    stream.write(json.dumps(row,ensure_ascii=False)+'\n')
        with os.fdopen(os.open(envfile, os.O_WRONLY|os.O_CREAT|os.O_EXCL, 0o600), 'w') as f:
            f.write('CLICKHOUSE_USER=probe\nCLICKHOUSE_PASSWORD='+password+'\nCLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1\nTZ=Asia/Shanghai\n')
        docker('run','-d','--pull=never','--name',name,'--cidfile',str(cidfile),
               '--label','hikyuu-detail-probe='+name,'--cpus=2','--memory=4g','--memory-swap=4g',
               '--pids-limit=512','--log-opt','max-size=10m','--log-opt','max-file=1',
               '--env-file',str(envfile),*scratch_pool_mount(out),
               '-p','127.0.0.1::8123','-p','127.0.0.1::9000',IMAGE)
        cid = cidfile.read_text().strip()
        envfile.unlink()
        ports = json.loads(docker('inspect',cid,'--format','{{json .NetworkSettings.Ports}}'))
        http, native = scratch_ports(ports)
        scratch = Connection('http://127.0.0.1:'+str(http),'probe',password,False)
        for attempt in range(30):
            try:
                server = scratch.rows('SELECT version() AS version, timezone() AS timezone')[0]
                break
            except (OSError,ValueError):
                if attempt==29: raise
                time.sleep(1)
        if server['timezone']!='Asia/Shanghai': raise ValueError('Scratch timezone differs')
        pool = scratch.rows("SELECT name,value FROM system.server_settings WHERE name='background_schedule_pool_size'")
        if len(pool)!=1 or int(pool[0]['value'])!=16:
            raise ValueError('Scratch scheduler limit not effective')
        report['server'] = server
        schema = production.rows("SELECT database,table,name,type,position FROM system.columns WHERE database IN ('hku_base','hku_data') ORDER BY database,table,position")
        for database,tables in TABLES.items():
            scratch.query('CREATE DATABASE '+database)
            for table in tables:
                columns = [c for c in schema if c['database']==database and c['table']==table]
                if not columns or any(not re.fullmatch(r'[A-Za-z_][A-Za-z_0-9]*',c['name']) for c in columns):
                    raise ValueError('Unexpected source schema')
                definition = ','.join('`'+c['name']+'` '+c['type'] for c in columns)
                engine = 'Memory'
                if database=='hku_data' and table in ('timeline','transdata'):
                    partition = '(market,toYear(date)-(toYear(date)%10))' if table=='timeline' else '(market,toYear(date))'
                    engine = 'MergeTree PARTITION BY '+partition+' ORDER BY (market,code,date)'
                scratch.query('CREATE TABLE '+database+'.'+table+' ('+definition+') ENGINE='+engine)
        for table in ('version','market','stock','stocktypeinfo','coderuletype','holiday','historyfinancefield'):
            data = production.query('SELECT * FROM hku_base.'+table+' LIMIT 10001 FORMAT JSONEachRow')
            if len(data.splitlines())>10000: raise ValueError('Metadata exceeds bound')
            if data.strip(): scratch.query('INSERT INTO hku_base.'+table+' FORMAT JSONEachRow\n'+data)
        expected = case['expected'] if case else fixtures()
        batch_size = 1000 if case else 11
        if case and 'publish_probe' in case:
            report['publication_recovery_probe'] = case['publish_probe'](scratch,expected,out)
        else:
            for table,rows in expected.items():
                # Multiple parts and an exact duplicate exercise multiset preservation.
                for offset in range(0,len(rows),batch_size):
                    scratch.query('INSERT INTO hku_data.'+table+' FORMAT JSONEachRow\n'+'\n'.join(map(json.dumps,rows[offset:offset+batch_size])))
        checks = {}
        for phase in ('before_merge','after_merge'):
            if phase=='after_merge':
                for table in expected: scratch.query('OPTIMIZE TABLE hku_data.'+table+' FINAL')
            for table,rows in expected.items():
                fields = 'market,code,toUnixTimestamp(date) AS date,price,vol'+(',buyorsell' if table=='transdata' else '')
                if signature(scratch.rows('SELECT '+fields+' FROM hku_data.'+table))!=signature(rows):
                    raise ValueError('Scratch SQL multiset differs')
            client_out = out/phase
            client_out.mkdir(mode=0o700)
            os.chown(client_out,account.pw_uid,account.pw_gid)
            start,end=query_window(case)
            payload = dict(port=native,password=password,out=str(client_out),
                           symbols=case['symbols'] if case else SYMBOLS,
                           start=start,end=end,query_count=50000 if case else 100)
            worker = subprocess.run(['sudo','-n','-H','-u',CLIENT_USER,'--',str(PYTHON),'-c',WORKER],
                                    input=json.dumps(payload),capture_output=True,text=True,timeout=300)
            (out/(phase+'.log')).write_text((worker.stdout+worker.stderr).replace(password,'[REDACTED]'))
            if worker.returncode: raise RuntimeError('Isolated client failed: '+phase+'; inspect saved log')
            verifier = case['verify'] if case else verify_client
            checks[phase] = verifier(json.loads((client_out/'client.json').read_text()))
        report.update(status=success_status,checks=checks,
                      scratch_writes=True, production_import_authorized=False)
    except Exception as exc:
        message = str(exc).replace(password,'[REDACTED]')
        if auth['pwd']: message = message.replace(auth['pwd'],'[REDACTED]')
        report.update(status='TDX_DETAIL_ISOLATED_REVIEW_REQUIRED',error_type=type(exc).__name__,error=message)
    finally:
        envfile.unlink(missing_ok=True)
        if cidfile.exists():
            cid = cidfile.read_text().strip()
            if not re.fullmatch('[0-9a-f]{64}',cid): raise ValueError('Invalid owned container id')
            label = docker('inspect',cid,'--format','{{index .Config.Labels "hikyuu-detail-probe"}}')
            if label!=name: raise ValueError('Refusing to remove unowned container')
            if report['status']!=success_status:
                save_container_diagnostics(cid,out,[password,auth['pwd']])
            docker('rm','-f','-v',cid)
            report['scratch_removed'] = True
        (out/'report.json').write_text(json.dumps(report,ensure_ascii=False,indent=2))
        print(json.dumps(report,ensure_ascii=False),flush=True)
    if report['status']!=success_status: raise SystemExit(1)


if __name__=='__main__':
    main()
