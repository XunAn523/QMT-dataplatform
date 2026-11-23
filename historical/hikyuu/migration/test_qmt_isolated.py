"""147-row encoding roundtrip in a disposable, loopback-only ClickHouse.

Production connection is SELECT-only. Scratch tables copy column names/types,
not production storage engines. This is NOT volume-unit or bulk-import approval.
"""
import datetime as dt
import hashlib
import json
import math
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.parse
import urllib.request
from zoneinfo import ZoneInfo

from probe_qmt_920680 import READER, ROOT

BASE = ROOT / 'artifacts/historical/hikyuu/migration_20240307'
SAMPLE = BASE / 'qmt_conversion_sample_i_3s6cmq'
PYTHON = BASE / 'client_probe_v9g20tez/venv/bin/python'
IMAGE = 'sha256:25ecd9cc02ff1956be53df4cf725b3b9bb345aeb24321641f356849843424d85'
TABLES = {
    'hku_base': 'version market stock stkweight historyfinancefield historyfinance stkfinance stocktypeinfo coderuletype block blockindex zh_bond10 holiday'.split(),
    'hku_data': 'day_k week_k month_k quarter_k halfyear_k year_k min_k min5_k min15_k min30_k min60_k hour2_k timeline transdata'.split(),
}
HASHES = {
    'day_k': '03eeee82499af5163af20976ec98745023d8dd259e60f38f802c92d2546a2ada',
    'min5_k': '2d3de670c948caef5a0804d65a9855c6ba67585c1cd224e854cbc76efb8cde52',
}


def docker(*args):
    return subprocess.check_output(['sudo', '-n', 'docker', *args], text=True, timeout=45).strip()


def scratch_pool_mount(out):
    # This image requested 512 scheduler threads on the 192-core host, exceeding
    # the container's 512-task budget once its other threads were counted.
    config = out / 'scratch-pool.xml'
    config.write_text('<clickhouse><background_schedule_pool_size replace="replace">16</background_schedule_pool_size></clickhouse>\n')
    config.chmod(0o644)
    return ['--mount', 'type=bind,source=' + str(config.resolve())
            + ',target=/etc/clickhouse-server/config.d/zz-probe-pool.xml,readonly']


def archived_log_tail(stream, filename):
    """Read only a regular log member, without extracting paths to disk."""
    stream.seek(0)
    with tarfile.open(fileobj=stream, mode='r:*') as archive:
        members = [m for m in archive.getmembers() if m.isfile() and Path(m.name).name == filename]
        if len(members) != 1:
            raise ValueError('Expected exactly one regular log file')
        member = members[0]
        with archive.extractfile(member) as log:
            log.seek(max(0, member.size - 24000))
            return log.read(24000).decode('utf-8', errors='replace')


def save_container_diagnostics(cid, out, passwords):
    """Collect bounded startup evidence before removal; never inspect Config.Env."""
    diagnostics = {}
    commands = {
        'state': ['inspect', cid, '--format', '{{json .State}}'],
        'startup-log': ['logs', '--tail', '160', cid],
    }
    for label, args in commands.items():
        try:
            result = subprocess.run(['sudo', '-n', 'docker', *args],
                                    capture_output=True, text=True, timeout=15)
            content = result.stdout + result.stderr
            for password in passwords:
                if password: content = content.replace(password, '[REDACTED]')
            content = content[-24000:]
            (out / ('container-' + label + '.txt')).write_text(content)
            diagnostics[label] = dict(exit_code=result.returncode, file='container-' + label + '.txt')
            print('\n=== Scratch container ' + label + ' ===\n' + content, flush=True)
        except Exception as exc:
            diagnostics[label] = dict(error=type(exc).__name__)
    # docker logs only includes entrypoint output in this image. docker cp works
    # on exited containers too; stream its tar to a temporary file, never extract.
    for filename in ('clickhouse-server.err.log', 'clickhouse-server.log'):
        try:
            with tempfile.TemporaryFile() as archive:
                result = subprocess.run(['sudo', '-n', 'docker', 'cp',
                    cid + ':/var/log/clickhouse-server/' + filename, '-'],
                    stdout=archive, stderr=subprocess.PIPE, timeout=15)
                if result.returncode:
                    raise RuntimeError('Container log copy failed')
                content = archived_log_tail(archive, filename)
            for password in passwords:
                if password: content = content.replace(password, '[REDACTED]')
            (out / filename).write_text(content)
            diagnostics[filename] = dict(file=filename)
            print('\n=== Scratch ' + filename + ' (tail) ===\n' + content, flush=True)
        except Exception as exc:
            diagnostics[filename] = dict(error=type(exc).__name__)
    return diagnostics


class Connection:
    def __init__(self, url, user, password, readonly):
        parsed = urllib.parse.urlsplit(url)
        if parsed.scheme not in ('http', 'https') or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
            raise ValueError('Unexpected endpoint')
        self.url, self.user, self.password, self.readonly = url, user, password, readonly

    def query(self, sql):
        if self.readonly and not sql.lstrip().upper().startswith('SELECT '):
            raise ValueError('Production connection only permits SELECT')
        settings = dict(max_threads=2, max_execution_time=20, max_memory_usage=268435456)
        if self.readonly:
            settings.update(readonly=1, max_rows_to_read=100000, max_result_rows=20000,
                            result_overflow_mode='throw')
        request = urllib.request.Request(self.url.rstrip('/') + '/?' + urllib.parse.urlencode(settings),
            data=sql.encode(), headers={'X-ClickHouse-User': self.user, 'X-ClickHouse-Key': self.password})
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(request, timeout=25) as response:
            return response.read().decode()

    def rows(self, sql):
        return [json.loads(line) for line in self.query(sql + ' FORMAT JSONEachRow').splitlines()]


def validate_candidate(table, content):
    if hashlib.sha256(content).hexdigest() != HASHES[table]:
        raise ValueError('Candidate hash mismatch: ' + table)
    rows = [json.loads(line) for line in content.splitlines()]
    expected = 3 if table == 'day_k' else 144
    keys = {(r['market'], r['code'], r['date']) for r in rows}
    if len(rows) != expected or len(keys) != expected:
        raise ValueError('Unexpected or duplicate candidates')
    for row in rows:
        if dt.datetime.fromtimestamp(row['date'], ZoneInfo('Asia/Shanghai')).date() != dt.date(2026, 9, 4):
            raise ValueError('Unexpected candidate date')
    return rows


def compare_client(expected, actual):
    def key(row):
        return row['table'], row['market'], row['code'], row['datetime']
    wanted = {}
    for table, rows in expected.items():
        for row in rows:
            stamp = dt.datetime.fromtimestamp(row['date'], ZoneInfo('Asia/Shanghai')).strftime('%Y-%m-%d %H:%M:%S')
            wanted[(table, row['market'], row['code'], stamp)] = row
    if len(actual) != len(wanted) or {key(r) for r in actual} != set(wanted):
        raise ValueError('Client timestamp, symbol or row-count mismatch')
    for row in actual:
        source = wanted[key(row)]
        for field, scale in [('open', 1000), ('high', 1000), ('low', 1000), ('close', 1000), ('amount', 10000), ('volume', 1000)]:
            if not math.isclose(row[field], source[field] / scale, rel_tol=1e-12, abs_tol=1e-9):
                raise ValueError('Client numeric mismatch: ' + str(key(row)) + ' ' + field)


WORKER = r'''
import json, sys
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
conn=param(dict(type='clickhouse',host=payload.get('host','127.0.0.1'),port=str(payload['port']),usr=payload.get('user','probe'),pwd=payload['password']))
preload=param({k:False for k in 'day week month quarter halfyear year min min5 min15 min30 min60 hour2 timeline trans'.split()})
settings=param(dict(tmpdir=payload['out'],datadir=payload['out'],load_history_finance=False,load_stock_weight=False,lazy_preload=False,use_shm_server=False))
symbols=payload.get('symbols',[['SH','600000'],['SZ','000001'],['BJ','920030']])
sm.init(conn,conn,conn,preload,settings,hku.StrategyContext([m.lower()+c for m,c in symbols]))
rows=[]
for table in payload.get('tables',['day_k','min5_k']):
    ktype={'day_k':hku.Query.DAY,'min_k':hku.Query.MIN,'min5_k':hku.Query.MIN5}[table]
    for market,code in symbols:
        stock=sm.get_stock(market.lower()+code)
        if stock.code != code: raise RuntimeError('Missing sample stock')
        q=hku.Query(hku.Datetime(payload.get('start',202609040000)),hku.Datetime(payload.get('end',202609050000)),ktype,hku.Query.NO_RECOVER)
        for r in stock.get_kdata(q):
            rows.append(dict(table=table,market=market,code=code,datetime=str(r.datetime),open=r.open,high=r.high,low=r.low,close=r.close,amount=r.amount,volume=r.volume))
Path(payload['out'],'client-rows.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2))
print('CLIENT_READ_ROWS',len(rows),flush=True)
'''


def main(first_batch=False):
    if os.name != 'posix' or not PYTHON.is_file():
        raise RuntimeError('Run on the Linux server with the activated client installed')
    subprocess.run(['sudo', '-n', 'true'], check=True)
    batch_evidence = None
    if first_batch:
        from first_batch_rehearsal import load_batch, check_live_target
        candidates, snapshot, batch_evidence = load_batch(BASE)
        expected = {'day_k': candidates}
    else:
        expected = {t: validate_candidate(t, (SAMPLE / (t + '-candidate.jsonl')).read_bytes()) for t in HASHES}
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    production = Connection(auth['url'], auth['usr'], auth['pwd'], True)
    if first_batch:
        check_live_target(production, snapshot)
    if docker('inspect', 'quant-clickhouse', '--format', '{{.Image}}') != IMAGE:
        raise RuntimeError('Existing image changed; inspect before testing')
    out = Path(tempfile.mkdtemp(prefix='qmt_isolated_roundtrip_', dir=BASE))
    password = secrets.token_hex(24)
    name = 'hikyuu-probe-' + secrets.token_hex(6)
    cid = None
    report = dict(status='STARTED', production_writes=False, storage_engine='Memory (scratch only)',
                  volume_business_unit='UNCONFIRMED', report_directory=str(out))
    if first_batch:
        report.update(storage_engine='day_k MergeTree; same columns/partition/order; scratch default disk/settings; other tables Memory',
                      batch_evidence=batch_evidence, volume_business_unit='client lots trial for equities')
    envfile = out / 'scratch.env'
    try:
        fd = os.open(envfile, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, 'w') as stream:
            stream.write('CLICKHOUSE_USER=probe\nCLICKHOUSE_PASSWORD=' + password + '\nCLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1\nTZ=Asia/Shanghai\n')
        # --cidfile allows cleanup even if docker start or output collection fails.
        cidfile = out / 'container.id'
        print('Starting isolated ClickHouse (2 CPUs / 4 GiB)', flush=True)
        docker('run', '-d', '--pull=never', '--name', name, '--cidfile', str(cidfile),
               '--label', 'hikyuu-migration-probe=true', '--cpus=2', '--memory=4g', '--memory-swap=4g',
               '--pids-limit=512', '--log-opt', 'max-size=10m', '--log-opt', 'max-file=1',
               '--env-file', str(envfile), *scratch_pool_mount(out),
               '-p', '127.0.0.1::8123', '-p', '127.0.0.1::9000', IMAGE)
        cid = cidfile.read_text().strip()
        envfile.unlink()
        ports = json.loads(docker('inspect', cid, '--format', '{{json .NetworkSettings.Ports}}'))
        for port in ('8123/tcp', '9000/tcp'):
            if len(ports[port]) != 1 or ports[port][0]['HostIp'] != '127.0.0.1':
                raise RuntimeError('Scratch port is not loopback-only')
        http_port = int(ports['8123/tcp'][0]['HostPort'])
        native_port = int(ports['9000/tcp'][0]['HostPort'])
        if http_port == 8123 or native_port == 9000:
            raise RuntimeError('Unexpected scratch port')
        scratch = Connection('http://127.0.0.1:' + str(http_port), 'probe', password, False)
        for attempt in range(30):
            try:
                info = scratch.rows('SELECT version() AS version, timezone() AS timezone')[0]
                break
            except (OSError, ValueError):
                if attempt == 29: raise
                time.sleep(1)
        if info['timezone'] != 'Asia/Shanghai':
            raise RuntimeError('Scratch timezone mismatch')
        pool = scratch.rows("SELECT name,value FROM system.server_settings WHERE name='background_schedule_pool_size'")
        if len(pool) != 1 or int(pool[0]['value']) != 16:
            raise RuntimeError('Scratch scheduler override not effective')
        report['background_schedule_pool_size'] = 16
        print('Scratch ready: background_schedule_pool_size=16', flush=True)
        report.update(server=info, container=name, ports=dict(http=http_port, native=native_port))
        schema = production.rows("SELECT database, table, name, type, position FROM system.columns WHERE database IN ('hku_base','hku_data') ORDER BY database, table, position")
        (out / 'source-columns.json').write_text(json.dumps(schema, ensure_ascii=False, indent=2))
        for database, tables in TABLES.items():
            scratch.query('CREATE DATABASE ' + database)
            for table in tables:
                columns = [c for c in schema if c['database'] == database and c['table'] == table]
                if not columns or any(not re.fullmatch(r'[A-Za-z_][A-Za-z_0-9]*', c['name']) for c in columns):
                    raise RuntimeError('Missing or unexpected columns: ' + table)
                definition = ','.join('`' + c['name'] + '` ' + c['type'] for c in columns)
                engine = 'MergeTree PARTITION BY market ORDER BY (market,code,date)' if first_batch and database == 'hku_data' and table == 'day_k' else 'Memory'
                scratch.query('CREATE TABLE ' + database + '.' + table + ' (' + definition + ') ENGINE=' + engine)
        for table in ('version', 'market', 'stock', 'stocktypeinfo', 'coderuletype', 'holiday', 'historyfinancefield'):
            data = production.query('SELECT * FROM hku_base.' + table + ' LIMIT 10001 FORMAT JSONEachRow')
            if len(data.splitlines()) > 10000:
                raise RuntimeError('Basic data exceeds probe limit')
            if data.strip(): scratch.query('INSERT INTO hku_base.' + table + ' FORMAT JSONEachRow\n' + data)
        print('Scratch schemas and basic data ready; inserting', sum(len(r) for r in expected.values()), 'candidates', flush=True)
        for table, rows in expected.items():
            scratch.query('INSERT INTO hku_data.' + table + ' FORMAT JSONEachRow\n' + '\n'.join(json.dumps(r) for r in rows))
            actual = scratch.rows('SELECT market,code,toUnixTimestamp(date) AS date,open,high,low,close,amount,volume FROM hku_data.' + table)
            for r in actual:
                for k in ('date', 'open', 'high', 'low', 'close', 'amount', 'volume'): r[k] = int(r[k])
            sortkey = lambda r: (r['market'], r['code'], r['date'])
            if sorted(actual, key=sortkey) != sorted(rows, key=sortkey):
                raise RuntimeError('SQL roundtrip mismatch: ' + table)
        timeout = 300 if first_batch else 90
        payload = dict(port=native_port, password=password, out=str(out))
        if first_batch:
            payload.update(symbols=[[r['market'],r['code']] for r in candidates],
                           tables=['day_k'],start=202403070000,end=202403080000)
            parts = scratch.rows("SELECT partition, sum(rows) AS rows FROM system.parts WHERE database='hku_data' AND table='day_k' AND active GROUP BY partition ORDER BY partition")
            if sum(int(r['rows']) for r in parts) != len(candidates):
                raise RuntimeError('MergeTree active part row count mismatch')
            report['merge_tree_parts'] = parts
        print('SQL roundtrip passed; native client timeout is', timeout, 'seconds', flush=True)
        worker = subprocess.run([str(PYTHON), '-c', WORKER],
            input=json.dumps(payload), capture_output=True, text=True, timeout=timeout)
        log = (worker.stdout + worker.stderr).replace(password, '[REDACTED]')
        (out / 'client.log').write_text(log)
        print(log, flush=True)
        if worker.returncode: raise RuntimeError('Client exited ' + str(worker.returncode))
        actual = json.loads((out / 'client-rows.json').read_text())
        compare_client(expected, actual)
        report.update(status='ENCODING_ROUNDTRIP_PASSED', rows=len(actual),
                      limitations='Not business-unit, corporate-action, production-engine, full-coverage or bulk-import acceptance.')
        if first_batch:
            report['limitations'] = 'First-day isolated MergeTree and client rehearsal only; scratch storage settings differ. No production import or full-history acceptance.'
    except Exception as exc:
        report.update(status='FAILED', error=str(exc).replace(password, '[REDACTED]').replace(auth['pwd'], '[REDACTED]') if auth['pwd'] else str(exc).replace(password, '[REDACTED]'))
        raise
    finally:
        envfile.unlink(missing_ok=True)
        idpath = out / 'container.id'
        if cid is None and idpath.exists(): cid = idpath.read_text().strip()
        if cid and re.fullmatch(r'[0-9a-f]{64}', cid):
            if report['status'] != 'ENCODING_ROUNDTRIP_PASSED':
                report['container_diagnostics'] = save_container_diagnostics(cid, out, [password, auth['pwd']])
            try:
                docker('rm', '-f', '-v', cid)
                report['scratch_removed'] = True
            except Exception:
                report['scratch_removed'] = False
                print('Cleanup failed; container retained: ' + cid, flush=True)
        (out / 'report.json').write_text(json.dumps(report, ensure_ascii=False, indent=2))
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
