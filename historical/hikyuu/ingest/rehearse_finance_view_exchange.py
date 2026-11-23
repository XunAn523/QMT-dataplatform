"""Rehearse actual history-finance view definitions in an isolated ClickHouse."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import sys
import tempfile
import time
from urllib.error import HTTPError

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db
from test_qmt_isolated import Connection, docker, scratch_pool_mount

BASE = ROOT / 'artifacts/historical/hikyuu/storage_migration_inventory'
VIEWS = ('historyfinance_v', 'historyfinance_wide')


def control_ddl(ddl, name):
    if name not in VIEWS:
        raise ValueError('Unexpected view name')
    start = (r'^CREATE\s+VIEW\s+`?hku_base`?\s*\.\s*`?' + re.escape(name) +
             r'`?(?=\s|\()')
    result, renamed = re.subn(start, 'CREATE VIEW hku_base.' + name + '_control', ddl,
                              count=1, flags=re.I)
    source = r'(?<![A-Za-z0-9_])`?hku_base`?\s*\.\s*`?historyfinance`?(?![A-Za-z0-9_])'
    result, replaced = re.subn(source, 'hku_base.finance_candidate', result, flags=re.I)
    if renamed != 1 or replaced < 1:
        raise ValueError('Could not safely construct view control')
    return result


def digest_result(connection, view):
    data = connection.query('SELECT * FROM hku_base.' + view + ' LIMIT 1 FORMAT JSONEachRow')
    if len(data.splitlines()) != 1:
        raise ValueError('View did not return exactly one marker row: ' + view)
    json.loads(data)
    return hashlib.sha256(data.encode('utf-8')).hexdigest()


def verify_transition(before, control, after, restored):
    if before == control or after != control or restored != before:
        raise ValueError('View did not follow the active table name through exchange and rollback')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--view-report', required=True, type=Path)
    args = parser.parse_args()
    if os.name != 'posix' or os.geteuid() != 0:
        raise ValueError('Run as root on Linux')
    report_path = args.view_report.resolve(strict=True)
    if BASE.resolve() not in report_path.parents:
        raise ValueError('Unexpected view report location')
    report_bytes = report_path.read_bytes()
    captured = json.loads(report_bytes)
    saved = {row['name']: row for row in captured}
    if set(saved) != {'historyfinance', *VIEWS} or len(saved) != len(captured):
        raise ValueError('Unexpected view inventory')
    auth, production = auth_and_db()
    current = production.rows("SELECT name,engine,uuid,create_table_query FROM system.tables "
                              "WHERE database='hku_base' AND name IN "
                              "('historyfinance','historyfinance_v','historyfinance_wide') ORDER BY name")
    if {r['name']: r for r in current} != saved:
        raise ValueError('Production table or view definitions changed since capture')
    source_ddl = saved['historyfinance']['create_table_query']
    source_prefix = 'CREATE TABLE hku_base.historyfinance '
    if saved['historyfinance']['engine'] != 'MergeTree' or not source_ddl.startswith(source_prefix):
        raise ValueError('Unexpected historyfinance table definition')
    candidate_ddl = 'CREATE TABLE hku_base.finance_candidate ' + source_ddl[len(source_prefix):]
    if re.search(r"\b(?:disk|storage_policy)\s*=", source_ddl, re.I):
        raise ValueError('Production table DDL requires an unconfigured scratch storage policy')
    for name in VIEWS:
        if saved[name]['engine'] != 'View':
            raise ValueError('Unexpected view engine')
        control_ddl(saved[name]['create_table_query'], name)
    out = Path(tempfile.mkdtemp(prefix='finance_view_rehearsal_', dir=BASE))
    password = secrets.token_hex(24)
    container_name = 'hikyuu-finance-view-probe-' + secrets.token_hex(6)
    envfile, cidfile = out / 'scratch.env', out / 'container.id'
    cid = None
    result = dict(status='STARTED', production_writes=False, scratch_removed=False,
                  view_report_sha256=hashlib.sha256(report_bytes).hexdigest())
    try:
        image = docker('inspect', 'quant-clickhouse', '--format', '{{.Image}}')
        if not re.fullmatch(r'sha256:[0-9a-f]{64}', image):
            raise ValueError('Unexpected production image identity')
        with os.fdopen(os.open(envfile, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
            stream.write('CLICKHOUSE_USER=probe\nCLICKHOUSE_PASSWORD=' + password +
                         '\nCLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1\nTZ=Asia/Shanghai\n')
        docker('run', '-d', '--pull=never', '--name', container_name, '--cidfile', str(cidfile),
               '--label', 'hikyuu-finance-view-probe=true', '--cpus=2', '--memory=4g',
               '--memory-swap=4g', '--pids-limit=512', '--log-opt', 'max-size=10m',
               '--log-opt', 'max-file=1', '--env-file', str(envfile), *scratch_pool_mount(out),
               '-p', '127.0.0.1::8123', image)
        cid = cidfile.read_text().strip()
        if not re.fullmatch(r'[0-9a-f]{64}', cid):
            raise ValueError('Invalid scratch container identity')
        envfile.unlink()
        ports = json.loads(docker('inspect', cid, '--format', '{{json .NetworkSettings.Ports}}'))
        bindings = ports['8123/tcp']
        if len(bindings) != 1 or bindings[0]['HostIp'] != '127.0.0.1':
            raise ValueError('Scratch endpoint is not loopback-only')
        port = int(bindings[0]['HostPort'])
        if port == 8123:
            raise ValueError('Scratch endpoint overlaps production')
        scratch = Connection('http://127.0.0.1:' + str(port), 'probe', password, False)
        for attempt in range(30):
            try:
                server = scratch.rows('SELECT version() AS version, timezone() AS timezone')[0]
                break
            except (OSError, ValueError):
                if attempt == 29:
                    raise
                time.sleep(1)
        if server['timezone'] != 'Asia/Shanghai':
            raise ValueError('Scratch timezone differs')
        scratch.query('CREATE DATABASE hku_base ENGINE=Atomic')
        scratch.query(source_ddl)
        scratch.query(candidate_ddl)
        scratch.query("INSERT INTO hku_base.historyfinance (market,code,report_date,`values`,file_date) "
                      "SELECT 'SH','999997',20260930,unhex(repeat('00',2400)),20260930")
        scratch.query("INSERT INTO hku_base.finance_candidate (market,code,report_date,`values`,file_date) "
                      "SELECT 'SZ','999998',20260930,unhex(repeat('0000803F',600)),20260930")
        for name in VIEWS:
            scratch.query(saved[name]['create_table_query'])
            scratch.query(control_ddl(saved[name]['create_table_query'], name))
        before = {name: digest_result(scratch, name) for name in VIEWS}
        control = {name: digest_result(scratch, name + '_control') for name in VIEWS}
        scratch.query('EXCHANGE TABLES hku_base.historyfinance AND hku_base.finance_candidate')
        after = {name: digest_result(scratch, name) for name in VIEWS}
        scratch.query('EXCHANGE TABLES hku_base.historyfinance AND hku_base.finance_candidate')
        restored = {name: digest_result(scratch, name) for name in VIEWS}
        for name in VIEWS:
            verify_transition(before[name], control[name], after[name], restored[name])
        latest = production.rows("SELECT name,engine,uuid,create_table_query FROM system.tables "
                                 "WHERE database='hku_base' AND name IN "
                                 "('historyfinance','historyfinance_v','historyfinance_wide') ORDER BY name")
        if {r['name']: r for r in latest} != saved:
            raise ValueError('Production definitions changed during rehearsal')
        result.update(status='FINANCE_VIEW_EXCHANGE_REHEARSAL_PASSED', image=image, server=server,
                      views=list(VIEWS), before=before, candidate_control=control,
                      after_exchange=after, after_rollback=restored,
                      limitations=['Isolated synthetic marker rows, not a production exchange',
                                   'Production copy and writers need fresh verification before cutover'])
    except Exception as exc:
        detail = exc.read(1500).decode('utf-8', errors='replace') if isinstance(exc, HTTPError) else str(exc)
        detail = detail.replace(password, '[REDACTED]')
        if auth['pwd']:
            detail = detail.replace(auth['pwd'], '[REDACTED]')
        result.update(status='FINANCE_VIEW_EXCHANGE_REHEARSAL_FAILED', error_type=type(exc).__name__,
                      error=detail)
    finally:
        envfile.unlink(missing_ok=True)
        if cid is None and cidfile.exists():
            cid = cidfile.read_text().strip()
        if cid and re.fullmatch(r'[0-9a-f]{64}', cid):
            try:
                label = docker('inspect', cid, '--format', '{{index .Config.Labels "hikyuu-finance-view-probe"}}')
                name = docker('inspect', cid, '--format', '{{.Name}}')
                if label != 'true' or name != '/' + container_name:
                    raise ValueError('Scratch container identity does not match')
                docker('rm', '-f', '-v', cid)
                result['scratch_removed'] = True
            except Exception as exc:
                result['cleanup_error'] = type(exc).__name__
        (out / 'report.json').write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding='utf-8')
    print(json.dumps(dict(status=result['status'], production_writes=False,
                          scratch_removed=result['scratch_removed'], views=result.get('views'),
                          error=result.get('error'), report=str(out / 'report.json')),
                     ensure_ascii=False), flush=True)
    if result['status'] != 'FINANCE_VIEW_EXCHANGE_REHEARSAL_PASSED' or not result['scratch_removed']:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
