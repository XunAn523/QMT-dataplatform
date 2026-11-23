"""Verify binary finance INSERT/readback in an isolated loopback ClickHouse."""
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import tempfile
import time
import uuid

from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from import_official_history_finance_file import (
    EXPECTED_DDL, check_schema, encode_rows, send_rowbinary,
    source_signature, target_signature,
)
from test_qmt_isolated import BASE, Connection, IMAGE, docker, scratch_pool_mount


def main():
    subprocess.run(['sudo', '-n', 'true'], check=True)
    if docker('inspect', 'quant-clickhouse', '--format', '{{.Image}}') != IMAGE:
        raise ValueError('Installed ClickHouse image changed')
    out = Path(tempfile.mkdtemp(prefix='history_finance_rowbinary_', dir=BASE))
    password = secrets.token_hex(24)
    name = 'hikyuu-finance-probe-' + secrets.token_hex(6)
    envfile = out / 'scratch.env'
    cidfile = out / 'container.id'
    cid = None
    report = dict(status='STARTED', production_writes=False, report_directory=str(out))
    try:
        fd = os.open(envfile, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, 'w') as stream:
            stream.write('CLICKHOUSE_USER=probe\nCLICKHOUSE_PASSWORD=' + password
                         + '\nCLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1\nTZ=Asia/Shanghai\n')
        docker('run', '-d', '--pull=never', '--name', name, '--cidfile', str(cidfile),
               '--label', 'hikyuu-migration-probe=true', '--cpus=2', '--memory=4g',
               '--memory-swap=4g', '--pids-limit=512', '--log-opt', 'max-size=10m',
               '--log-opt', 'max-file=1', '--env-file', str(envfile),
               *scratch_pool_mount(out), '-p', '127.0.0.1::8123', IMAGE)
        cid = cidfile.read_text().strip()
        envfile.unlink()
        ports = json.loads(docker('inspect', cid, '--format', '{{json .NetworkSettings.Ports}}'))
        mappings = ports['8123/tcp']
        if len(mappings) != 1 or mappings[0]['HostIp'] != '127.0.0.1':
            raise ValueError('Scratch HTTP endpoint is not loopback-only')
        port = int(mappings[0]['HostPort'])
        if port == 8123:
            raise ValueError('Unexpected scratch port')
        url = 'http://127.0.0.1:' + str(port)
        scratch = Connection(url, 'probe', password, False)
        for attempt in range(30):
            try:
                server = scratch.rows('SELECT version() AS version,timezone() AS timezone')[0]
                break
            except (OSError, ValueError):
                if attempt == 29:
                    raise
                time.sleep(1)
        if server['timezone'] != 'Asia/Shanghai':
            raise ValueError('Scratch timezone changed')
        scratch.query('CREATE DATABASE hku_base')
        scratch.query(EXPECTED_DDL)
        client = MinuteDB(dict(url=url, usr='probe', pwd=password))
        check_schema(client)
        rows = [(20240331, 'SH600000', 20240403, b'\x00\xff' * 65),
                (20240331, 'SH600000', 20240403, b'\x00\xff' * 65),
                (20240331, 'SH600000', 20240403, b'\xff\x00' * 65)]
        expected = source_signature(rows, 20240331)
        payload = encode_rows(rows, 20240331)
        send_rowbinary(client, payload, 'hikyuu-finance-probe-' + uuid.uuid4().hex)
        actual = target_signature(client, 20240331)
        if actual != expected:
            raise ValueError('RowBinary roundtrip changed binary values or multiplicity')
        report.update(status='ISOLATED_ROWBINARY_ROUNDTRIP_PASSED',
                      rows=sum(actual.values()), server=server, payload_bytes=len(payload),
                      limitations='Synthetic rows in scratch only; production table remains untouched')
    except Exception as exc:
        report.update(status='FAILED', error=str(exc).replace(password, '[REDACTED]'))
        raise
    finally:
        envfile.unlink(missing_ok=True)
        if cid is None and cidfile.exists():
            cid = cidfile.read_text().strip()
        if cid and re.fullmatch(r'[0-9a-f]{64}', cid):
            try:
                docker('rm', '-f', '-v', cid)
                report['scratch_removed'] = True
            except Exception:
                report['scratch_removed'] = False
                print('Scratch cleanup needs review:', cid, flush=True)
        durable_json(out / 'report.json', report)
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
