"""Check auth, official SDK startup and licensed reads in the daily sandbox."""
import configparser
import json
import os
from pathlib import Path
import subprocess
import sys
import uuid


ROOT = Path(__file__).resolve().parents[2]
SERVICE = ROOT / 'deploy/historical/hikyuu/linux/hikyuu-daily-incremental.service'
SUCCESS = 'HIKYUU_DAILY_SYSTEMD_RUNTIME_VERIFIED_NO_WRITES'
STOPPED = 'HIKYUU_DAILY_SYSTEMD_AUTH_CHECK_STOPPED_NO_WRITES'
SDK_IMPORTS = '''
import hikyuu.data.pytdx_to_clickhouse
from hikyuu.data.pytdx_weight_to_clickhouse import pytdx_import_weight_to_clickhouse
from hikyuu.data.pytdx_finance_to_clickhouse import pytdx_import_finance_to_clickhouse
'''
WORKER = r'''
import json, os, subprocess, sys, tempfile
from pathlib import Path
from urllib.error import HTTPError
sys.path.insert(0, __MIGRATION_ROOT__)
from hikyuu_daily_incremental import (
    CONTROL, auth_and_db, client_verify, enabled_periods, load_registry)
from hikyuu_clickhouse_auth import CONFIG
from prepare_hikyuu_daily_incremental import market_watermark
stage = 'database_auth'
output = None
try:
    auth, db = auth_and_db()
    values, _ = market_watermark(db)
    parent = CONTROL / 'runtime-checks'
    parent.mkdir(parents=True, exist_ok=True, mode=0o755)
    # The service's 0027 umask must not block the licensed account's traversal.
    os.chmod(parent, 0o755)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=parent))
    os.chmod(output, 0o755)
    stage = 'official_sdk_import'
    sdk = subprocess.run([sys.executable, '-c', __SDK_IMPORTS__],
                         text=True, capture_output=True, timeout=90)
    log = sdk.stdout + sdk.stderr
    if auth['pwd']:
        log = log.replace(auth['pwd'], '[REDACTED]')
    (output / 'official-sdk.log').write_text(log, encoding='utf-8')
    if sdk.returncode:
        raise ValueError('Official SDK startup failed')
    stage = 'licensed_client_read'
    samples = client_verify(db, auth, output, enabled_periods(load_registry()), None)
    stage = 'fund_daily_baseline'
    from hikyuu_fund_release import load_fund_release
    from hikyuu_fund_daily import accepted, assert_clear, fund_schema, metadata
    fund = load_fund_release()
    fund_progress = None
    if fund is not None:
        assert_clear()
        fund_schema(db, fund)
        metadata(db, fund)
        fund_progress = accepted(fund)['through']
except Exception as exc:
    report = dict(status=__STOPPED__, production_writes=False,
                  error_type=type(exc).__name__, check=stage)
    if output is not None:
        report['report_directory'] = str(output)
    if isinstance(exc, HTTPError):
        report['http_status'] = exc.code
    print(json.dumps(report), flush=True)
    raise SystemExit(1)
print(json.dumps(dict(status=__SUCCESS__, production_writes=False,
                      runtime_qmt_service_dependency=False,
                      official_sdk_import='VERIFIED', client_sample_rows=samples,
                      fund_daily_baseline=fund_progress,
                      connection_config=str(CONFIG), market_last_date=values,
                      report_directory=str(output))), flush=True)
'''


def sandbox_properties():
    """Read the candidate unit so this probe cannot silently drift from it."""
    config = configparser.ConfigParser(interpolation=None)
    config.optionxform = str
    config.read(SERVICE, encoding='utf-8')
    names = ('User', 'Group', 'WorkingDirectory', 'PrivateTmp', 'ProtectSystem',
             'ProtectHome', 'ReadWritePaths', 'UMask')
    properties = {name: config['Service'][name] for name in names}
    if (properties['User'] != 'root' or properties['Group'] != 'root'
            or properties['PrivateTmp'] != 'true'
            or properties['ProtectSystem'] != 'strict'
            or properties['ProtectHome'] != 'read-only'):
        raise ValueError('Daily service sandbox protections changed')
    return properties


def check_sdk_paths(properties):
    import pwd
    writable = properties['ReadWritePaths'].split()
    for name in ('root', 'xuanling'):
        path = Path(pwd.getpwnam(name).pw_dir) / '.hikyuu'
        if str(path) not in writable or not path.is_dir():
            raise ValueError('SDK runtime directory is missing or not writable in '
                             'the candidate service: ' + str(path))


def verify():
    properties = sandbox_properties()
    check_sdk_paths(properties)
    worker = (WORKER.replace('__MIGRATION_ROOT__', repr(str(
        ROOT / 'historical/hikyuu/migration')))
        .replace('__SDK_IMPORTS__', repr(SDK_IMPORTS))
        .replace('__SUCCESS__', repr(SUCCESS))
        .replace('__STOPPED__', repr(STOPPED)))
    result = subprocess.run([
        'systemd-run', '--quiet', '--wait', '--pipe', '--collect',
        '--unit=hikyuu-daily-auth-check-' + uuid.uuid4().hex,
        *['--property=' + key + '=' + value for key, value in properties.items()],
        '--property=RuntimeMaxSec=900',
        # A harmless credential creates the same private /run/credentials mount
        # as the production unit without reading or sending its WeCom secret.
        '--property=LoadCredential=namespace_check:/etc/hostname',
        '--setenv=PYTHONDONTWRITEBYTECODE=1',
        sys.executable, '-c', worker,
    ], text=True, capture_output=True, timeout=930)
    try:
        report = json.loads(result.stdout)
    except (ValueError, TypeError):
        raise ValueError('Isolated systemd auth check returned no JSON report') from None
    if (result.returncode or report.get('status') != SUCCESS
            or report.get('production_writes') is not False):
        raise ValueError('Isolated systemd auth check failed: '
                         + str(report.get('error_type', 'unknown'))
                         + ' HTTP=' + str(report.get('http_status', 'n/a'))
                         + ' check=' + str(report.get('check', 'unknown'))
                         + ' report=' + str(report.get('report_directory', 'none')))
    if (report.get('official_sdk_import') != 'VERIFIED'
            or int(report.get('client_sample_rows', 0)) != 60):
        raise ValueError('SDK startup or ten-period client verification is incomplete')
    values = report.get('market_last_date', {})
    if set(values) != {'BJ', 'SH', 'SZ'} or len(set(values.values())) != 1:
        raise ValueError('Isolated systemd auth check returned invalid watermarks')
    return report


def main():
    try:
        if os.name != 'posix' or os.geteuid() != 0:
            raise ValueError('Run this read-only auth check with sudo')
        report = verify()
    except Exception as exc:
        report = dict(status=STOPPED, production_writes=False,
                      error_type=type(exc).__name__, error=str(exc))
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
    return 0 if report['status'] == SUCCESS else 1


if __name__ == '__main__':
    raise SystemExit(main())
