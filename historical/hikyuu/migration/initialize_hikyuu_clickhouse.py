"""Provision Hikyuu's own connection file; never write to ClickHouse."""
import argparse
import json
import os
from pathlib import Path
import stat
import subprocess
import tempfile

from hikyuu_clickhouse_auth import CONFIG, load_auth, validate_auth
from import_first_minute_day import MinuteDB
from prepare_hikyuu_daily_incremental import market_watermark


# Only the explicit one-time migration reads the existing service connection.
# The runtime reader never imports or executes this code.
EXISTING_CONNECTION = r'''
import json, pathlib, subprocess
pid=subprocess.check_output(['systemctl','show','qmt-kline-api.service',
                            '--property=MainPID','--value'],text=True).strip()
if not pid.isdigit() or int(pid)<=0:
    raise SystemExit('Existing connection service is not running')
env={}
for item in pathlib.Path('/proc/'+pid+'/environ').read_bytes().split(b'\0'):
    if b'=' in item:
        k,v=item.split(b'=',1)
        env[k.decode()]=v.decode()
password=env.get('CLICKHOUSE_PASSWORD','')
if not password and env.get('CREDENTIALS_DIRECTORY'):
    directory=pathlib.PurePosixPath(env['CREDENTIALS_DIRECTORY'])
    if not directory.is_absolute() or '..' in directory.parts:
        raise SystemExit('Invalid existing credential directory')
    path=pathlib.Path('/proc/'+pid+'/root')/str(directory).lstrip('/')/'clickhouse_password'
    try:
        password=path.read_text().rstrip('\r\n')
    except OSError:
        raise SystemExit('Existing ClickHouse credential unavailable') from None
if not password:
    raise SystemExit('Existing ClickHouse credential unavailable')
print(json.dumps(dict(url=env['CLICKHOUSE_URL'],usr=env['CLICKHOUSE_USER'],pwd=password)))
'''


def create_config(auth):
    parent = CONFIG.parent
    parent.mkdir(mode=0o755, parents=True, exist_ok=True)
    details = parent.lstat()
    if (not stat.S_ISDIR(details.st_mode) or details.st_uid != 0
            or details.st_gid != 0 or stat.S_IMODE(details.st_mode) & 0o022):
        raise ValueError('Hikyuu configuration directory ownership or permissions are unsafe')
    descriptor, name = tempfile.mkstemp(prefix='.clickhouse-', dir=parent)
    temporary = Path(name)
    try:
        with os.fdopen(descriptor, 'w', encoding='utf-8') as stream:
            json.dump(auth, stream)
            stream.write('\n')
            stream.flush()
            os.fsync(stream.fileno())
        # Publish atomically without replacing any existing configuration.
        os.link(temporary, CONFIG)
    finally:
        temporary.unlink()


def initialize(import_existing=False, source_config=None):
    created = False
    if CONFIG.exists():
        auth = load_auth()
    elif source_config is not None:
        auth = load_auth(source_config)
        created = True
    elif import_existing:
        auth = validate_auth(json.loads(subprocess.check_output(
            ['python3', '-c', EXISTING_CONNECTION], text=True)))
        created = True
    else:
        raise ValueError('Initialize Hikyuu connection with --import-existing-connection '
                         'or --from-file before deployment')
    values, _ = market_watermark(MinuteDB(auth))
    if created:
        create_config(auth)
        if load_auth() != auth:
            raise ValueError('Independent Hikyuu connection readback differs')
    return dict(
        status='HIKYUU_INDEPENDENT_CLICKHOUSE_CONNECTION_VERIFIED',
        production_writes=False, configuration_created=created,
        runtime_qmt_service_dependency=False, market_last_date=values)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument('--import-existing-connection', action='store_true')
    group.add_argument('--from-file', type=Path)
    args = parser.parse_args()
    try:
        if os.name != 'posix' or os.geteuid() != 0:
            raise ValueError('Run Hikyuu connection initialization with sudo')
        report = initialize(args.import_existing_connection, args.from_file)
    except Exception as exc:
        report = dict(status='HIKYUU_CLICKHOUSE_INITIALIZATION_STOPPED',
                      production_writes=False, error_type=type(exc).__name__)
        if isinstance(exc, ValueError):
            report['error'] = str(exc)
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
    return 0 if report['status'] == 'HIKYUU_INDEPENDENT_CLICKHOUSE_CONNECTION_VERIFIED' else 1


if __name__ == '__main__':
    raise SystemExit(main())
