"""Switch only the trade-record DSN; credentials remain on the Linux host."""
import argparse
import json
import os
from pathlib import Path
import stat
import subprocess
import tempfile
from urllib.parse import quote, urlsplit

import psycopg

CONFIG = Path('/data/projects/test_home/config/historical/qmt_trade_records/environment.env')
KEY = 'QMT_TRADE_RECORDS_POSTGRES_DSN='


def replace_dsn(content, password):
    lines = content.splitlines()
    entries = [line for line in lines if line.startswith(KEY)]
    if len(entries) != 1:
        raise ValueError('Expected exactly one trade-record DSN')
    old = urlsplit(entries[0][len(KEY):])
    if (old.hostname != '127.0.0.1' or old.port != 5432
            or old.path != '/qmt_trade_records'
            or old.username not in ('quant', 'qmt_trade_records')):
        raise ValueError('Unexpected connection target; refusing change')
    dsn = 'postgresql://quant:' + quote(password, safe='') + '@127.0.0.1:5432/qmt_trade_records'
    return '\n'.join(KEY + dsn if line.startswith(KEY) else line for line in lines) + '\n', dsn


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--confirm', choices=['USE_EXISTING_QUANT_ACCOUNT'], required=True)
    parser.add_argument('--remove-unused-role', action='store_true')
    args = parser.parse_args()
    if CONFIG.is_symlink() or stat.S_IMODE(CONFIG.stat().st_mode) != 0o600:
        raise ValueError('Configuration must be a regular mode-600 file')
    # Capture only this credential on the server, never forward its value.
    result = subprocess.run(['docker', 'exec', 'quant-postgres', 'printenv',
                             'POSTGRES_PASSWORD'], capture_output=True, text=True, timeout=20)
    if result.returncode or not result.stdout.strip():
        raise RuntimeError('Existing password unavailable; no configuration changed')
    content, dsn = replace_dsn(CONFIG.read_text(), result.stdout.rstrip('\n'))
    with psycopg.connect(dsn, connect_timeout=10) as connection:
        with connection.cursor() as cursor:
            cursor.execute('SELECT current_database(), current_user')
            if cursor.fetchone() != ('qmt_trade_records', 'quant'):
                raise ValueError('Unexpected database identity')
            cursor.execute('SELECT (SELECT count(*) FROM qmt_trade_records.orders), '
                           '(SELECT count(*) FROM qmt_trade_records.trades), '
                           '(SELECT count(*) FROM qmt_trade_records.import_runs)')
            counts = cursor.fetchone()
        fd, temporary = tempfile.mkstemp(prefix='.quant-config-', dir=CONFIG.parent)
        try:
            with os.fdopen(fd, 'w') as stream:
                stream.write(content)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, CONFIG)
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)
        print(json.dumps({'status': 'CONNECTION_SWITCHED', 'user': 'quant',
                          'database': 'qmt_trade_records', 'row_counts': counts}))
        # Only revoke this project's known grants. No DROP OWNED or CASCADE.
        if args.remove_unused_role:
            with connection.cursor() as cursor:
                cursor.execute("SELECT 1 FROM pg_roles WHERE rolname='qmt_trade_records'")
                if cursor.fetchone():
                    cursor.execute("SELECT count(*) FROM pg_stat_activity WHERE usename='qmt_trade_records'")
                    if cursor.fetchone()[0]:
                        raise RuntimeError('Dedicated role has active sessions; retaining it')
                    cursor.execute('REVOKE ALL ON qmt_trade_records.orders, '
                                   'qmt_trade_records.trades, qmt_trade_records.import_runs '
                                   'FROM qmt_trade_records')
                    cursor.execute('REVOKE ALL ON SCHEMA qmt_trade_records FROM qmt_trade_records')
                    cursor.execute('REVOKE ALL ON DATABASE qmt_trade_records FROM qmt_trade_records')
                    cursor.execute('DROP ROLE qmt_trade_records')
            connection.commit()
            print('UNUSED_ROLE_REMOVED=qmt_trade_records')


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        # Driver/DSN errors must not echo credentials.
        print('ACCOUNT_SWITCH_FAILED=' + type(exc).__name__)
        raise SystemExit(1)
