"""Explicit one-time provisioning of a new, isolated database and importer role."""
import argparse
import os
from pathlib import Path
import secrets
import subprocess
from urllib.parse import quote


ROOT = Path('/data/projects/test_home/data-platform')
CONFIG = Path('/data/projects/test_home/config/historical/qmt_trade_records/environment.env')


def sql(statement, database='postgres'):
    result = subprocess.run(
        ['docker', 'exec', '-i', 'quant-postgres', 'psql', '-X', '-w',
         '-U', 'quant', '-d', database, '-v', 'ON_ERROR_STOP=1', '-At'],
        input=statement, text=True, capture_output=True, timeout=60,
    )
    if result.returncode:
        # SQL errors may echo password-bearing statements; never emit them.
        raise RuntimeError('PostgreSQL provisioning step failed; no SQL or credentials emitted')
    return result.stdout.strip()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--confirm', choices=['CREATE_NEW_QMT_TRADE_RECORDS_DATABASE'], required=True)
    parser.parse_args()
    if CONFIG.exists():
        raise RuntimeError('Configuration already exists; refusing overwrite')
    existing = sql("SELECT datname FROM pg_database WHERE datname='qmt_trade_records'; SELECT rolname FROM pg_roles WHERE rolname='qmt_trade_records';")
    if existing:
        raise RuntimeError('Database or role already exists; refusing provisioning')
    migration = (ROOT / 'historical/qmt_trade_records/migrations/postgresql/20260904_trade_records.sql').read_text()
    password = secrets.token_urlsafe(36)
    CONFIG.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    # Reserve configuration before DDL so failed provisioning retains recovery material.
    fd = os.open(CONFIG, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'w') as stream:
        stream.write('QMT_TRADE_RECORDS_REPOSITORY_ROOT=' + str(ROOT) + '\n')
        stream.write('QMT_TRADE_RECORDS_VENV=' + str(ROOT / 'historical/qmt_trade_records/.venv-linux') + '\n')
        stream.write('QMT_TRADE_RECORDS_INCOMING_ROOT=/data/projects/test_home/deliveries/historical/qmt_trade_records\n')
        stream.write('QMT_TRADE_RECORDS_ACK_ROOT=/data/projects/test_home/acks/historical/qmt_trade_records\n')
        stream.write('QMT_TRADE_RECORDS_POSTGRES_DSN=postgresql://qmt_trade_records:' + quote(password, safe='') + '@127.0.0.1:5432/qmt_trade_records\n')
        stream.flush()
        os.fsync(stream.fileno())
    sql("CREATE ROLE qmt_trade_records LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD '" + password + "';")
    sql('CREATE DATABASE qmt_trade_records OWNER quant;')
    sql('REVOKE ALL ON DATABASE qmt_trade_records FROM PUBLIC; GRANT CONNECT ON DATABASE qmt_trade_records TO qmt_trade_records;')
    sql('BEGIN; REVOKE CREATE ON SCHEMA public FROM PUBLIC;\n' + migration + '\n'
        'GRANT USAGE ON SCHEMA qmt_trade_records TO qmt_trade_records; '
        'GRANT SELECT, INSERT, UPDATE ON qmt_trade_records.orders, qmt_trade_records.trades TO qmt_trade_records; '
        'GRANT SELECT, INSERT, UPDATE ON qmt_trade_records.import_runs TO qmt_trade_records; COMMIT;', 'qmt_trade_records')
    sql((ROOT / 'historical/qmt_trade_records/migrations/postgresql/20260907_fees.sql').read_text(),
        'qmt_trade_records')
    sql('GRANT SELECT ON qmt_trade_records.fee_rules TO qmt_trade_records;', 'qmt_trade_records')
    print('DATABASE_PROVISIONED=qmt_trade_records')
    print('CONFIGURATION=' + str(CONFIG))


if __name__ == '__main__':
    main()
