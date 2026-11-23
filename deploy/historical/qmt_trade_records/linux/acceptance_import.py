"""Run via SSH stdin in a uniquely named test database, never production tables."""
import json
from pathlib import Path
import re
import sys

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict

REPO = Path('/data/projects/test_home/data-platform')
sys.path.insert(0, str(REPO))
from historical.qmt_trade_records.importer.postgresql_importer import (
    discover_received, import_received_run,
)
from historical.qmt_trade_records.importer.linux_import_worker import process_incoming


def counts(connection):
    return connection.execute('SELECT (SELECT count(*) FROM qmt_trade_records.orders), '
                              '(SELECT count(*) FROM qmt_trade_records.trades), '
                              '(SELECT count(*) FROM qmt_trade_records.import_runs)').fetchone()


def main():
    token = sys.argv[1]
    if not re.fullmatch(r'e2e_[0-9]{8}T[0-9]{6}_[0-9a-f]{8}', token):
        raise ValueError('Invalid acceptance identifier')
    database = 'qmt_tr_test_' + token
    incoming = Path('/data/projects/test_home/acceptance/historical/qmt_trade_records') / token / 'incoming'
    ack_root = incoming.parent / 'acks'
    values = dict(line.split('=', 1) for line in Path(
        '/data/projects/test_home/config/historical/qmt_trade_records/environment.env'
    ).read_text().splitlines() if '=' in line)
    parameters = conninfo_to_dict(values['QMT_TRADE_RECORDS_POSTGRES_DSN'])
    if parameters['dbname'] != 'qmt_trade_records' or parameters['user'] != 'quant':
        raise ValueError('Unexpected production configuration')
    parameters['connect_timeout'] = '10'
    with psycopg.connect(**parameters, autocommit=True) as production:
        before = counts(production)
        production.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(database)))
        parameters['dbname'] = database
        with psycopg.connect(**parameters) as test:
            test.execute((REPO / 'historical/qmt_trade_records/migrations/postgresql/20260904_trade_records.sql').read_text())
            test.commit()
            test.execute((REPO / 'historical/qmt_trade_records/migrations/postgresql/20260907_fees.sql').read_text())
            # Synthetic accounts only, in the isolated acceptance database.
            for index in range(1, 5):
                test.execute(
                    "INSERT INTO qmt_trade_records.fee_rules SELECT %s, exchange_id, "
                    "security_type, direction, commission_rate, minimum_commission, "
                    "stamp_rate, transfer_rate, enabled FROM qmt_trade_records.fee_rules "
                    "WHERE account_id = '18886101811'", (f'SYNTHETIC_{index:02}',))
            test.commit()
            runs = discover_received(incoming)
            if len(runs) != 4:
                raise ValueError('Expected four synthetic batches')
            for run in runs:
                manifest = json.loads((run / 'manifest.json').read_text())
                if manifest['account_id'] not in [f'SYNTHETIC_{i:02}' for i in range(1, 5)]:
                    raise ValueError('Non-synthetic account rejected')
            first = [import_received_run(run, test, ack_root=ack_root) for run in runs]
            fee_totals = test.execute(
                'SELECT sum(commission), sum(stamp_tax), sum(transfer_fee) '
                'FROM qmt_trade_records.trades').fetchone()
            from decimal import Decimal
            if fee_totals != (Decimal('10.00'), Decimal('0.00'), Decimal('0.02')):
                raise ValueError('Recalculated fees mismatch')
            if test.execute("SELECT count(*) FROM qmt_trade_records.trades "
                            "WHERE raw_json ? 'm_dCommission'").fetchone()[0]:
                raise ValueError('Original commission leaked into raw_json')
            test.execute('UPDATE qmt_trade_records.fee_rules SET commission_rate = 0.01')
            test.commit()
            second = [import_received_run(run, test) for run in runs]
            if test.execute('SELECT sum(commission), sum(stamp_tax), sum(transfer_fee) '
                            'FROM qmt_trade_records.trades').fetchone() != fee_totals:
                raise ValueError('Replay recomputed fees after rate change')
            # Simulate interruption between ACK JSON and checksum publication.
            Path(first[0]['ack_path']).with_suffix('.sha256').write_text('interrupted\n')
            repaired = process_incoming(incoming, ack_root, lambda: psycopg.connect(**parameters))
            if repaired['status'] != 'PASS' or repaired['results'][0].get('action') != 'ALREADY_IMPORTED':
                raise ValueError('Committed ACK recovery failed')
            actual = counts(test)
            if actual != (2, 2, 4) or any(r['action'] != 'ALREADY_IMPORTED' for r in second):
                raise ValueError('Row counts or replay idempotency failed')
            totals = test.execute('SELECT sum(volume), sum(trade_amount) FROM qmt_trade_records.trades').fetchone()
            if totals != (200, 2050):
                raise ValueError('Trade aggregates mismatch')
        after = counts(production)
        if before != after:
            raise ValueError('Production row counts changed during acceptance')
    print(json.dumps({'status': 'REAL_DATABASE_ACCEPTANCE_PASS', 'test_database': database,
                      'test_root': str(incoming.parent), 'test_counts': actual,
                      'production_before': before, 'production_after': after,
                      'replay': 'ALREADY_IMPORTED', 'ack_recovery': 'PASS_NO_DUPLICATE_INSERT',
                      'imports': first}, ensure_ascii=False))


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        print('ACCEPTANCE_IMPORT_FAILED=' + type(exc).__name__)
        raise SystemExit(1)
