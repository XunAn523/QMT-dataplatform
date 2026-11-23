"""One-shot amount widening only. Never resumes historical imports."""
import argparse
from dataclasses import replace
import json
import os
from pathlib import Path
import time
import uuid
from decimal import Decimal

from ..contracts.common import atomic_json, read_json
from .clickhouse_daily_adapter import (
    HttpxClickHouseTransport, RAW_TABLES, RAW_COLUMNS, SingleWriterGuard, SingleWriterBusy,
)
from .current_state_adapter import SCHEMA_MARKER, key_expression
from .daily_clickhouse_import_cli import config_from_environment

OLD = 'Decimal(18, 6)'
NEW = 'Decimal(38, 16)'
MIGRATION = 'amount_decimal38_16_20260908_v1'


def compatibility_probe(transport):
    table = 'qmt_history_dev.qmt_amount_type_probe_' + uuid.uuid4().hex
    created = False
    try:
        transport.query_rows('CREATE TABLE ' + table +
            ' (id UInt8, amount Decimal(18,6)) ENGINE=MergeTree ORDER BY id', {})
        created = True
        transport.query_rows('INSERT INTO ' + table +
            " VALUES (1, '999999999999.999999'), (2, '0.000001')", {})
        transport.query_rows('ALTER TABLE ' + table + ' MODIFY COLUMN amount ' + NEW +
                             ' SETTINGS mutations_sync=0', {})
        wait_mutations(transport, table.split('.')[1])
        # Same decimal text serialization as the existing JSONEachRow importer.
        values = ['144502732.00000003', '179747150.64000002', '123.450000']
        transport.insert_rows(table, ['id','amount'],
            [dict(id=i+3,amount=Decimal(v)) for i,v in enumerate(values)],
            settings={'async_insert':0,'wait_for_async_insert':1})
        rows = transport.query_rows('SELECT id, toString(amount) AS amount FROM ' + table +
                                    ' ORDER BY id FORMAT JSONEachRow', {})
        expected = ['999999999999.999999','0.000001'] + values
        if len(rows) != 5 or any(int(r['id']) != i+1 or Decimal(r['amount']) != Decimal(v)
                                for i,(r,v) in enumerate(zip(rows,expected))):
            raise ValueError('live ClickHouse Decimal compatibility probe failed')
    finally:
        if created:
            transport.query_rows('DROP TABLE ' + table, {})


def same_rows_sql(left, right):
    columns = ', '.join('CAST(amount AS Decimal(38,16)) AS amount' if x == 'amount'
                        else '`' + x + '`' for x in RAW_COLUMNS)
    return ('WITH a AS (SELECT ' + columns + ' FROM ' + left + '), '
            'b AS (SELECT ' + columns + ' FROM ' + right + ') '
            'SELECT (SELECT count() FROM (SELECT * FROM a EXCEPT ALL SELECT * FROM b)) + '
            '(SELECT count() FROM (SELECT * FROM b EXCEPT ALL SELECT * FROM a)) AS differences '
            'FORMAT JSONEachRow')


def exact(transport, left, right):
    if int(transport.query_rows(same_rows_sql(left, right), {})[0]['differences']):
        raise ValueError('exact value comparison failed: ' + left)


def wait_mutations(transport, table, timeout=1800):
    started = time.monotonic()
    while True:
        rows = transport.query_rows('SELECT mutation_id, latest_fail_reason FROM system.mutations '
            'WHERE database=\'qmt_history_dev\' AND table={table:String} AND NOT is_done '
            'FORMAT JSONEachRow', {'table':table})
        if not rows:
            return
        if any(r['latest_fail_reason'] for r in rows):
            raise ValueError('mutation failed: ' + json.dumps(rows))
        if time.monotonic() - started > timeout:
            raise TimeoutError('mutation still running; do not restart backfill: ' + table)
        print(json.dumps({'stage':'WAITING_FOR_AMOUNT_MUTATION','table':table}), flush=True)
        time.sleep(5)


def run(config, transport, state_path, *, execute=False):
    if config.database != 'qmt_history_dev':
        raise ValueError('unexpected database')
    names = list(RAW_TABLES.values())
    with SingleWriterGuard(config.single_writer_lock_path):
        if config.single_writer_lock_path.with_suffix('.current-publication.json').exists():
            raise ValueError('unfinished DAILY/backfill partition publication; migration refused')
        tables = transport.query_rows('SELECT name, engine, comment, partition_key, sorting_key, primary_key '
            'FROM system.tables WHERE database=\'qmt_history_dev\' AND name IN {names:Array(String)} '
            'FORMAT JSONEachRow', {'names':names})
        if ({r['name'] for r in tables} != set(names) or len(tables) != 6 or any(
                r['engine'] != 'MergeTree' or r['comment'] != SCHEMA_MARKER or
                key_expression(r['partition_key']) != 'trade_date' or
                key_expression(r['sorting_key']) != 'symbol,adjustment,bar_time' or
                key_expression(r['primary_key']) != 'symbol,adjustment,bar_time' for r in tables)):
            raise ValueError('unexpected current-state table structure')
        columns = transport.query_rows('SELECT table, type FROM system.columns '
            "WHERE database='qmt_history_dev' AND name='amount' AND table IN {names:Array(String)} "
            'FORMAT JSONEachRow', {'names':names})
        types = {r['table']:r['type'] for r in columns}
        if set(types) != set(names) or any(t not in (OLD, NEW) for t in types.values()):
            raise ValueError('unexpected amount type')
        views = transport.query_rows("SELECT name FROM system.tables WHERE engine IN ('View','MaterializedView') "
            "AND (database='qmt_history_dev' OR position(create_table_query,'qmt_history_dev')>0) FORMAT JSONEachRow", {})
        if views:
            raise ValueError('views require migration review')
        state = read_json(state_path) if state_path.exists() else {
            'migration':MIGRATION, 'tables':{}, 'status':'PLANNED'}
        if state.get('migration') != MIGRATION:
            raise ValueError('migration journal identity differs')
        pending = transport.query_rows("SELECT table FROM system.mutations WHERE database='qmt_history_dev' "
            'AND NOT is_done FORMAT JSONEachRow', {})
        allowed = {n for n,s in state['tables'].items() if s.get('stage') in ('ALTER_REQUESTED','ALTER_COMPLETE')}
        if any(r['table'] not in allowed for r in pending):
            raise ValueError('unrelated mutation pending; retry after completion')
        if not execute:
            return {'status':'MIGRATION_PREFLIGHT_PASS', 'types':types,
                    'target':NEW, 'note':'No DDL executed; execution rechecks under DAILY lock.'}
        compatibility_probe(transport)
        for name in names:
            live = 'qmt_history_dev.' + name
            backup = live + '_amount_backup_20260908_v1'
            item = state['tables'].get(name)
            if item and item['stage'] == 'VERIFIED':
                if types[name] != NEW:
                    raise ValueError('previously verified type changed')
                continue
            if not item:
                if types[name] != OLD:
                    raise ValueError('wide column without this migration evidence')
                exists = transport.query_rows('EXISTS TABLE ' + backup + ' FORMAT JSONEachRow', {})
                if int(exists[0]['result']):
                    raise ValueError('backup exists without migration journal')
                item = {'stage':'BACKUP_CREATING', 'backup':backup}
                state['tables'][name] = item
                atomic_json(state_path, state)
                transport.query_rows('CREATE TABLE ' + backup + ' AS ' + live, {})
                transport.query_rows('INSERT INTO ' + backup + ' SELECT * FROM ' + live +
                                     ' SETTINGS async_insert=0', {})
                exact(transport, live, backup)
                item['stage'] = 'BACKUP_VERIFIED'
                atomic_json(state_path, state)
            if item.get('backup') != backup:
                raise ValueError('backup identity differs')
            if item['stage'] == 'BACKUP_CREATING':
                raise ValueError('interrupted backup copy requires review; no automatic deletion')
            # On recovery, reject drift since the backup (DAILY may have run).
            exact(transport, live, backup)
            if types[name] == OLD:
                item['stage'] = 'ALTER_REQUESTED'
                atomic_json(state_path, state)
                transport.query_rows('ALTER TABLE ' + live + ' MODIFY COLUMN amount ' + NEW +
                                     ' SETTINGS mutations_sync=0', {})
            wait_mutations(transport, name)
            after = transport.query_rows("SELECT type FROM system.columns WHERE database='qmt_history_dev' "
                "AND table={table:String} AND name='amount' FORMAT JSONEachRow", {'table':name})
            if len(after) != 1 or after[0]['type'] != NEW:
                raise ValueError('amount type verification failed')
            exact(transport, live, backup)
            item['stage'] = 'VERIFIED'
            atomic_json(state_path, state)
            print(json.dumps({'stage':'AMOUNT_TYPE_VERIFIED','table':name}), flush=True)
        state['status'] = 'SCHEMA_WIDENED_BACKFILL_REMAINS_PAUSED'
        atomic_json(state_path, state)
        return state


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute', action='store_true')
    parser.add_argument('--state', type=Path, required=True)
    args = parser.parse_args()
    config = replace(config_from_environment(os.environ), read_timeout=1800)
    transport = HttpxClickHouseTransport(config)
    try:
        result = run(config, transport, args.state, execute=args.execute)
        print(json.dumps(result), flush=True)
        return 0
    except SingleWriterBusy:
        print(json.dumps({'status':'WAITING_FOR_DAILY','note':'No migration started; rerun later.'}), flush=True)
        return 0
    except Exception as exc:
        message = str(exc)
        if config.password:
            message = message.replace(config.password,'[REDACTED]')
        print(json.dumps({'status':'MIGRATION_REQUIRES_REVIEW','error':message}), flush=True)
        return 1
    finally:
        transport.close()


if __name__ == '__main__':
    raise SystemExit(main())
