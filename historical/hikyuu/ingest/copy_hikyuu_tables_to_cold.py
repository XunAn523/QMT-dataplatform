"""Copy pinned Hikyuu tables to cold disk without exchanging or dropping anything."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db, durable_json

BASE = ROOT / 'artifacts/historical/hikyuu/storage_migration_inventory'
BASE_NAMES = 'stock market stocktypeinfo coderuletype stkweight stkfinance historyfinance historyfinancefield version'.split()
DATA_NAMES = 'day_k min_k min5_k min15_k min30_k min60_k week_k month_k quarter_k halfyear_k year_k hour2_k timeline transdata'.split()
TARGETS = [('hku_data', name) for name in DATA_NAMES] + [('hku_base', name) for name in BASE_NAMES]
KEY_FIELDS = ('uuid', 'engine', 'engine_full', 'partition_key', 'sorting_key', 'create_table_query')


def sql_ident(name):
    if not re.fullmatch(r'[A-Za-z_][A-Za-z_0-9]*', name):
        raise ValueError('Unexpected SQL identifier')
    return '`' + name + '`'


def make_copy_ddl(source, target):
    database, name = source['database'], source['name']
    sql_ident(database); sql_ident(name); sql_ident(target)
    if (database, name) not in TARGETS or source['engine'] != 'MergeTree':
        raise ValueError('Unapproved source or engine')
    prefix = 'CREATE TABLE ' + database + '.' + name + ' '
    ddl = source['create_table_query']
    if not ddl.startswith(prefix) or ' ENGINE = ' not in ddl:
        raise ValueError('Unexpected source CREATE syntax')
    definition, engine = ddl.split(' ENGINE = ', 1)
    if not engine.startswith('MergeTree ') and engine.strip() != 'MergeTree':
        raise ValueError('Unexpected source engine definition')
    if re.search(r"\b(?:disk|storage_policy)\s*=", engine, re.I):
        raise ValueError('Source already has an explicit storage setting')
    definition = 'CREATE TABLE ' + database + '.' + target + ' ' + definition[len(prefix):]
    setting = ", disk = 'cold_hdd'" if re.search(r'\bSETTINGS\b', engine, re.I) else " SETTINGS disk = 'cold_hdd'"
    return definition + ' ENGINE = ' + engine.rstrip().rstrip(';') + setting


def check_contract(pinned, live):
    if any(str(pinned.get(k)) != str(live.get(k)) for k in KEY_FIELDS):
        raise ValueError('Source identity or structure changed since schema capture')


def check_contents(before, after, copied, source_columns, target_columns, paths, parts):
    if before != after or before != copied:
        raise ValueError('Source changed or copy fingerprint differs')
    if source_columns != target_columns:
        raise ValueError('Copy columns differ from source')
    if not paths or any(not p.startswith('/cold/clickhouse/store/') for p in paths):
        raise ValueError('Copy table path is not on cold_hdd')
    if any(p['disk_name'] != 'cold_hdd' for p in parts):
        raise ValueError('Some copy parts are not on cold_hdd')
    if int(copied['rows']) != sum(int(p['rows']) for p in parts):
        raise ValueError('Copy part row count differs from query')


class CopyDB:
    def __init__(self, auth):
        self.auth = auth
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def request(self, sql, *, write=False, query_id=None):
        if not write and not sql.startswith('SELECT '):
            raise ValueError('Readonly query must start with SELECT')
        settings = dict(max_threads=4, max_execution_time=7200, max_memory_usage=8589934592,
                        max_rows_to_read=3000000000, max_result_rows=20000,
                        result_overflow_mode='throw', wait_end_of_query=1)
        if write:
            settings.update(query_id=query_id, async_insert=0)
        else:
            settings['readonly'] = 1
            sql += ' FORMAT JSONEachRow'
        request = urllib.request.Request(self.auth['url'].rstrip('/') + '/?' + urllib.parse.urlencode(settings),
            data=sql.encode(), headers={'X-ClickHouse-User': self.auth['usr'], 'X-ClickHouse-Key': self.auth['pwd']})
        try:
            with self.opener.open(request, timeout=7500) as response:
                return response.read().decode()
        except urllib.error.HTTPError as exc:
            details = exc.read(3000).decode('utf-8', errors='replace')
            if self.auth['pwd']:
                details = details.replace(self.auth['pwd'], '[REDACTED]')
            raise RuntimeError('ClickHouse HTTP ' + str(exc.code) + ': ' + details) from None

    def rows(self, sql):
        return [json.loads(line) for line in self.request(sql).splitlines()]


def table_info(db, database, name):
    rows = db.rows("SELECT database,name,engine,uuid,engine_full,partition_key,sorting_key,primary_key,"
                   "data_paths,create_table_query FROM system.tables WHERE database='" + database + "' AND name='" + name + "'")
    if len(rows) != 1:
        raise ValueError('Expected one table: ' + database + '.' + name)
    return rows[0]


def table_columns(db, database, name):
    return db.rows("SELECT name,type,default_kind,default_expression,compression_codec FROM system.columns "
                   "WHERE database='" + database + "' AND `table`='" + name + "' ORDER BY position")


def table_parts(db, database, name):
    return db.rows("SELECT disk_name,sum(rows) AS rows,sum(bytes_on_disk) AS bytes FROM system.parts "
                   "WHERE active=1 AND database='" + database + "' AND `table`='" + name + "' GROUP BY disk_name ORDER BY disk_name")


def fingerprint(db, database, name, columns):
    fields = [sql_ident(c['name']) for c in columns if c['default_kind'] not in ('ALIAS', 'EPHEMERAL')]
    if not fields:
        raise ValueError('Table has no stored columns')
    row = 'tuple(' + ','.join(fields) + ')'
    return db.rows('SELECT count() AS rows,toString(sum(toUInt128(cityHash64(' + row + ')))) AS city_sum,'
                   'toString(sum(toUInt128(sipHash64(' + row + ')))) AS sip_sum FROM ' +
                   sql_ident(database) + '.' + sql_ident(name))[0]


def no_mutation(db, database, name):
    if db.rows("SELECT mutation_id FROM system.mutations WHERE is_done=0 AND database='" + database + "' AND `table`='" + name + "'"):
        raise ValueError('Unfinished source or candidate mutation')


def copy_one(db, pinned, run_root):
    database, name = pinned['database'], pinned['name']
    target = name + '_cold_copy_20261102'
    directory = run_root / (database + '.' + name)
    state_path = directory / 'state.json'
    live = table_info(db, database, name)
    check_contract(pinned, live)
    cols = table_columns(db, database, name)
    if not cols:
        raise ValueError('Source columns missing')
    ddl = make_copy_ddl(pinned, target)
    no_mutation(db, database, name)
    if state_path.exists():
        previous = json.loads(state_path.read_text(encoding='utf-8'))
        if previous.get('status') != 'COLD_COPY_FINGERPRINT_VERIFIED':
            raise ValueError('Previous attempt incomplete; inspect state and do not retry')
        current = table_info(db, database, target)
        if str(current['uuid']) != str(previous['target_uuid']):
            raise ValueError('Previously verified copy identity changed')
        return dict(table=database + '.' + name, status='ALREADY_VERIFIED_SNAPSHOT', rows=previous['copy']['rows'])
    if db.rows("SELECT name FROM system.tables WHERE database='" + database + "' AND name='" + target + "'"):
        raise ValueError('Untracked target already exists; inspect, do not overwrite')
    disk = db.rows("SELECT name,path,unreserved_space FROM system.disks WHERE name='cold_hdd'")
    parts = table_parts(db, database, name)
    bytes_needed = sum(int(x['bytes']) for x in parts)
    if (len(disk) != 1 or disk[0]['path'] != '/cold/clickhouse/store/' or
            int(disk[0]['unreserved_space']) < 10 * 1024**3 + bytes_needed * 3 // 2):
        raise ValueError('Cold disk path or available space is unsafe')
    directory.mkdir(parents=True, exist_ok=False)
    state = dict(status='PREFLIGHT', source=live, target=database + '.' + target,
                 production_table_written=False, switched=False, deleted=False)
    durable_json(state_path, state)
    try:
        print(json.dumps(dict(event='COPY_START', table=database + '.' + name,
                              source_gib=round(bytes_needed / 1024**3, 2))), flush=True)
        before = fingerprint(db, database, name, cols)
        state.update(status='CREATE_REQUESTED', source_before=before, create_id='cold-create-' + uuid.uuid4().hex)
        durable_json(state_path, state)
        db.request(ddl, write=True, query_id=state['create_id'])
        insertable = [sql_ident(c['name']) for c in cols if c['default_kind'] not in ('ALIAS', 'MATERIALIZED', 'EPHEMERAL')]
        if not insertable:
            raise ValueError('No insertable columns')
        fields = ','.join(insertable)
        state.update(status='INSERT_REQUESTED', insert_id='cold-insert-' + uuid.uuid4().hex)
        durable_json(state_path, state)
        db.request('INSERT INTO ' + sql_ident(database) + '.' + sql_ident(target) + ' (' + fields + ') SELECT ' + fields +
                   ' FROM ' + sql_ident(database) + '.' + sql_ident(name), write=True, query_id=state['insert_id'])
        candidate = table_info(db, database, target)
        if candidate['engine'] != live['engine'] or any(candidate[k] != live[k] for k in ('partition_key', 'sorting_key', 'primary_key')):
            raise ValueError('Copy engine or keys differ')
        copy_cols = table_columns(db, database, target)
        copy_parts = table_parts(db, database, target)
        copied = fingerprint(db, database, target, copy_cols)
        after = fingerprint(db, database, name, cols)
        check_contract(pinned, table_info(db, database, name))
        no_mutation(db, database, name); no_mutation(db, database, target)
        check_contents(before, after, copied, cols, copy_cols, candidate['data_paths'], copy_parts)
        state.update(status='COLD_COPY_FINGERPRINT_VERIFIED', source_after=after, copy=copied,
                     target_uuid=candidate['uuid'], copy_parts=copy_parts,
                     limitations=['Hash comparison is probabilistic', 'Snapshot is not automatically synchronized'])
        durable_json(state_path, state)
        return dict(table=database + '.' + name, status=state['status'], rows=copied['rows'])
    except Exception as exc:
        state.update(error_type=type(exc).__name__, error=str(exc), do_not_retry=True)
        durable_json(state_path, state)
        print(json.dumps(dict(event='COPY_STOPPED_REVIEW_REQUIRED', table=database + '.' + name,
                              phase=state['status'], error=str(exc), state=str(state_path))), flush=True)
        raise


def main():
    import fcntl
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--schema-report', required=True, type=Path)
    args = parser.parse_args()
    if os.name != 'posix' or os.geteuid() != 0:
        raise ValueError('Run as root on Linux')
    schema_path = args.schema_report.resolve(strict=True)
    if BASE.resolve() not in schema_path.parents:
        raise ValueError('Unexpected report location')
    raw = schema_path.read_bytes()
    schema = json.loads(raw)
    if schema.get('status') != 'HIKYUU_SCHEMA_CAPTURED_NO_WRITES' or schema.get('production_writes') is not False:
        raise ValueError('Unexpected schema report')
    by_key = {(r['database'], r['name']): r for r in schema['candidate_tables']}
    if set(by_key) != set(TARGETS) or len(by_key) != len(schema['candidate_tables']):
        raise ValueError('Unexpected candidate table inventory')
    auth, _ = auth_and_db()
    db = CopyDB(auth)
    run_root = BASE / 'cold_copies_20261102'
    run_root.mkdir(parents=True, exist_ok=True)
    manifest_path = run_root / 'manifest.json'
    with (BASE / 'day_k_cold_copy.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        digest = hashlib.sha256(raw).hexdigest()
        if manifest_path.exists():
            previous = json.loads(manifest_path.read_text(encoding='utf-8'))
            if previous.get('schema_sha256') != digest:
                raise ValueError('Frozen schema report changed')
        else:
            durable_json(manifest_path, dict(schema_sha256=digest, schema_report=str(schema_path),
                                            targets=[list(x) for x in TARGETS], switched=False, deleted=False))
        results = []
        for database, name in TARGETS:
            if (database, name) == ('hku_data', 'day_k'):
                state_path = BASE / 'day_k_cold_copy_20261102/state.json'
                state = json.loads(state_path.read_text(encoding='utf-8'))
                live = table_info(db, database, name)
                candidate = table_info(db, database, 'day_k_cold_copy_20261102')
                check_contract(by_key[(database, name)], live)
                if (state.get('status') != 'COLD_DAY_COPY_FINGERPRINT_VERIFIED' or
                        state.get('switched') is not False or state.get('deleted') is not False or
                        str(state['source']['uuid']) != str(live['uuid']) or
                        str(state.get('copy_uuid')) != str(candidate['uuid']) or
                        not candidate['data_paths'] or any(not p.startswith('/cold/clickhouse/store/')
                                                           for p in candidate['data_paths'])):
                    raise ValueError('Prior day_k copy evidence does not match')
                result = dict(table='hku_data.day_k', status='EXISTING_VERIFIED_SNAPSHOT',
                              rows=sum(int(r['rows']) for r in state['copy_fingerprint']))
            else:
                result = copy_one(db, by_key[(database, name)], run_root)
            results.append(result)
            print(json.dumps(dict(event='COPY_TABLE_RESULT', **result)), flush=True)
        summary = dict(status='COLD_COPIES_SNAPSHOT_VERIFIED', production_tables_written=False,
                       switched=False, deleted=False, tables=len(results), results=results,
                       limitations=['Snapshots must be revalidated and synchronized before switching',
                                    'No direct post-switch Hikyuu client verification yet'])
        durable_json(run_root / 'summary.json', summary)
        print(json.dumps(dict(status=summary['status'], tables=len(results), switched=False, deleted=False,
                              report=str(run_root / 'summary.json'))), flush=True)


if __name__ == '__main__':
    main()
