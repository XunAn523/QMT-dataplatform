"""Create and verify one cold-disk copy of day_k; never switch or delete tables."""
import argparse
import hashlib
import json
from pathlib import Path
import sys
import uuid

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db, durable_json

BASE = ROOT / 'artifacts/historical/hikyuu/storage_migration_inventory'
LIVE = 'day_k'
COPY = 'day_k_cold_copy_20261102'
FIELDS = ('market', 'code', 'date', 'open', 'high', 'low', 'close', 'amount', 'volume')
EXPECTED_COLUMNS = [('market', 'FixedString(2)'), ('code', 'FixedString(6)'),
                    ('date', 'DateTime'), ('open', 'UInt32'), ('high', 'UInt32'),
                    ('low', 'UInt32'), ('close', 'UInt32'), ('amount', 'UInt64'),
                    ('volume', 'UInt64')]
CHECK_FIELDS = ('uuid', 'engine', 'engine_full', 'partition_key', 'sorting_key', 'create_table_query')


def one_table(db, name):
    rows = db.rows("SELECT database,name,engine,uuid,engine_full,partition_key,sorting_key,"
                   "primary_key,create_table_query FROM system.tables WHERE database='hku_data' "
                   "AND name='" + name + "'")
    if len(rows) != 1:
        raise ValueError('Expected exactly one table: ' + name)
    return rows[0]


def columns(db, name):
    return db.rows("SELECT name,type,default_kind,default_expression,compression_codec "
                   "FROM system.columns WHERE database='hku_data' AND `table`='" + name + "' ORDER BY position")


def fingerprint(db, name):
    row = 'tuple(' + ','.join(FIELDS) + ')'
    sql = ("SELECT market,count() AS rows,"
           "toString(sum(toUInt128(cityHash64(" + row + ")))) AS city_sum,"
           "toString(sum(toUInt128(sipHash64(" + row + ")))) AS sip_sum "
           "FROM hku_data." + name + ' GROUP BY market ORDER BY market')
    return db.rows(sql, max_rows_to_read=50000000)


def validate_source(pinned, current, source_columns):
    if any(pinned.get(key) != current.get(key) for key in CHECK_FIELDS):
        raise ValueError('Formal day_k identity or definition changed since inventory')
    if current['engine'] != 'MergeTree' or [(x['name'], x['type']) for x in source_columns] != EXPECTED_COLUMNS:
        raise ValueError('Unexpected source engine or columns')
    compact = lambda value: ''.join(value.split()).strip('()')
    if (compact(current['partition_key']) != 'market' or
        compact(current['sorting_key']) != 'market,code,date' or
        compact(current['primary_key']) != 'market,code,date'):
        raise ValueError('Unexpected source partition or keys')
    ddl = current['create_table_query'].lower()
    if 'index_granularity = 2048' not in ddl or any(x in ddl for x in (' ttl ', ' projection ', ' index ')):
        raise ValueError('Source settings, TTL, index or projection require separate review')


def verify_copy(before, after, candidate, source_columns, candidate_columns, disks):
    if before != after or before != candidate:
        raise ValueError('Source changed or copy fingerprints differ')
    if source_columns != candidate_columns:
        raise ValueError('Copy columns or column settings differ')
    if not before or sum(int(x['rows']) for x in before) == 0:
        raise ValueError('Unexpected empty source')
    if not disks or set(disks) != {'cold_hdd'}:
        raise ValueError('Copy parts are not exclusively on cold_hdd')


def main():
    import fcntl
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--schema-report', type=Path, required=True)
    args = parser.parse_args()
    schema_path = args.schema_report.resolve(strict=True)
    if BASE.resolve() not in schema_path.parents:
        raise ValueError('Unexpected schema report location')
    schema_bytes = schema_path.read_bytes()
    schema = json.loads(schema_bytes)
    if schema.get('status') != 'HIKYUU_SCHEMA_CAPTURED_NO_WRITES' or schema.get('production_writes') is not False:
        raise ValueError('Unexpected schema report')
    pinned_rows = [x for x in schema['candidate_tables'] if (x['database'], x['name']) == ('hku_data', LIVE)]
    if len(pinned_rows) != 1:
        raise ValueError('Source table absent or duplicated in schema report')
    pinned = pinned_rows[0]
    _, db = auth_and_db()
    BASE.mkdir(parents=True, exist_ok=True)
    with (BASE / 'day_k_cold_copy.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        source = one_table(db, LIVE)
        original_columns = columns(db, LIVE)
        validate_source(pinned, source, original_columns)
        if db.rows("SELECT name FROM system.tables WHERE database='hku_data' AND name='" + COPY + "'"):
            raise ValueError('Cold copy already exists; inspect it, do not retry')
        if db.rows("SELECT mutation_id FROM system.mutations WHERE database='hku_data' AND `table`='day_k' AND is_done=0"):
            raise ValueError('Source has an unfinished mutation')
        disks = db.rows("SELECT name,path,unreserved_space FROM system.disks WHERE name='cold_hdd'")
        if len(disks) != 1 or disks[0]['path'] != '/cold/clickhouse/store/' or int(disks[0]['unreserved_space']) < 10 * 1024**3:
            raise ValueError('Unexpected cold disk or insufficient reserved space')
        directory = BASE / 'day_k_cold_copy_20261102'
        directory.mkdir(exist_ok=False)
        state = dict(status='PREFLIGHT', schema_report=str(schema_path),
                     schema_report_sha256=hashlib.sha256(schema_bytes).hexdigest(),
                     source=source, target='hku_data.' + COPY, production_table_written=False,
                     switched=False, deleted=False)
        path = directory / 'state.json'
        durable_json(path, state)
        try:
            before = fingerprint(db, LIVE)
            state.update(status='CREATE_REQUESTED', source_before=before,
                         create_query_id='day-cold-create-' + uuid.uuid4().hex)
            durable_json(path, state)
            db.request('CREATE TABLE hku_data.' + COPY + ' AS hku_data.day_k '
                       "ENGINE = MergeTree PARTITION BY market PRIMARY KEY (market,code,date) "
                       "ORDER BY (market,code,date) SETTINGS index_granularity=2048,disk='cold_hdd'",
                       write=True, query_id=state['create_query_id'])
            state.update(status='INSERT_REQUESTED', insert_query_id='day-cold-copy-' + uuid.uuid4().hex)
            durable_json(path, state)
            db.request('INSERT INTO hku_data.' + COPY + ' (' + ','.join(FIELDS) + ') SELECT ' +
                       ','.join(FIELDS) + ' FROM hku_data.day_k', write=True,
                       query_id=state['insert_query_id'], max_rows_to_read=50000000)
            candidate = one_table(db, COPY)
            if candidate['engine'] != source['engine'] or any(candidate[k] != source[k] for k in ('partition_key', 'sorting_key', 'primary_key')):
                raise ValueError('Copy engine or keys differ')
            copy_columns = columns(db, COPY)
            copy_parts = db.rows("SELECT disk_name,sum(rows) AS rows,sum(bytes_on_disk) AS bytes "
                                 "FROM system.parts WHERE database='hku_data' AND `table`='" + COPY +
                                 "' AND active=1 GROUP BY disk_name ORDER BY disk_name")
            copied = fingerprint(db, COPY)
            after = fingerprint(db, LIVE)
            validate_source(pinned, one_table(db, LIVE), columns(db, LIVE))
            if db.rows("SELECT mutation_id FROM system.mutations WHERE database='hku_data' AND `table`='day_k' AND is_done=0"):
                raise ValueError('Source mutation detected during copy')
            verify_copy(before, after, copied, original_columns, copy_columns,
                        [item['disk_name'] for item in copy_parts])
            if sum(int(x['rows']) for x in copy_parts) != sum(int(x['rows']) for x in copied):
                raise ValueError('Copy part row counts differ from query')
            state.update(status='COLD_DAY_COPY_FINGERPRINT_VERIFIED', source_after=after,
                         copy_fingerprint=copied, copy_uuid=candidate['uuid'], copy_parts=copy_parts,
                         limitations=['Multiset hashes are probabilistic', 'Copy is a snapshot, not automatically synchronized',
                                      'Source and copy must be rechecked before any switch'])
            durable_json(path, state)
            print(json.dumps(dict(status=state['status'], source='hku_data.day_k', copy=state['target'],
                                  rows=sum(int(x['rows']) for x in copied), copy_parts=copy_parts,
                                  source_written=False, switched=False, deleted=False, report=str(path)),
                             ensure_ascii=False), flush=True)
        except Exception as exc:
            state.update(error_type=type(exc).__name__, error=str(exc), do_not_retry=True)
            durable_json(path, state)
            print(json.dumps(dict(status='COPY_STOPPED_REVIEW_REQUIRED', last_phase=state['status'],
                                  error=str(exc), do_not_retry=True, report=str(path)), ensure_ascii=False), flush=True)
            raise SystemExit(1) from None


if __name__ == '__main__':
    main()
