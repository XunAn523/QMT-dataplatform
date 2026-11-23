"""Read-only audit of all pinned index identities in the three target K-line tables."""
import json
import re
import subprocess

from collect_index_day_source import source_identity
from import_first_minute_day import COLUMNS, MinuteDB
from probe_qmt_920680 import READER


TABLES = ('day_k', 'min_k', 'min5_k')
DAY_COLUMNS = [('market', 'FixedString(2)'), ('code', 'FixedString(6)'),
               *COLUMNS[2:]]


def target_filter(keys):
    if not keys or any(market not in ('BJ', 'SH', 'SZ') or
                       re.fullmatch(r'\d{6}', code) is None for market, code in keys):
        raise ValueError('Unsafe index identity in target filter')
    return '(' + ','.join("('" + market + "','" + code + "')" for market, code in keys) + ')'


def audit(db):
    keys, identity_sha256 = source_identity(db)
    scope = target_filter(keys)
    report = dict(status='INDEX_TARGET_SCOPE_AUDITED_NO_WRITES', production_writes=False,
                  index_identities=len(keys), identity_sha256=identity_sha256,
                  tables={}, schema_errors={})
    for table in TABLES:
        schema = db.rows("SELECT engine,create_table_query,uuid FROM system.tables "
                         "WHERE database='hku_data' AND name='" + table + "'")
        columns = db.rows("SELECT name,type FROM system.columns WHERE database='hku_data' "
                          "AND `table`='" + table + "' ORDER BY position")
        actual_columns = [(column['name'], column['type']) for column in columns]
        errors = []
        if len(schema) != 1:
            errors.append('table_count')
        else:
            if schema[0]['engine'] != 'MergeTree':
                errors.append('engine')
            if 'ORDER BY (market, code, date)' not in schema[0]['create_table_query']:
                errors.append('order_by')
        expected_columns = DAY_COLUMNS if table == 'day_k' else COLUMNS
        if actual_columns != expected_columns:
            errors.append('columns')
        if errors:
            report['schema_errors'][table] = dict(errors=errors, schema=schema,
                                                  expected_columns=expected_columns,
                                                  actual_columns=actual_columns)
        mutation = db.rows("SELECT count() AS n FROM system.mutations WHERE database='hku_data' "
                           "AND `table`='" + table + "' AND NOT is_done")
        if len(mutation) != 1 or int(mutation[0]['n']):
            raise ValueError('Pending mutation on index target: ' + table)
        sql = ("SELECT market,code,count() AS rows,min(date) AS first,max(date) AS last "
               "FROM hku_data." + table + " WHERE (market,code) IN " + scope
               + " GROUP BY market,code ORDER BY market,code")
        rows = db.rows(sql, target_scan=table != 'day_k')
        if len(rows) > len(keys) or any(int(row['rows']) < 1 for row in rows):
            raise ValueError('Unexpected target index count: ' + table)
        report['tables'][table] = dict(uuid=schema[0]['uuid'] if len(schema) == 1 else None,
                                       indexed_identities_with_rows=len(rows),
                                       total_index_rows=sum(int(row['rows']) for row in rows),
                                       by_market={market: {
                                           'identities': sum(row['market'] == market for row in rows),
                                           'rows': sum(int(row['rows']) for row in rows
                                                       if row['market'] == market)}
                                                  for market in ('BJ', 'SH', 'SZ')},
                                       existing_examples=rows[:30])
    if report['schema_errors']:
        report['status'] = 'INDEX_TARGET_SCOPE_SCHEMA_DIFFERENCE_NO_WRITES'
    return report


def main():
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    report = audit(MinuteDB(auth))
    summary = {name: report[name] for name in (
        'status', 'production_writes', 'index_identities', 'identity_sha256',
        'schema_errors')}
    summary['tables'] = {table: {name: detail[name] for name in (
        'uuid', 'indexed_identities_with_rows', 'total_index_rows', 'by_market')}
                         for table, detail in report['tables'].items()}
    print(json.dumps(summary, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
