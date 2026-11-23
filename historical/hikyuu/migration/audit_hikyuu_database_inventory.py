"""Read-only inventory of every Hikyuu table and material query-coverage gaps."""
import datetime as dt
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

from audit_cross_account_availability import EXPECTED as CORE_EXPECTED
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


FORMAL = {
    'hku_base': {
        'version': 'schema version',
        'market': 'market metadata',
        'stock': 'instrument directory',
        'stkweight': 'corporate actions',
        'historyfinancefield': 'historical-finance field dictionary',
        'historyfinance': 'historical finance',
        'stkfinance': 'current finance',
        'stocktypeinfo': 'instrument-type metadata',
        'coderuletype': 'market code-prefix rules',
        'block': 'block membership',
        'blockindex': 'block index',
        'zh_bond10': 'China 10-year government-bond yield',
        'holiday': 'market holidays',
    },
    'hku_data': {
        'day_k': 'daily K-line',
        'week_k': 'weekly K-line',
        'month_k': 'monthly K-line',
        'quarter_k': 'quarterly K-line',
        'halfyear_k': 'half-year K-line',
        'year_k': 'yearly K-line',
        'min_k': '1-minute K-line',
        'min5_k': '5-minute K-line',
        'min15_k': '15-minute K-line',
        'min30_k': '30-minute K-line',
        'min60_k': '60-minute K-line',
        'hour2_k': '2-hour K-line',
        'timeline': 'intraday timeline',
        'transdata': 'tick transactions',
    },
}
TEMPORAL_COLUMNS = (
    'date', 'datetime', 'updated_date', 'report_date', 'file_date',
    'startDate', 'endDate', 'lastDate',
)
EXPECTED_CORE_ROWS = {
    table: sum(markets.values()) for table, markets in CORE_EXPECTED.items()
}
INCIDENT_BACKUPS = {
    'hku_base.historyfinance_restore_20261015',
    'hku_base.historyfinance_repair_20261016',
    'hku_data.day_k_restore_20261016',
}
KNOWN_INDEX_GAPS = {
    'DAY': {
        'unavailable': ['SZ970070', 'SZ980018', 'SZ980022', 'SZ980027',
                        'SZ980028', 'SZ980030', 'SZ980032', 'SZ980035',
                        'SZ980076', 'SZ980092'],
        'archive_only': [],
    },
    '1MIN': {
        'unavailable': ['SZ970070', 'SZ980016', 'SZ980018', 'SZ980022',
                        'SZ980027', 'SZ980028', 'SZ980030', 'SZ980032',
                        'SZ980035', 'SZ980076', 'SZ980092'],
        'archive_only': ['SZ980015'],
    },
    '5MIN': {
        'unavailable': ['SZ970070', 'SZ980018', 'SZ980022', 'SZ980027',
                        'SZ980028', 'SZ980030', 'SZ980032', 'SZ980035',
                        'SZ980076', 'SZ980092'],
        'archive_only': ['SZ980015', 'SZ980016'],
    },
}
IDENTIFIER = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*$')


def quoted(name):
    if not IDENTIFIER.fullmatch(name):
        raise ValueError('Unexpected ClickHouse identifier: ' + name)
    return '`' + name + '`'


def full_name(database, table):
    # MinuteDB deliberately grants the large read budget only to SQL containing
    # the literal approved target names.  Validation above makes quoting
    # unnecessary here and keeps that guard effective.
    quoted(database)
    quoted(table)
    return database + '.' + table


def table_role(database, table):
    name = database + '.' + table
    if table in FORMAL.get(database, {}):
        return 'FORMAL'
    if name in INCIDENT_BACKUPS:
        return 'INCIDENT_BACKUP'
    if '_stage_' in table:
        return 'STAGING'
    if table in ('historyfinance_v', 'historyfinance_wide'):
        return 'VIEW'
    if table.startswith('factor_'):
        return 'FACTOR_AUXILIARY'
    return 'AUXILIARY_UNKNOWN'


def catalog(db):
    tables = db.rows(
        "SELECT database,name,engine,uuid,toString(total_rows) AS total_rows,"
        "toString(total_bytes) AS total_bytes FROM system.tables "
        "WHERE database IN ('hku_base','hku_data') ORDER BY database,name")
    columns = db.rows(
        "SELECT database,`table`,name,type,position FROM system.columns "
        "WHERE database IN ('hku_base','hku_data') "
        "ORDER BY database,`table`,position")
    active = db.rows(
        "SELECT database,`table`,sum(rows) AS rows,sum(bytes_on_disk) AS bytes "
        "FROM system.parts WHERE active=1 "
        "AND database IN ('hku_base','hku_data') "
        "GROUP BY database,`table` ORDER BY database,`table`")
    by_table = {}
    for row in columns:
        by_table.setdefault((row['database'], row['table']), []).append(
            dict(name=row['name'], type=row['type'], position=int(row['position'])))
    active_parts = {
        (row['database'], row['table']): {
            'rows': int(row['rows']), 'bytes': int(row['bytes'])}
        for row in active
    }
    return tables, by_table, active_parts


def scope_query(database, table, columns):
    names = {column['name'] for column in columns}
    grouped = 'market' in names
    select = ['market'] if grouped else []
    select.append('count() AS rows')
    if 'code' in names:
        select.append('uniqExact(code) AS identities')
    for name in TEMPORAL_COLUMNS:
        if name in names:
            column = quoted(name)
            select.extend((f'toString(min({column})) AS {quoted(name + "_first")}',
                           f'toString(max({column})) AS {quoted(name + "_last")}'))
    sql = 'SELECT ' + ','.join(select) + ' FROM ' + full_name(database, table)
    if grouped:
        sql += ' GROUP BY market ORDER BY market'
    return sql


def normalized_scope(rows):
    result = []
    for source in rows:
        row = dict(source)
        row['rows'] = int(row['rows'])
        if 'identities' in row:
            row['identities'] = int(row['identities'])
        if row['rows'] == 0:
            for name in list(row):
                if name.endswith('_first') or name.endswith('_last'):
                    row[name] = None
        result.append(row)
    return result


def formal_scope(db, database, table, columns):
    target_scan = database == 'hku_data' and table in ('min_k', 'min5_k')
    return normalized_scope(db.rows(
        scope_query(database, table, columns), target_scan=target_scan))


def total_rows(scope):
    return sum(row['rows'] for row in scope)


def aggregate_bounds(scope, column):
    first = [row[column + '_first'] for row in scope
             if row.get(column + '_first') is not None]
    last = [row[column + '_last'] for row in scope
            if row.get(column + '_last') is not None]
    return {'first': min(first) if first else None,
            'last': max(last) if last else None}


def special_breakdowns(db, columns):
    result = {}
    names = {key: {column['name'] for column in value}
             for key, value in columns.items()}
    if {'market', 'type', 'valid'} <= names.get(('hku_base', 'stock'), set()):
        result['stock_by_market_type_valid'] = db.rows(
            'SELECT market,type,valid,count() AS rows FROM hku_base.stock '
            'GROUP BY market,type,valid ORDER BY market,type,valid')
    if {'market', 'type'} <= names.get(('hku_base', 'coderuletype'), set()):
        result['code_rules_by_market_type'] = db.rows(
            'SELECT market,type,count() AS rows FROM hku_base.coderuletype '
            'GROUP BY market,type ORDER BY market,type')
    if {'category', 'name'} <= names.get(('hku_base', 'block'), set()):
        result['blocks_by_category'] = db.rows(
            'SELECT category,count() AS rows,uniqExact(name) AS blocks '
            'FROM hku_base.block GROUP BY category ORDER BY category')
    return result


def auxiliary_summary(row, active_parts):
    key = (row['database'], row['name'])
    part = active_parts.get(key, {})
    return {
        'table': row['database'] + '.' + row['name'],
        'role': table_role(*key),
        'engine': row['engine'],
        'rows': part.get('rows'),
        'bytes_on_disk': part.get('bytes'),
        'uuid': row['uuid'],
    }


def fund_kline_counts(db, present):
    result = {}
    for table in ('day_k', 'min_k', 'min5_k'):
        if ('hku_data', table) not in present:
            continue
        rows = db.rows(
            'SELECT count() AS rows,uniqExact(tuple(market,code)) AS identities '
            'FROM hku_data.' + table + ' WHERE (market,code) IN '
            '(SELECT market,code FROM hku_base.stock WHERE type IN (4,5))',
            target_scan=table in ('min_k', 'min5_k'))[0]
        result[table] = {
            'rows': int(rows['rows']), 'identities': int(rows['identities'])}
    return result


def auxiliary_by_role(rows):
    result = {}
    for row in rows:
        summary = result.setdefault(row['role'], {
            'tables': 0, 'rows': 0, 'examples': [],
        })
        summary['tables'] += 1
        if isinstance(row.get('rows'), int):
            summary['rows'] += row['rows']
        if len(summary['examples']) < 3:
            summary['examples'].append(row['table'])
    return result


def assess(table_details, missing, table_errors, auxiliary, mutations,
           fund_kline=None):
    impacts = []
    if missing:
        impacts.append(dict(
            severity='CRITICAL', scope='schema',
            impact='Required Hikyuu tables are absent: ' + ', '.join(missing)))
    if table_errors:
        impacts.append(dict(
            severity='CRITICAL', scope='audit',
            impact='Some formal tables could not be read; their availability is unknown.'))
    if mutations:
        impacts.append(dict(
            severity='CRITICAL', scope='concurrent changes',
            impact='Unfinished mutations can change query results after this snapshot.'))
    for table, expected in EXPECTED_CORE_ROWS.items():
        detail = table_details.get(table)
        if detail and detail['rows'] != expected:
            impacts.append(dict(
                severity='CRITICAL', scope=table,
                impact=f'Row count {detail["rows"]} differs from accepted {expected}.'))

    core = [table_details.get('hku_data.' + name)
            for name in ('day_k', 'min_k', 'min5_k')]
    if all(item and item.get('date') and item['date'].get('first')
           and item['date'].get('last') for item in core):
        cutoffs = {item['date']['last'][:10] for item in core if item.get('date')}
        starts = {item['date']['first'][:10] for item in core if item.get('date')}
        impacts.append(dict(
            severity='HIGH', scope='DAY/1MIN/5MIN K-line window',
            impact=('Available migration window is ' + ','.join(sorted(starts)) +
                    ' through ' + ','.join(sorted(cutoffs)) +
                    '; queries outside it can return no rows.')))

    additional = ['week_k', 'month_k', 'quarter_k', 'halfyear_k', 'year_k',
                  'min15_k', 'min30_k', 'min60_k', 'hour2_k']
    empty_additional = [
        name for name in additional
        if table_details.get('hku_data.' + name, {}).get('rows') == 0]
    if empty_additional:
        impacts.append(dict(
            severity='HIGH', scope='additional K-line tables',
            tables=empty_additional,
            impact='Direct database-backed queries for these periods return no rows.'))
    deferred = [name for name in ('timeline', 'transdata')
                if table_details.get('hku_data.' + name, {}).get('rows') == 0]
    if deferred:
        impacts.append(dict(
            severity='HIGH', scope='intraday detail', tables=deferred,
            impact='Timeline/tick queries return no rows because these categories were deferred.'))
    if fund_kline and all(item['rows'] == 0 for item in fund_kline.values()):
        impacts.append(dict(
            severity='HIGH', scope='fund K-lines',
            impact=('Fund identities exist in stock metadata, but DAY/1MIN/5MIN '
                    'contain no fund rows.')))
    if any(item.get('role') == 'FACTOR_AUXILIARY' for item in auxiliary):
        impacts.append(dict(
            severity='LOW', scope='external factor storage',
            impact=('factor_* tables belong to a separate factor-persistence task; '
                    'this migration inventories but does not certify or modify them.')))
    impacts.append(dict(
        severity='MEDIUM', scope='index K-lines',
        impact='Some index identities are unavailable or archive-only; see known_index_gaps.'))
    impacts.append(dict(
        severity='MEDIUM', scope='index data quality',
        impact=('Retained source exceptions: DAY has 1,109 accepted revisions and 12 '
                'post-cutoff rows; 1MIN/5MIN retain 564/217 15:00 OHLC exceptions.')))
    impacts.append(dict(
        severity='MEDIUM', scope='finance/weight edge cases',
        impact=('Current finance excludes one invalid zero-date record; historical finance '
                'preserves official duplicate multiplicity; one pre-listing weight can be '
                'filtered by the Hikyuu native API.')))
    if auxiliary:
        impacts.append(dict(
            severity='LOW', scope='auxiliary tables',
            impact='Backup/staging tables do not affect normal Hikyuu table names but consume storage.'))
    return impacts


def console(report):
    core_names = ('hku_base.stock', 'hku_base.stkweight', 'hku_base.stkfinance',
                  'hku_base.historyfinance', 'hku_data.day_k',
                  'hku_data.min_k', 'hku_data.min5_k')
    core = {}
    for name in core_names:
        detail = report['tables'].get(name)
        if not detail:
            continue
        item = {'category': detail['category'], 'rows': detail['rows']}
        if detail.get('by_market'):
            item['rows_by_market'] = {
                row['market']: row['rows'] for row in detail['by_market']}
        for column in TEMPORAL_COLUMNS:
            if column in detail:
                item[column] = detail[column]
        core[name] = item
    auxiliary = auxiliary_by_role(report['auxiliary_tables'])
    type_counts = {}
    for row in report['special_breakdowns'].get('stock_by_market_type_valid', []):
        key = str(row['type'])
        type_counts[key] = type_counts.get(key, 0) + int(row['rows'])
    gap_summary = {
        period: {
            'unavailable': len(gaps['unavailable']),
            'archive_only': len(gaps['archive_only']),
            'examples': (gaps['unavailable'] + gaps['archive_only'])[:3],
        }
        for period, gaps in report['known_index_gaps'].items()
    }
    output = {
        'status': report['status'],
        'production_writes': False,
        'as_of': report['as_of'],
        'table_counts': report['table_counts'],
        'formal_table_rows': {name: detail['rows']
                              for name, detail in report['tables'].items()},
        'core_tables': core,
        'instrument_rows_by_type': type_counts,
        'fund_kline_rows': report['fund_kline_rows'],
        'empty_formal_tables': report['empty_formal_tables'],
        'auxiliary_by_role': auxiliary,
        'query_impacts': report['query_impacts'],
        'known_index_gaps': gap_summary,
        'pending_mutations': len(report['pending_mutations']),
        'report_directory': report['report_directory'],
    }
    if report.get('table_errors'):
        output['table_errors'] = report['table_errors']
    print(json.dumps(output, ensure_ascii=False, indent=2), flush=True)


def audit(db, output):
    table_rows, columns, active_parts = catalog(db)
    present = {(row['database'], row['name']) for row in table_rows}
    expected = {(database, table) for database, tables in FORMAL.items()
                for table in tables}
    missing = sorted(database + '.' + table for database, table in expected - present)
    details, errors = {}, {}
    for database, tables in FORMAL.items():
        for table, category in tables.items():
            name = database + '.' + table
            if (database, table) not in present:
                continue
            try:
                scope = formal_scope(db, database, table, columns[(database, table)])
                detail = {
                    'category': category,
                    'rows': total_rows(scope),
                    'by_market': scope if any('market' in row for row in scope) else None,
                }
                for column in TEMPORAL_COLUMNS:
                    if any(column + '_first' in row for row in scope):
                        detail[column] = aggregate_bounds(scope, column)
                details[name] = detail
            except Exception as exc:
                errors[name] = type(exc).__name__ + ': ' + str(exc)[:300]

    auxiliary = [auxiliary_summary(row, active_parts) for row in table_rows
                 if table_role(row['database'], row['name']) != 'FORMAL']
    mutations = db.rows(
        "SELECT database,`table`,mutation_id,command,latest_fail_reason "
        "FROM system.mutations WHERE database IN ('hku_base','hku_data') "
        "AND is_done=0 ORDER BY database,`table`,create_time")
    empty = sorted(name for name, detail in details.items() if detail['rows'] == 0)
    report = {
        'status': 'HIKYUU_DATABASE_INVENTORY_VERIFIED_NO_WRITES',
        'production_writes': False,
        'as_of': dt.datetime.now(dt.timezone.utc).astimezone().isoformat(),
        'report_directory': str(output),
        'table_counts': {
            'actual': len(table_rows), 'formal_expected': len(expected),
            'formal_present': len(expected) - len(missing),
            'formal_missing': len(missing), 'auxiliary': len(auxiliary),
        },
        'missing_formal_tables': missing,
        'empty_formal_tables': empty,
        'tables': details,
        'columns': {database + '.' + table: value
                    for (database, table), value in columns.items()},
        'special_breakdowns': special_breakdowns(db, columns),
        'fund_kline_rows': fund_kline_counts(db, present),
        'auxiliary_tables': auxiliary,
        'pending_mutations': mutations,
        'known_index_gaps': KNOWN_INDEX_GAPS,
    }
    report['query_impacts'] = assess(
        details, missing, errors, auxiliary, mutations, report['fund_kline_rows'])
    if errors or missing or mutations or any(
            details.get(table, {}).get('rows') != rows
            for table, rows in EXPECTED_CORE_ROWS.items()):
        report['status'] = 'HIKYUU_DATABASE_INVENTORY_REQUIRES_REVIEW_NO_WRITES'
    if errors:
        report['table_errors'] = errors
    durable_json(output / 'report.json', report)
    return report


def main():
    if os.name != 'posix' or os.environ.get('SUDO_USER') != 'chenhao':
        raise ValueError('Run through sudo from the chenhao login')
    root = BASE / 'database_inventory_20261016'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    os.chmod(output, 0o755)
    auth = json.loads(subprocess.check_output(
        ['sudo', '-n', 'python3', '-c', READER], text=True))
    report = audit(MinuteDB(auth), output)
    console(report)


if __name__ == '__main__':
    main()
