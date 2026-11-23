"""Compare live Hikyuu schemas with the pinned 2.8.3 SQL and classify extras.

This audit is read-only.  It deliberately separates the 27 tables declared by
Hikyuu's ClickHouse ``createdb.sql`` from migration staging/backup objects and
from objects owned by other work.
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

from audit_hikyuu_database_inventory import FORMAL
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


OFFICIAL_SQL_RELATIVE = Path('data/clickhouse_upgrade/createdb.sql')
REVIEWED_SQL_SHA256S = {
    # Earlier pinned 2.8.3 package.
    '07992f0ea58ff764b82139aeeefbc9db3842cf4071dd102a3f2033afc8f02068',
    # Installed 2.8.3 package used for the accepted migration.  Its parsed
    # 27-table column contract was checked by this audit on 2026-10-17.
    'e27ced4b90ced6495f358128bda97969144a1f8bf7a2026f57596bbe7c3b207f',
}

OUR_STAGE_TABLES = {
    'hku_data.tdx_extended_day_stage_20261022',
    'hku_data.tdx_extended_week_stage_20261022',
    'hku_data.tdx_extended_month_stage_20261022',
    'hku_data.tdx_extended_quarter_stage_20261022',
    'hku_data.tdx_extended_year_stage_20261022',
    'hku_data.index_day_sz_stage_20261015',
    'hku_data.index_min1_stage_20261016',
    'hku_data.index_min5_stage_20261016',
    'hku_data.fund_day_stage_20261021',
    'hku_data.fund_min_stage_20261021',
    'hku_data.fund_min5_stage_20261021',
    'hku_data.fund_week_stage_20261021',
    'hku_data.fund_month_stage_20261021',
    'hku_data.fund_quarter_stage_20261021',
    'hku_data.fund_year_stage_20261021',
    'hku_data.fund_min15_stage_20261021',
    'hku_data.fund_min30_stage_20261021',
    'hku_data.fund_min60_stage_20261021',
}
OUR_BACKUP_TABLES = {
    'hku_base.historyfinance_restore_20261015',
    'hku_base.historyfinance_repair_20261016',
    'hku_data.day_k_restore_20261016',
    'hku_data.day_k_tdx_repair_20261017',
    'hku_data.min_k_tdx_repair_20261017',
    'hku_data.min5_k_tdx_repair_20261017',
    'hku_data.day_k_index_tdx_only_20261017',
    'hku_data.min_k_index_tdx_only_20261017',
    'hku_data.min5_k_index_tdx_only_20261017',
}
OUR_OUT_OF_SCOPE_TABLES = {'hku_data.factor_day_repair_20261016'}
EXTERNAL_FACTOR_TABLES = {
    'hku_data.factor_day',
    'hku_data.factor_meta',
    'hku_data.factor_set',
    'hku_data.factor_special_factor_fixed_day_values',
}
EXTERNAL_VIEWS = {
    'hku_base.historyfinance_v',
    'hku_base.historyfinance_wide',
}
QDC_STAGE = re.compile(r'^hku_(?:base|data)\._qdc_stage_')

# This difference was recorded on 2026-10-13 before this migration wrote data.
# The import deliberately adapted to it instead of altering the live table.
DOCUMENTED_PREEXISTING_TYPES = {
    ('hku_data.day_k', 'market'): ('String', 'FixedString(2)'),
    ('hku_data.day_k', 'code'): ('String', 'FixedString(6)'),
}

CREATE_TABLE = re.compile(
    r'CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+'
    r'`?(hku_(?:base|data))`?\s*\.\s*`?([A-Za-z0-9_]+)`?.*?;',
    re.IGNORECASE | re.DOTALL,
)
COLUMN = re.compile(
    r'^\s*`?([A-Za-z_][A-Za-z0-9_]*)`?\s+'
    r'([A-Za-z][A-Za-z0-9_]*(?:\([^)]*\))?)\s*(?:,|$)',
    re.IGNORECASE,
)


def normalize_type(value: str) -> str:
    value = re.sub(r'\s+', '', value)
    return 'Float64' if value.upper() == 'DOUBLE' else value


def parse_official_columns(sql: str) -> dict[str, list[dict[str, object]]]:
    """Extract ordered column contracts from Hikyuu's simple ClickHouse DDL."""
    result: dict[str, list[dict[str, object]]] = {}
    for match in CREATE_TABLE.finditer(sql):
        database, table = match.group(1), match.group(2)
        statement = match.group(0)
        start = statement.find('(')
        engine = re.search(r'\bENGINE\b', statement, re.IGNORECASE)
        stop = statement.rfind(')', start, engine.start() if engine else len(statement))
        if start < 0 or stop < start:
            raise ValueError('Cannot parse official DDL for ' + database + '.' + table)
        columns = []
        for line in statement[start + 1:stop].splitlines():
            line = line.split('--', 1)[0].strip()
            if not line or line.upper().startswith(('PRIMARY KEY', 'ORDER BY', 'PARTITION BY')):
                continue
            column = COLUMN.match(line)
            if column:
                columns.append({
                    'name': column.group(1),
                    'type': normalize_type(column.group(2)),
                    'position': len(columns) + 1,
                })
        if not columns:
            raise ValueError('No official columns parsed for ' + database + '.' + table)
        result[database + '.' + table] = columns
    return result


def installed_official_sql() -> tuple[Path, bytes]:
    spec = importlib.util.find_spec('hikyuu')
    locations = list(spec.submodule_search_locations or []) if spec else []
    if len(locations) != 1:
        raise ValueError('Cannot locate the installed Hikyuu package')
    path = Path(locations[0]) / OFFICIAL_SQL_RELATIVE
    return path, path.read_bytes()


def actual_catalog(db: MinuteDB) -> tuple[dict[str, dict], dict[str, list[dict]]]:
    tables = db.rows(
        "SELECT database,name,engine,uuid,"
        "ifNull(toString(total_rows),'') AS total_rows,"
        "ifNull(toString(total_bytes),'') AS total_bytes "
        "FROM system.tables WHERE database IN ('hku_base','hku_data') "
        "ORDER BY database,name")
    columns = db.rows(
        "SELECT database,`table`,name,type,position FROM system.columns "
        "WHERE database IN ('hku_base','hku_data') "
        "ORDER BY database,`table`,position")
    table_map = {}
    for row in tables:
        name = row['database'] + '.' + row['name']
        table_map[name] = {
            'engine': row['engine'],
            'uuid': row['uuid'],
            'rows': int(row['total_rows']) if row['total_rows'] else None,
            'bytes': int(row['total_bytes']) if row['total_bytes'] else None,
        }
    column_map: dict[str, list[dict]] = {}
    for row in columns:
        name = row['database'] + '.' + row['table']
        column_map.setdefault(name, []).append({
            'name': row['name'],
            'type': normalize_type(row['type']),
            'position': int(row['position']),
        })
    return table_map, column_map


def compare_columns(official: dict[str, list[dict]],
                    actual: dict[str, list[dict]]) -> dict[str, dict]:
    differences = {}
    for table, expected in official.items():
        current = actual.get(table)
        if current == expected:
            continue
        expected_by_name = {item['name']: item for item in expected}
        current_by_name = {item['name']: item for item in current or []}
        items = []
        for name in sorted(set(expected_by_name) | set(current_by_name)):
            left, right = expected_by_name.get(name), current_by_name.get(name)
            if left == right:
                continue
            provenance = 'UNREVIEWED_SCHEMA_DIFFERENCE'
            documented = DOCUMENTED_PREEXISTING_TYPES.get((table, name))
            if (documented and left and right
                    and (left['type'], right['type']) == documented
                    and left['position'] == right['position']):
                provenance = 'DOCUMENTED_PREEXISTING_COMPATIBILITY_TYPE'
            items.append({
                'column': name,
                'official': left,
                'actual': right,
                'provenance': provenance,
            })
        differences[table] = {'differences': items}
    return differences


def classify_auxiliary(name: str) -> dict[str, object]:
    if name in OUR_STAGE_TABLES:
        return {
            'origin': 'THIS_MIGRATION_STAGE',
            'created_by_this_migration': True,
            'cleanup': 'RETAIN_UNTIL_BACKFILL_AND_INCREMENTAL_COMPLETE',
        }
    if name in OUR_BACKUP_TABLES:
        return {
            'origin': 'THIS_MIGRATION_INCIDENT_BACKUP',
            'created_by_this_migration': True,
            'cleanup': 'RETAIN_UNTIL_FINAL_ACCEPTANCE_AND_RETENTION_COMPLETE',
        }
    if name in OUR_OUT_OF_SCOPE_TABLES:
        return {
            'origin': 'THIS_MIGRATION_REVERTED_OUT_OF_SCOPE_COPY',
            'created_by_this_migration': True,
            'cleanup': 'RETAIN_UNTIL_FACTOR_OWNER_REVIEW_AND_FINAL_CLEANUP',
        }
    if QDC_STAGE.match(name):
        return {
            'origin': 'PREEXISTING_BEFORE_THIS_MIGRATION',
            'created_by_this_migration': False,
            'cleanup': 'DO_NOT_DELETE_BY_THIS_TASK',
        }
    if name in EXTERNAL_FACTOR_TABLES:
        return {
            'origin': 'EXTERNAL_FACTOR_TASK',
            'created_by_this_migration': False,
            'cleanup': 'DO_NOT_DELETE_BY_THIS_TASK',
        }
    if name in EXTERNAL_VIEWS:
        return {
            'origin': 'NO_CREATION_PATH_IN_THIS_MIGRATION',
            'created_by_this_migration': False,
            'cleanup': 'DO_NOT_DELETE_WITHOUT_OWNER_AND_USAGE_REVIEW',
        }
    return {
        'origin': 'UNATTRIBUTED',
        'created_by_this_migration': None,
        'cleanup': 'REVIEW_REQUIRED',
    }


def auxiliary_inventory(tables: dict[str, dict], official_names: set[str]) -> list[dict]:
    result = []
    for name in sorted(set(tables) - official_names):
        item = {'table': name, **tables[name], **classify_auxiliary(name)}
        result.append(item)
    return result


def compact_auxiliary(auxiliary: list[dict]) -> dict:
    groups = {}
    for row in auxiliary:
        group = groups.setdefault(row['origin'], {
            'tables': 0, 'bytes': 0, 'examples': [],
        })
        group['tables'] += 1
        group['bytes'] += row['bytes'] or 0
        if len(group['examples']) < 3:
            group['examples'].append(row['table'])
    return groups


def audit(db: MinuteDB, output: Path) -> dict:
    sql_path, raw_sql = installed_official_sql()
    sql_sha256 = hashlib.sha256(raw_sql).hexdigest()
    official = parse_official_columns(raw_sql.decode('utf-8', errors='ignore'))
    expected_names = {
        database + '.' + table
        for database, tables in FORMAL.items() for table in tables
    }
    tables, actual_columns = actual_catalog(db)
    schema_differences = compare_columns(official, actual_columns)
    auxiliary = auxiliary_inventory(tables, set(official))
    unreviewed = [
        item for detail in schema_differences.values()
        for item in detail['differences']
        if item['provenance'] == 'UNREVIEWED_SCHEMA_DIFFERENCE'
    ]
    report = {
        'status': 'HIKYUU_OFFICIAL_SCHEMA_AND_PROVENANCE_VERIFIED_NO_WRITES',
        'production_writes': False,
        'official_version': '2.8.3',
        'official_sql_path': str(sql_path),
        'official_sql_sha256': sql_sha256,
        'reviewed_sql_sha256_match': sql_sha256 in REVIEWED_SQL_SHA256S,
        'official_table_count': len(official),
        'official_table_names_match_reviewed_27': set(official) == expected_names,
        'current_object_count': len(tables),
        'current_official_tables': len(set(tables) & set(official)),
        'missing_official_tables': sorted(set(official) - set(tables)),
        'formal_column_exact_matches': len(official) - len(schema_differences),
        'formal_column_differences': schema_differences,
        'auxiliary_objects': auxiliary,
        'auxiliary_by_origin': compact_auxiliary(auxiliary),
        'our_created_objects': [
            row for row in auxiliary if row['created_by_this_migration'] is True
        ],
        'not_our_objects': [
            row for row in auxiliary if row['created_by_this_migration'] is False
        ],
        'unattributed_objects': [
            row for row in auxiliary if row['created_by_this_migration'] is None
        ],
        'report_directory': str(output),
    }
    if (sql_sha256 not in REVIEWED_SQL_SHA256S
            or set(official) != expected_names
            or report['missing_official_tables']
            or unreviewed
            or report['unattributed_objects']):
        report['status'] = 'HIKYUU_OFFICIAL_SCHEMA_AND_PROVENANCE_REQUIRES_REVIEW_NO_WRITES'
    durable_json(output / 'report.json', report)
    return report


def console(report: dict) -> None:
    differences = []
    for table, detail in report['formal_column_differences'].items():
        differences.append({'table': table, **detail})
    print(json.dumps({
        'status': report['status'],
        'production_writes': False,
        'official_version': report['official_version'],
        'official_sql_sha256': report['official_sql_sha256'],
        'reviewed_sql_sha256_match': report['reviewed_sql_sha256_match'],
        'official_table_count': report['official_table_count'],
        'current_object_count': report['current_object_count'],
        'current_official_tables': report['current_official_tables'],
        'missing_official_tables': report['missing_official_tables'],
        'formal_column_exact_matches': report['formal_column_exact_matches'],
        'formal_column_differences': differences,
        'auxiliary_by_origin': report['auxiliary_by_origin'],
        'our_created_objects': [
            {'table': row['table'], 'origin': row['origin'],
             'rows': row['rows'], 'bytes': row['bytes'], 'cleanup': row['cleanup']}
            for row in report['our_created_objects']
        ],
        'not_our_object_count': len(report['not_our_objects']),
        'unattributed_objects': [row['table'] for row in report['unattributed_objects']],
        'report_directory': report['report_directory'],
    }, ensure_ascii=False, indent=2), flush=True)


def main() -> None:
    if os.name != 'posix' or os.environ.get('SUDO_USER') != 'chenhao':
        raise ValueError('Run through sudo from the chenhao login')
    root = BASE / 'official_schema_provenance_20261016'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    os.chmod(output, 0o755)
    auth = json.loads(subprocess.check_output(
        ['sudo', '-n', 'python3', '-c', READER], text=True))
    report = audit(MinuteDB(auth), output)
    console(report)


if __name__ == '__main__':
    main()
