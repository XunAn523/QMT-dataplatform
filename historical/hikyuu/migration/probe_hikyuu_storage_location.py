"""Read-only inventory of the production Hikyuu ClickHouse table paths."""

import json
from pathlib import PurePosixPath
import subprocess

from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER


TABLES = {
    'hku_base': ('stock', 'coderuletype', 'stkweight', 'stkfinance', 'historyfinance'),
    'hku_data': ('day_k', 'min_k', 'min5_k', 'timeline', 'transdata'),
}


def host_path(container_path, mounts):
    path = PurePosixPath(container_path)
    for mount in sorted(mounts, key=lambda item: len(item['Destination']), reverse=True):
        destination = PurePosixPath(mount['Destination'])
        if path == destination or destination in path.parents:
            return str(PurePosixPath(mount['Source']) / path.relative_to(destination))
    return None


def main():
    if subprocess.run(['sudo', '-n', 'true'], capture_output=True).returncode:
        raise SystemExit('Run sudo -v separately, then retry this read-only probe.')
    auth = json.loads(subprocess.check_output(
        ['sudo', '-n', 'python3', '-c', READER], text=True))
    db = MinuteDB(auth)
    mounts = json.loads(subprocess.check_output(
        ['sudo', '-n', 'docker', 'inspect', 'quant-clickhouse',
         '--format', '{{json .Mounts}}'], text=True))
    databases = db.rows(
        "SELECT name,engine,data_path,metadata_path FROM system.databases "
        "WHERE name IN ('hku_base','hku_data') ORDER BY name")
    tables = db.rows(
        "SELECT database,name,engine,data_paths,metadata_path FROM system.tables "
        "WHERE (database='hku_base' AND name IN "
        "('stock','coderuletype','stkweight','stkfinance','historyfinance')) "
        "OR (database='hku_data' AND name IN "
        "('day_k','min_k','min5_k','timeline','transdata')) "
        "ORDER BY database,name")
    if {row['name'] for row in databases} != set(TABLES):
        raise ValueError('Expected Hikyuu databases were not found')
    if {(row['database'], row['name']) for row in tables} != {
            (database, table) for database, names in TABLES.items() for table in names}:
        raise ValueError('Expected Hikyuu tables were not found')
    relevant_mounts = {}
    for row in tables:
        row['host_data_paths'] = [host_path(path, mounts) for path in row['data_paths']]
        if not row['data_paths'] or any(path is None for path in row['host_data_paths']):
            raise ValueError('A Hikyuu table data path has no Docker host mount')
        for path in row['data_paths']:
            for mount in mounts:
                destination = PurePosixPath(mount['Destination'])
                candidate = PurePosixPath(path)
                if candidate == destination or destination in candidate.parents:
                    relevant_mounts[mount['Destination']] = {
                        'type': mount['Type'],
                        'container_path': mount['Destination'],
                        'host_path': mount['Source'],
                    }
    print(json.dumps({
        'status': 'HIKYUU_STORAGE_LOCATION_VERIFIED_NO_WRITES',
        'production_writes': False,
        'container': 'quant-clickhouse',
        'local_endpoint': auth['url'],
        'databases': databases,
        'mounts': sorted(relevant_mounts.values(), key=lambda item: item['container_path']),
        'tables': tables,
    }, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
