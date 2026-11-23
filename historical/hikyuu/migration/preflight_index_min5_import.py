"""Pinned contract and read-only helpers for the 5-minute index import."""
from collections import Counter
import hashlib
import json
import math
from pathlib import Path

from audit_index_target_scope import target_filter
from import_first_minute_day import COLUMNS
from test_qmt_isolated import BASE


SOURCE = BASE / 'index_min5_source_preflight/run_u0gmy59k'
EXPECTED_MANIFEST_SHA256 = '021b83986420a649c10b1894bb9d226d697155dfba1b19b46fa6b3d654dad6d3'
EXPECTED_CANDIDATE_SHA256 = 'c83368b49a823d0e71203498fe5609577e046bdad17344fade746d1fc61dc699'
EXPECTED_EXCEPTIONS_SHA256 = 'b330806990fdafe568bb843280723de8e083d4c6a2b6ea59f8f9073afa7238bb'
EXPECTED_IDENTITIES = 575
EXPECTED_ARCHIVE_ROWS = 16416731
EXPECTED_TAIL_ROWS = 324288
EXPECTED_ROWS = 16741019
EXPECTED_ROWS_BY_MARKET = {'BJ': 30096, 'SH': 6147822, 'SZ': 10563101}
EXPECTED_TAIL_ROWS_BY_MARKET = {'BJ': 576, 'SH': 120384, 'SZ': 203328}
EXPECTED_SOURCE_STATUSES = {'SOURCE_EMPTY': 12, 'TAIL_BARS': 563}
EXPECTED_COVERAGE = Counter(COMPOSED=563, ARCHIVE_ONLY=2, UNAVAILABLE=10)
EXPECTED_ARCHIVE_EXCEPTIONS = 205
EXPECTED_TAIL_EXCEPTIONS = 12
EXPECTED_EXCEPTIONS = 217
LIVE_TABLE = 'min5_k'
LIVE_UUID = 'f3f9abd6-249c-457f-a6a6-7280ac0e3e14'
STAGE_TABLE = 'index_min5_stage_20261016'
MANIFEST_FIELDS = {
    'market', 'code', 'coverage', 'archive_status', 'archive_rows',
    'archive_first', 'archive_last', 'archive_sha256', 'tail_status',
    'tail_rows', 'tail_first', 'tail_last', 'archive_ohlc_exceptions',
    'tail_ohlc_exceptions'}


def sha256_file(path):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def load_source():
    report = json.loads((SOURCE / 'report.json').read_text(encoding='utf-8'))
    manifest_path = SOURCE / 'manifest.jsonl'
    candidate_path = SOURCE / 'candidate.jsonl'
    exceptions_path = SOURCE / 'ohlc-exceptions.jsonl'
    raw_manifest = manifest_path.read_bytes()
    if (report.get('status')
            != 'INDEX_5MIN_SOURCE_AND_IMPORT_PREFLIGHT_VERIFIED_NO_WRITES'
            or report.get('production_writes') is not False
            or int(report.get('archive_rows', -1)) != EXPECTED_ARCHIVE_ROWS
            or int(report.get('tail_rows', -1)) != EXPECTED_TAIL_ROWS
            or int(report.get('source_rows', -1)) != EXPECTED_ROWS
            or report.get('source_rows_by_market') != EXPECTED_ROWS_BY_MARKET
            or report.get('tail_rows_by_market') != EXPECTED_TAIL_ROWS_BY_MARKET
            or report.get('source_statuses') != EXPECTED_SOURCE_STATUSES
            or Counter(report.get('coverage', {})) != EXPECTED_COVERAGE
            or int(report.get('source_errors', -1)) != 0
            or int(report.get('combined_ohlc_exception_rows', -1))
            != EXPECTED_EXCEPTIONS
            or int(report.get('archive_ohlc_exception_rows', -1))
            != EXPECTED_ARCHIVE_EXCEPTIONS
            or int(report.get('tail_ohlc_exception_rows', -1))
            != EXPECTED_TAIL_EXCEPTIONS
            or report.get('tail_candidate_sha256') != EXPECTED_CANDIDATE_SHA256
            or report.get('tail_exceptions_sha256') != EXPECTED_EXCEPTIONS_SHA256
            or report.get('composed_manifest_sha256') != EXPECTED_MANIFEST_SHA256
            or int(report.get('live_rows', -1)) != 0
            or report.get('stage_table_exists') is not False
            or int(report.get('capacity_headroom_bytes', 0)) <= 0
            or Path(report.get('report_directory', '')) != SOURCE
            or hashlib.sha256(raw_manifest).hexdigest()
            != EXPECTED_MANIFEST_SHA256
            or sha256_file(candidate_path) != EXPECTED_CANDIDATE_SHA256
            or sha256_file(exceptions_path) != EXPECTED_EXCEPTIONS_SHA256):
        raise ValueError('Pinned composed 5-minute source changed')
    rows = [json.loads(line) for line in raw_manifest.splitlines()]
    identities = [(row.get('market'), row.get('code')) for row in rows]
    coverage, by_market = Counter(), Counter()
    archive_rows = tail_rows = exceptions = 0
    for row in rows:
        if set(row) != MANIFEST_FIELDS:
            raise ValueError('Unexpected composed 5-minute manifest fields')
        archive_status = row['archive_status']
        archive_count = int(row['archive_rows'])
        tail_count = int(row['tail_rows'])
        expected_state = (
            'COMPOSED' if archive_status == 'SCANNED' and tail_count
            else 'ARCHIVE_ONLY' if archive_status == 'SCANNED'
            else 'TDX_ONLY_RETAINED' if tail_count else 'UNAVAILABLE')
        archive_hash = row['archive_sha256']
        if (row['coverage'] != expected_state
                or archive_status not in {'SCANNED', 'NODE_MISSING'}
                or archive_count < 0 or tail_count < 0
                or (archive_status == 'SCANNED'
                    and (not isinstance(archive_hash, str)
                         or len(archive_hash) != 64))
                or (archive_status == 'NODE_MISSING'
                    and (archive_count or archive_hash is not None))):
            raise ValueError('Invalid composed 5-minute manifest row')
        coverage[row['coverage']] += 1
        by_market[row['market']] += archive_count + tail_count
        archive_rows += archive_count
        tail_rows += tail_count
        exceptions += (int(row['archive_ohlc_exceptions'])
                       + int(row['tail_ohlc_exceptions']))
    if (len(rows) != EXPECTED_IDENTITIES
            or identities != sorted(set(identities))
            or coverage != EXPECTED_COVERAGE
            or dict(sorted(by_market.items())) != EXPECTED_ROWS_BY_MARKET
            or archive_rows != EXPECTED_ARCHIVE_ROWS
            or tail_rows != EXPECTED_TAIL_ROWS
            or exceptions != EXPECTED_EXCEPTIONS):
        raise ValueError('Composed 5-minute source totals changed')
    return rows, EXPECTED_ROWS_BY_MARKET.copy()


def schema(db, table):
    return db.rows("SELECT engine,create_table_query,uuid FROM system.tables "
                   "WHERE database='hku_data' AND name='" + table + "'")


def columns(db, table):
    return [(row['name'], row['type']) for row in db.rows(
        "SELECT name,type FROM system.columns WHERE database='hku_data' AND `table`='"
        + table + "' ORDER BY position")]


def validate_table(db, table, expected_uuid=None):
    definition = schema(db, table)
    if (len(definition) != 1 or definition[0]['engine'] != 'MergeTree'
            or columns(db, table) != COLUMNS
            or 'PARTITION BY (market, toYear(date) - (toYear(date) % 10))'
            not in definition[0]['create_table_query']
            or 'ORDER BY (market, code, date)' not in definition[0]['create_table_query']
            or (expected_uuid is not None and definition[0]['uuid'] != expected_uuid)):
        raise ValueError('Unexpected schema for hku_data.' + table)
    mutations = db.rows("SELECT count() AS n FROM system.mutations WHERE database='hku_data' "
                        "AND `table`='" + table + "' AND NOT is_done")
    if len(mutations) != 1 or int(mutations[0]['n']):
        raise ValueError('Pending mutation on hku_data.' + table)
    return definition[0]


def target_scope(db, table, keys, scan_live=False):
    if table not in (LIVE_TABLE, STAGE_TABLE):
        raise ValueError('Unsafe 5-minute index table')
    rows = db.rows(
        "SELECT market,count() AS rows,uniqExact(tuple(code,date)) AS unique_keys "
        "FROM hku_data." + table + " WHERE (market,code) IN "
        + target_filter(keys) + " GROUP BY market ORDER BY market",
        target_scan=scan_live)
    result = {market: 0 for market in ('BJ', 'SH', 'SZ')}
    for row in rows:
        if row['market'] not in result or int(row['rows']) != int(row['unique_keys']):
            raise ValueError('Duplicate or unexpected 5-minute index rows')
        result[row['market']] = int(row['rows'])
    return result


def capacity(db, source_rows):
    parts = db.rows("SELECT sum(rows) AS rows,sum(bytes_on_disk) AS bytes "
                    "FROM system.parts WHERE database='hku_data' AND `table`='min5_k' "
                    "AND active")
    disks = db.rows("SELECT name,free_space,total_space FROM system.disks ORDER BY name")
    if len(parts) != 1 or not disks:
        raise ValueError('ClickHouse 5-minute capacity metadata unavailable')
    rows, size = int(parts[0]['rows']), int(parts[0]['bytes'])
    default = [row for row in disks if row['name'] == 'default']
    if rows <= 0 or size <= 0 or len(default) != 1:
        raise ValueError('ClickHouse 5-minute storage ratio unavailable')
    one_copy = math.ceil(source_rows * (size / rows) * 1.25)
    peak = one_copy * 2
    free = int(default[0]['free_space'])
    return dict(estimated_one_copy_bytes=one_copy,
                estimated_peak_bytes=peak,
                default_disk_free_bytes=free,
                capacity_headroom_bytes=free - peak)
