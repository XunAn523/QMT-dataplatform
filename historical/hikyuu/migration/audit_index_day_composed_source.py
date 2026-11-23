"""Compose the pinned Hikyuu daily index sources and compare the live target.

The pinned official TDX capture is authoritative when it returned bars.  The
prepared HDF5 archive is an identity-level fallback only for a TDX error or
empty response.  This script writes reports and a deterministic candidate under
artifacts; it never writes ClickHouse.
"""
from collections import Counter
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
from zoneinfo import ZoneInfo

from audit_index_archive_inventory import ARCHIVES, END, START
from audit_index_target_scope import DAY_COLUMNS, target_filter
from collect_index_day_source import EXPECTED_IDENTITY_SHA256, source_identity
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


TDX_SOURCE = BASE / 'official_index_day_source/run_jqlh3n7w'
EXPECTED_TDX_SHA256 = 'a8ad306fe74e9a60a686d3a2785e5b997f8a5771218753d9e59639d80749bdae'
EXPECTED_ARCHIVE_ROWS = 345363
TARGET_FIELDS = ('open', 'high', 'low', 'close', 'amount', 'volume')
SHANGHAI = ZoneInfo('Asia/Shanghai')


def archive_timestamp_to_epoch(value, cache):
    day = value // 10000
    if day not in cache:
        cache[day] = int(datetime.strptime(str(day), '%Y%m%d').replace(
            tzinfo=SHANGHAI).timestamp())
    return cache[day] + (value % 10000 // 100) * 3600 + value % 100 * 60


def encoded_archive_row(market, code, raw, cache):
    values = {name: int(raw[source]) for name, source in (
        ('open', 'openPrice'), ('high', 'highPrice'), ('low', 'lowPrice'),
        ('close', 'closePrice'))}
    if not 0 < values['low'] <= min(values['open'], values['close']):
        raise ValueError('Invalid daily archive low: ' + market + code)
    if values['high'] < max(values['open'], values['close']):
        raise ValueError('Invalid daily archive high: ' + market + code)
    values['amount'] = int(raw['transAmount']) * 1000
    values['volume'] = int(raw['transCount']) * 1000
    if max(values[name] for name in TARGET_FIELDS[:4]) > 2**32 - 1:
        raise ValueError('Daily archive price overflow: ' + market + code)
    if max(values['amount'], values['volume']) > 2**64 - 1:
        raise ValueError('Daily archive turnover overflow: ' + market + code)
    return (market, code, archive_timestamp_to_epoch(int(raw['datetime']), cache)), values


def load_archive(h5py, keys):
    rows, last_by_identity, cache = {}, {}, {}
    for market in ('BJ', 'SH', 'SZ'):
        path = ARCHIVES / 'merge_fixed_day' / (market.lower() + '_day.h5')
        with h5py.File(path, 'r') as handle:
            for identity_market, code in keys:
                if identity_market != market:
                    continue
                name = '/data/' + market + code
                if name not in handle:
                    continue
                node = handle[name]
                for raw in node:
                    stamp = int(raw['datetime'])
                    if not START <= stamp < END:
                        continue
                    key, values = encoded_archive_row(market, code, raw, cache)
                    if key in rows:
                        raise ValueError('Duplicate daily archive key: ' + str(key))
                    rows[key] = values
                    last_by_identity[(market, code)] = key[2]
    if len(rows) != EXPECTED_ARCHIVE_ROWS:
        raise ValueError('Pinned daily archive row count changed')
    return rows, last_by_identity


def load_tdx():
    report = json.loads((TDX_SOURCE / 'report.json').read_text(encoding='utf-8'))
    content = (TDX_SOURCE / 'candidate.jsonl').read_bytes()
    digest = hashlib.sha256(content).hexdigest()
    if (digest != EXPECTED_TDX_SHA256 or report.get('candidate_sha256') != digest
            or report.get('identity_sha256') != EXPECTED_IDENTITY_SHA256
            or int(report.get('source_rows', -1)) != 351674
            or report.get('production_writes') is not False):
        raise ValueError('Pinned official TDX daily capture changed')
    statuses = {}
    for line in (TDX_SOURCE / 'per-index.jsonl').read_text(encoding='utf-8').splitlines():
        detail = json.loads(line)
        identity = (detail['market'], detail['code'])
        if identity in statuses:
            raise ValueError('Duplicate TDX status identity: ' + str(identity))
        statuses[identity] = detail['status']
    if len(statuses) != int(report['index_identities']):
        raise ValueError('TDX status identity count differs from report')
    rows = {}
    rows_by_identity = Counter()
    for line in content.splitlines():
        row = json.loads(line)
        key = (row['market'], row['code'], int(row['date']))
        if key in rows:
            raise ValueError('Duplicate TDX daily key: ' + str(key))
        rows[key] = {name: int(row[name]) for name in TARGET_FIELDS}
        rows_by_identity[key[:2]] += 1
    if len(rows) != int(report['source_rows']):
        raise ValueError('TDX daily capture count differs from report')
    for identity, status in statuses.items():
        if (status == 'BARS') != bool(rows_by_identity[identity]):
            raise ValueError('TDX status and candidate rows differ: ' + str(identity))
    return rows, statuses, report, digest


def compose(archive, tdx, statuses):
    candidate = dict(tdx)
    overlap = Counter()
    fallback = Counter()
    for key, values in archive.items():
        identity = key[:2]
        status = statuses.get(identity)
        if status == 'BARS':
            overlap['keys'] += 1
            if tdx.get(key) == values:
                overlap['exact'] += 1
            elif key in tdx:
                overlap['different'] += 1
                for field in TARGET_FIELDS:
                    overlap['different_' + field] += tdx[key][field] != values[field]
            else:
                overlap['archive_key_missing_from_tdx'] += 1
            continue
        if status not in ('SOURCE_ERROR', 'SOURCE_EMPTY', 'SOURCE_NONE'):
            raise ValueError('Unexpected TDX identity status: ' + str((identity, status)))
        if key in candidate:
            raise ValueError('Composed daily source duplicate: ' + str(key))
        candidate[key] = values
        fallback[key[0]] += 1
    return candidate, dict(overlap), dict(fallback)


def target_rows(db, keys):
    scope = target_filter(keys)
    sql = ("SELECT market,code,groupArray(tuple(toUnixTimestamp(date),open,high,low,close,"
           "amount,volume)) AS bars FROM hku_data.day_k WHERE date>=toDateTime('2024-03-07 00:00:00') "
           "AND date<toDateTime('2026-10-10 00:00:00') AND (market,code) IN " + scope
           + ' GROUP BY market,code ORDER BY market,code')
    result = {}
    for group in db.rows(sql):
        for bar in group['bars']:
            key = (group['market'], group['code'], int(bar[0]))
            if key in result:
                raise ValueError('Duplicate live daily index key: ' + str(key))
            result[key] = dict(zip(TARGET_FIELDS, map(int, bar[1:])))
    return result


def compare(candidate, target):
    counts = Counter()
    examples = {'missing': [], 'conflicting': [], 'unexpected': []}
    details = {}
    for key in sorted(set(candidate) | set(target)):
        market, code, epoch = key
        expected, actual = candidate.get(key), target.get(key)
        if expected is None:
            status = 'unexpected'
        elif actual is None:
            status = 'missing'
        elif expected != actual:
            status = 'conflicting'
        else:
            status = 'exact'
        counts[status] += 1
        counts[market + '_' + status] += 1
        identity = (market, code)
        per = details.setdefault(identity, Counter())
        per[status] += 1
        if status != 'exact' and len(examples[status]) < 20:
            item = dict(market=market, code=code, date=epoch,
                        expected=expected, actual=actual)
            if status == 'conflicting':
                item['different_fields'] = [name for name in TARGET_FIELDS
                                            if expected[name] != actual[name]]
            examples[status].append(item)
    per_market = {market: {status: counts[market + '_' + status]
                           for status in ('exact', 'missing', 'conflicting', 'unexpected')}
                  for market in ('BJ', 'SH', 'SZ')}
    per_identity = [dict(market=market, code=code, **dict(values))
                    for (market, code), values in sorted(details.items())]
    return dict(counts={status: counts[status] for status in
                        ('exact', 'missing', 'conflicting', 'unexpected')},
                by_market=per_market, examples=examples), per_identity


def write_candidate(path, candidate):
    digest = hashlib.sha256()
    with path.open('wb') as stream:
        for (market, code, date), values in sorted(candidate.items()):
            row = dict(market=market, code=code, date=date, **values)
            data = (json.dumps(row, separators=(',', ':')) + '\n').encode()
            stream.write(data)
            digest.update(data)
        stream.flush()
        os.fsync(stream.fileno())
    return digest.hexdigest()


def main():
    import h5py

    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    db = MinuteDB(auth)
    keys, identity_hash = source_identity(db)
    schema = db.rows("SELECT engine,create_table_query,uuid FROM system.tables "
                     "WHERE database='hku_data' AND name='day_k'")
    columns = db.rows("SELECT name,type FROM system.columns WHERE database='hku_data' "
                      "AND `table`='day_k' ORDER BY position")
    if (len(schema) != 1 or schema[0]['engine'] != 'MergeTree'
            or 'ORDER BY (market, code, date)' not in schema[0]['create_table_query']
            or [(row['name'], row['type']) for row in columns] != DAY_COLUMNS):
        raise ValueError('Live daily target schema changed')
    mutations = db.rows("SELECT count() AS n FROM system.mutations WHERE database='hku_data' "
                        "AND `table`='day_k' AND NOT is_done")
    if len(mutations) != 1 or int(mutations[0]['n']):
        raise ValueError('Pending day_k mutation')
    archive, last_by_identity = load_archive(h5py, keys)
    tdx, statuses, tdx_report, tdx_hash = load_tdx()
    if set(statuses) != set(keys):
        raise ValueError('Pinned TDX identity scope differs from live index scope')
    candidate, overlap, fallback = compose(archive, tdx, statuses)
    target = target_rows(db, keys)
    comparison, per_identity = compare(candidate, target)
    parent = BASE / 'index_day_composed_source'
    parent.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='run_', dir=parent))
    candidate_hash = write_candidate(out / 'candidate.jsonl', candidate)
    with (out / 'per-index-comparison.jsonl').open('w', encoding='utf-8') as stream:
        for row in per_identity:
            stream.write(json.dumps(row, ensure_ascii=False) + '\n')
    has_differences = any(comparison['counts'][name]
                          for name in ('missing', 'conflicting', 'unexpected'))
    report = dict(status=('INDEX_DAY_COMPOSED_SOURCE_TARGET_DIFFERENCES_NO_WRITES'
                          if has_differences else
                          'INDEX_DAY_COMPOSED_SOURCE_TARGET_EXACT_NO_WRITES'),
                  production_writes=False, index_identities=len(keys),
                  identity_sha256=identity_hash, archive_rows=len(archive),
                  archive_identities=len(last_by_identity), tdx_rows=len(tdx),
                  tdx_candidate_sha256=tdx_hash,
                  tdx_source_statuses=tdx_report['source_statuses'],
                  tdx_overlap_with_archive=overlap,
                  archive_fallback_rows_by_market=fallback,
                  candidate_rows=len(candidate), candidate_sha256=candidate_hash,
                  target_rows=len(target), comparison=comparison,
                  target_schema=schema, report_directory=str(out),
                  source_policy=('Pinned official TDX capture is authoritative for identities with '
                                 'BARS; prepared HDF5 is an identity-level fallback for TDX error or '
                                 'empty response.'),
                  limitations=('Ten directory identities have no archive or TDX rows; SH880006 '
                               '2024-03-11 is absent because both sources reject or omit it.'))
    durable_json(out / 'report.json', report)
    summary = {name: report[name] for name in (
        'status', 'production_writes', 'candidate_rows', 'candidate_sha256',
        'target_rows', 'archive_fallback_rows_by_market', 'report_directory')}
    summary['comparison_counts'] = report['comparison']['counts']
    summary['comparison_by_market'] = report['comparison']['by_market']
    print(json.dumps(summary, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
