"""Final read-only acceptance of the completed Hikyuu migration."""
from contextlib import redirect_stdout
import datetime as dt
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile

from audit_cross_account_availability import BASE_EXPECTED, check_table
from audit_daily_completion import (
    FIRST, LAST, SOURCE_SCAN_LIMIT, receipt_totals, source_counts_query,
)
from audit_history_finance_target_full import audit_target
from audit_hikyuu_daily_release import (
    accepted_expectations, load_tdx_equity_repair, verify_daily_targets)
from audit_index_day_composed_source import (
    compare as compare_day, compose as compose_day, load_archive, load_tdx,
    target_rows as target_day_rows)
from audit_index_min1_stage_full import EXPECTED_STAGE_ROWS as MIN1_ROWS
from audit_index_target_scope import audit as audit_index_scope
from audit_index_target_scope import target_filter
from audit_minute_completion import (
    published_days_query, receipt_totals as minute_receipt_totals)
from audit_official_history_finance_archives import eligible_entries
from build_index_min1_stage import ROW_BYTES as MIN1_ROW_BYTES
from build_index_min5_stage_all import (
    ROW_BYTES as MIN5_ROW_BYTES)
from collect_index_day_source import EXPECTED_IDENTITY_SHA256, source_identity
from download_official_history_finance import load_pinned_manifest
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from import_index_day_sz import LIVE_UUID as DAY_UUID, validate_schema as validate_day
from hikyuu_daily_incremental import (
    FIELDS, client_verify, enabled_periods, load_registry, rowbinary_query)
from preflight_index_min1_import import (
    EXPECTED_COVERAGE as MIN1_COVERAGE, EXPECTED_EXCEPTIONS as MIN1_EXCEPTIONS,
    EXPECTED_ROWS as MIN1_TOTAL, LIVE_TABLE as MIN1_TABLE,
    LIVE_UUID as MIN1_UUID, load_source as load_min1_source,
    validate_table as validate_min1_table)
from preflight_index_min5_import import (
    EXPECTED_COVERAGE as MIN5_COVERAGE, EXPECTED_EXCEPTIONS as MIN5_EXCEPTIONS,
    EXPECTED_ROWS as MIN5_TOTAL, EXPECTED_ROWS_BY_MARKET as MIN5_ROWS,
    LIVE_TABLE as MIN5_TABLE, LIVE_UUID as MIN5_UUID,
    load_source as load_min5_source, validate_table as validate_min5_table)
from probe_qmt_920680 import READER
from publish_index_min1 import (
    EXPECTED_HASHES as MIN1_HASHES, client_verify as min1_client_verify,
    validate_stage_audit)
from publish_index_min5 import (
    EXPECTED_HASHES as MIN5_HASHES, client_verify as min5_client_verify,
    validate_stage_build)
from review_official_history_finance_anomalies import (
    PINNED_AUDIT_DIR, load_audit)
from prepare_hikyuu_daily_incremental import metadata_checks
from replace_index_klines_with_tdx import (
    SOURCE_POLICY as INDEX_TDX_SOURCE_POLICY,
    index_scope_stats as replacement_index_scope_stats,
    replacement_receipt,
)
from test_qmt_isolated import BASE


CONTROL = BASE / 'final_migration_audit'
FINANCE_MANIFEST = BASE / 'official_history_manifest_4j9gad4l'
EXPECTED_DAY_COMPARISON = {
    'exact': 351155, 'missing': 0, 'conflicting': 1109, 'unexpected': 12}
EXPECTED_DAY_BY_MARKET = {
    'BJ': {'exact': 627, 'missing': 0, 'conflicting': 0, 'unexpected': 0},
    'SH': {'exact': 129856, 'missing': 0, 'conflicting': 1109, 'unexpected': 12},
    'SZ': {'exact': 220672, 'missing': 0, 'conflicting': 0, 'unexpected': 0},
}


def expected_day_uuid():
    replacement = replacement_receipt(required=False)
    if replacement:
        return replacement['receipt']['live_uuids']['day_k']
    repair = load_tdx_equity_repair(required=False)
    if repair:
        return repair['receipt']['live_uuids']['day_k']
    receipt = BASE / 'day_k_restore_20261016/switch.json'
    if not receipt.exists():
        return DAY_UUID
    data = json.loads(receipt.read_text(encoding='utf-8'))
    if (data.get('status') != 'DAY_K_RESTORED_AND_FULLY_VERIFIED'
            or data.get('production_writes') is not True
            or data.get('backup_uuid') != DAY_UUID
            or not data.get('restored_uuid')):
        raise ValueError('Day restoration receipt is incomplete')
    return data['restored_uuid']


def verify_market_hashes(db, table, keys, expected_rows, expected_hashes,
                         row_bytes, digest):
    result = {}
    for market in ('BJ', 'SH', 'SZ'):
        market_keys = [key for key in keys if key[0] == market]
        rows, size, value = digest(db, table, market_keys)
        if (rows != expected_rows[market] or size != rows * row_bytes
                or value != expected_hashes[market]):
            raise ValueError('Final index hash differs: ' + table + ' ' + market)
        result[market] = dict(rows=rows, sha256=value)
    return result


def historical_index_digest(db, table, keys, row_bytes):
    query = ("SELECT " + ','.join(FIELDS) + " FROM hku_data." + table
             + " WHERE (market,code) IN " + target_filter(keys)
             + " AND date<toDateTime('2026-10-10 00:00:00')"
             + " ORDER BY market,code,date")
    value = rowbinary_query(db, query)
    if value['bytes'] % row_bytes:
        raise ValueError('Unexpected historical index RowBinary width')
    return value['bytes'] // row_bytes, value['bytes'], value['sha256']


def audit_daily_index(db, keys):
    import h5py

    archive, _ = load_archive(h5py, keys)
    tdx, statuses, _, candidate_hash = load_tdx()
    if set(statuses) != set(keys):
        raise ValueError('Daily source identity scope changed')
    candidate, _, fallback = compose_day(archive, tdx, statuses)
    target = target_day_rows(db, keys)
    comparison, _ = compare_day(candidate, target)
    if (len(candidate) != 352264 or len(target) != 352276
            or comparison['counts'] != EXPECTED_DAY_COMPARISON
            or comparison['by_market'] != EXPECTED_DAY_BY_MARKET):
        raise ValueError('Final daily index acceptance differs')
    return dict(source_rows=len(candidate), live_rows=len(target),
                tdx_source_sha256=candidate_hash,
                comparison=comparison['counts'],
                by_market=comparison['by_market'],
                archive_fallback_rows_by_market=fallback)


def audit_minute_indices(db, keys):
    repair = load_tdx_equity_repair(required=False)
    min1_uuid = (repair['receipt']['live_uuids']['min_k']
                 if repair else MIN1_UUID)
    min5_uuid = (repair['receipt']['live_uuids']['min5_k']
                 if repair else MIN5_UUID)
    validate_stage_audit()
    _, min1_source_rows = load_min1_source()
    if min1_source_rows != MIN1_ROWS or sum(min1_source_rows.values()) != MIN1_TOTAL:
        raise ValueError('Pinned 1-minute source totals changed')
    validate_min1_table(db, MIN1_TABLE, min1_uuid)
    min1 = verify_market_hashes(
        db, MIN1_TABLE, keys, MIN1_ROWS, MIN1_HASHES,
        MIN1_ROW_BYTES,
        lambda database, table, selected: historical_index_digest(
            database, table, selected, MIN1_ROW_BYTES))

    validate_stage_build()
    _, min5_source_rows = load_min5_source()
    if min5_source_rows != MIN5_ROWS or sum(min5_source_rows.values()) != MIN5_TOTAL:
        raise ValueError('Pinned 5-minute source totals changed')
    validate_min5_table(db, MIN5_TABLE, min5_uuid)
    min5 = verify_market_hashes(
        db, MIN5_TABLE, keys, MIN5_ROWS, MIN5_HASHES,
        MIN5_ROW_BYTES,
        lambda database, table, selected: historical_index_digest(
            database, table, selected, MIN5_ROW_BYTES))
    return {
        '1MIN': dict(rows=MIN1_TOTAL, by_market=min1,
                     coverage=dict(sorted(MIN1_COVERAGE.items())),
                     retained_ohlc_exceptions=MIN1_EXCEPTIONS),
        '5MIN': dict(rows=MIN5_TOTAL, by_market=min5,
                     coverage=dict(sorted(MIN5_COVERAGE.items())),
                     retained_ohlc_exceptions=MIN5_EXCEPTIONS),
    }


def replacement_baseline_stats(db, table, keys, cutoff):
    rows = db.rows(
        "SELECT market,count() AS rows,uniqExact(tuple(code,date)) AS unique_keys "
        "FROM hku_data." + table + " WHERE (market,code) IN "
        + target_filter(keys) + " AND date<toDateTime('" + cutoff
        + " 00:00:00') GROUP BY market ORDER BY market",
        target_scan=table != 'day_k',max_rows_to_read=50000000 if table=='day_k' else None)
    result = {market: {'rows': 0, 'unique_keys': 0}
              for market in ('BJ', 'SH', 'SZ')}
    for row in rows:
        result[row['market']] = {
            'rows': int(row['rows']), 'unique_keys': int(row['unique_keys'])}
    if any(value['rows'] != value['unique_keys'] for value in result.values()):
        raise ValueError('Duplicate replacement-baseline index key: ' + table)
    return result


def replacement_baseline_digest(db, table, market, keys, cutoff):
    selected = [key for key in keys if key[0] == market]
    query = ('SELECT ' + ','.join(FIELDS) + ' FROM hku_data.' + table
             + ' WHERE (market,code) IN ' + target_filter(selected)
             + " AND date<toDateTime('" + cutoff
             + " 00:00:00') ORDER BY market,code,date")
    from hikyuu_extended_history import baseline_query
    return baseline_query(db, query, {'day_k':'DAY','min_k':'1MIN','min5_k':'5MIN'}[table],original=rowbinary_query)


def post_replacement_index_rows(release, period, captured_through):
    values = {market: 0 for market in ('BJ', 'SH', 'SZ')}
    for accepted in release['releases']:
        planned = {item['name']: item for item in accepted['plan']['periods']}
        if period not in planned:
            continue
        for item in planned[period]['index']['files']:
            if item['day'] > captured_through:
                for market, rows in item['rows_by_market'].items():
                    values[market] += int(rows)
    return values


def audit_tdx_only_indices(db, keys, replacement, daily_release):
    """Verify all live index rows against the pinned all-TDX replacement."""
    receipt, plan = replacement['receipt'], replacement['plan']
    by_name = {item['name']: item for item in plan['periods']}
    captured_through = receipt['captured_through']
    cutoff = (dt.date.fromisoformat(captured_through)
              + dt.timedelta(days=1)).isoformat()
    result = {}
    from hikyuu_extended_history import count as extended_count
    from hikyuu_daily_incremental import epoch_from_stamp
    for period, table in (('DAY', 'day_k'), ('1MIN', 'min_k'),
                          ('5MIN', 'min5_k')):
        item = by_name[period]
        published = receipt['periods'][period]
        if (item['target_table'] != table
                or published['target_table'] != table
                or int(published['source_rows']) != int(item['source_rows'])
                or published['source_rows_by_market']
                != item['source_rows_by_market']
                or published['market_rowbinary'] != item['market_rowbinary']):
            raise ValueError('Pinned TDX-only index receipt differs: ' + period)
        if period == 'DAY':
            validate_day(db, table, receipt['live_uuids'][table])
        elif period == '1MIN':
            validate_min1_table(db, table, receipt['live_uuids'][table])
        else:
            validate_min5_table(db, table, receipt['live_uuids'][table])
        baseline = replacement_baseline_stats(db, table, keys, cutoff)
        full = replacement_index_scope_stats(db, table, keys)
        appended = post_replacement_index_rows(
            daily_release, period, captured_through)
        markets = {}
        for market in ('BJ', 'SH', 'SZ'):
            expected = item['market_rowbinary'][market]
            extended = extended_count(period,kind='INDEX',market=market)
            extended_before = extended_count(period,kind='INDEX',market=market,
                before=epoch_from_stamp(int(cutoff.replace('-',''))*10000))
            actual = replacement_baseline_digest(
                db, table, market, keys, cutoff)
            if (baseline[market]['rows'] != int(expected['rows'])+extended_before
                    or actual != {name: expected[name]
                                  for name in ('bytes', 'sha256')}
                    or full[market]['rows']
                    != int(expected['rows']) + appended[market]+extended):
                raise ValueError('Live TDX-only index payload differs: '
                                 + period + ' ' + market)
            markets[market] = dict(
                                   rows=full[market]['rows'],
                                   baseline_rows=int(expected['rows']),
                                   appended_rows=appended[market],
                                   extended_tdx_rows=extended,
                                   sha256=expected['sha256'])
        result[period] = dict(
            rows=sum(value['rows'] for value in markets.values()),
            baseline_rows=int(item['source_rows']), by_market=markets,
            identities_with_rows=int(item['source_identities_with_rows']),
            empty_identities=int(item['source_empty_identities']),
            skipped_invalid_rows=int(item['skipped_invalid_rows']),
            retained_1500_exceptions=int(item['retained_1500_exceptions']))
    return result


def audit_stock_receipts(source_db, table_rows, index_rows, daily_totals=None, fund_rows=None):
    fund_rows = fund_rows or {}
    daily_totals = daily_totals or {
        name: {'stock_rows': 0} for name in ('DAY', '1MIN', '5MIN')}
    daily_receipts = receipt_totals(BASE)
    daily_source = {
        row['day']: int(row['rows']) for row in source_db.rows(
            source_counts_query(), max_rows_to_read=SOURCE_SCAN_LIMIT)}
    if (daily_source != daily_receipts or len(daily_receipts) != 627
            or min(daily_receipts) != FIRST.isoformat()
            or max(daily_receipts) != LAST.isoformat()):
        raise ValueError('Final daily stock source and receipts differ')
    published_days = {row['day'] for row in source_db.rows(
        published_days_query(), max_rows_to_read=SOURCE_SCAN_LIMIT)}
    if published_days != set(daily_receipts):
        raise ValueError('Published stock trading days differ from daily receipts')
    result = {'DAY': dict(days=len(daily_receipts),
                          history_rows=sum(daily_receipts.values()),
                          daily_rows=int(daily_totals['DAY']['stock_rows']))}
    result['DAY']['rows'] = result['DAY']['history_rows'] + result['DAY']['daily_rows']
    from hikyuu_extended_history import count as extended_count
    result['DAY']['extended_tdx_rows'] = extended_count('DAY',kind='EQUITY')
    result['DAY']['rows'] += result['DAY']['extended_tdx_rows']
    for period, label, table in (
            ('1m', '1MIN', 'hku_data.min_k'),
            ('5m', '5MIN', 'hku_data.min5_k')):
        dates, rows = minute_receipt_totals(period)
        if dates != published_days:
            raise ValueError('Final stock minute receipt dates differ: ' + period)
        result[label] = dict(days=len(dates), history_rows=rows,
                             daily_rows=int(daily_totals[label]['stock_rows']))
        result[label]['extended_tdx_rows'] = extended_count(label,kind='EQUITY')
        result[label]['rows'] = rows + result[label]['daily_rows'] + result[label]['extended_tdx_rows']
        if table_rows[table] - index_rows[label] - fund_rows.get(label, 0) != result[label]['rows']:
            raise ValueError('Combined target minus index differs from stock receipts: '
                             + period)
    if table_rows['hku_data.day_k'] - index_rows['DAY'] - fund_rows.get('DAY', 0) != result['DAY']['rows']:
        raise ValueError('Combined daily target minus index differs from stock receipts')
    return result


def audit_finance(db, output):
    entries, _ = load_pinned_manifest(FINANCE_MANIFEST)
    reports = load_audit(PINNED_AUDIT_DIR, eligible_entries(entries))
    finance_output = output / 'historyfinance'
    with redirect_stdout(io.StringIO()):
        audit_target(db, reports, finance_output)
    result = json.loads(
        (finance_output / 'progress.json').read_text(encoding='utf-8'))
    if (result.get('status') != 'FULL_TARGET_MULTISET_VERIFIED_NO_WRITES'
            or int(result.get('matched_files', -1)) != 147
            or int(result.get('matched_rows', -1)) != 303597):
        raise ValueError('Final historyfinance audit differs')
    return dict(status=result['status'], files=147, rows=303597)


def console(report):
    output = {name: report[name] for name in (
        'status', 'production_writes', 'operator_login', 'accepted_through',
        'table_rows', 'index_source_policy',
        'stock_kline_rows', 'index_kline_rows', 'fund_kline_rows', 'historyfinance',
        'client_sample_rows', 'known_gaps', 'report_directory') if name in report}
    if 'daily_release' in report:
        release = report['daily_release']
        output['daily_release'] = {
            name: release[name] for name in (
                'through', 'dates', 'releases', 'verified_steps',
                'market_last_date') if name in release}
        output['daily_release']['periods'] = {
            name: {field: int(item.get(field, 0))
                   for field in ('stock_rows', 'index_rows')}
            for name, item in release.get('periods', {}).items()
            if int(item.get('stock_rows', 0)) or int(item.get('index_rows', 0))}
    if 'error' in report:
        output['error'] = report['error']
    print(json.dumps(output, ensure_ascii=False, indent=2), flush=True)


def main():
    if os.name != 'posix' or os.environ.get('SUDO_USER') != 'chenhao':
        raise ValueError('Run with sudo from the chenhao login')
    CONTROL.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=CONTROL))
    os.chmod(output, 0o755)
    report = dict(status='STARTED', production_writes=False,
                  operator_login='chenhao', report_directory=str(output))
    durable_json(output / 'report.json', report)
    try:
        auth = json.loads(subprocess.check_output(
            ['sudo', '-n', 'python3', '-c', READER], text=True))
        db = MinuteDB(auth)
        source_db = db
        keys, identity_hash = source_identity(db)
        if len(keys) != 575 or identity_hash != EXPECTED_IDENTITY_SHA256:
            raise ValueError('Final index identity directory changed')

        validate_day(db, 'day_k', expected_day_uuid())
        scope = audit_index_scope(db)
        if scope['status'] != 'INDEX_TARGET_SCOPE_AUDITED_NO_WRITES':
            raise ValueError('Final index target schema differs')

        table_expected, daily_release = accepted_expectations(BASE_EXPECTED)
        accepted_through = max(daily_release['dates'])
        from hikyuu_extended_history import first_dates
        earliest = first_dates()
        table_details = {
            table: check_table(db, table, expected, accepted_through, first=earliest.get(table,'2024-03-07'))
            for table, expected in table_expected.items()}
        table_rows = {table: sum(int(row['rows']) for row in rows)
                      for table, rows in table_details.items()}
        part_rows = {row['table']: int(row['rows']) for row in db.rows(
            "SELECT `table`,sum(rows) AS rows FROM system.parts "
            "WHERE database='hku_data' AND active=1 "
            "AND `table` IN ('day_k','min_k','min5_k') GROUP BY `table`")}
        if any(part_rows.get(table.rsplit('.', 1)[1]) != table_rows[table]
               for table in ('hku_data.day_k', 'hku_data.min_k',
                             'hku_data.min5_k')):
            raise ValueError('Active K-line part rows differ from target scans')
        report['table_rows'] = table_rows
        report['active_part_rows'] = part_rows
        report['accepted_through'] = accepted_through
        from hikyuu_extended_history import verify_targets as verify_extension
        extension = verify_extension(db)
        if extension:
            report['extended_history'] = extension

        report['daily_release'] = verify_daily_targets(db, daily_release)
        metadata_output = output / 'metadata'
        metadata_output.mkdir()
        report['metadata'] = metadata_checks(db, metadata_output)
        if report['metadata'].get('ready') is not True:
            raise ValueError('Final daily metadata sources are not ready')

        replacement = replacement_receipt(required=False)
        daily_totals = daily_release['totals']
        if replacement:
            report['index_source_policy'] = INDEX_TDX_SOURCE_POLICY
            report['index_kline'] = audit_tdx_only_indices(
                db, keys, replacement, daily_release)
            index_rows = {name: int(detail['rows'])
                          for name, detail in report['index_kline'].items()}
        else:
            day = audit_daily_index(db, keys)
            minute = audit_minute_indices(db, keys)
            report['index_kline'] = {'DAY': day, **minute}
            index_rows = {
                'DAY': day['live_rows'] + daily_totals['DAY']['index_rows'],
                '1MIN': minute['1MIN']['rows']
                + daily_totals['1MIN']['index_rows'],
                '5MIN': minute['5MIN']['rows']
                + daily_totals['5MIN']['index_rows']}
        report['index_kline_rows'] = index_rows
        from hikyuu_fund_release import load_fund_release, verify_fund_targets
        fund_rows = verify_fund_targets(db, load_fund_release(), extension_verified=True)
        if fund_rows:
            report['fund_kline_rows'] = fund_rows
        report['stock_kline'] = audit_stock_receipts(
            source_db, table_rows, index_rows, daily_totals, fund_rows)
        report['stock_kline_rows'] = {
            period: detail['rows'] for period, detail in report['stock_kline'].items()}

        report['historyfinance'] = audit_finance(db, output)
        report['client_sample_rows'] = {
            'DAY': min1_client_verify(db, auth, output, 'day_k', 'day-preflight'),
            '1MIN': min1_client_verify(db, auth, output, MIN1_TABLE, 'min-live'),
            '5MIN': min5_client_verify(db, auth, output, MIN5_TABLE, 'min5-live'),
            'LATEST_DAILY': client_verify(
                db, auth, output, enabled_periods(load_registry()), accepted_through),
        }
        if replacement:
            report['known_gaps'] = {
                name: {
                    'tdx_empty_identities': detail['empty_identities'],
                    'skipped_invalid_rows': detail['skipped_invalid_rows'],
                    'retained_1500_exceptions': detail['retained_1500_exceptions'],
                } for name, detail in report['index_kline'].items()}
            report['limitations'] = (
                'Index K-lines contain only the complete history currently exposed '
                'by the pinned Hikyuu/TDX endpoint. Older minute history and empty '
                'identities remain absent; no Mac HDF5 row is retained live.')
        else:
            report['known_gaps'] = {
                'DAY': {'unavailable_identities': 10,
                        'accepted_conflicting_rows': 1109,
                        'accepted_unexpected_rows': 12,
                        'missing_live_rows': 0},
                '1MIN': {'unavailable_identities': MIN1_COVERAGE['UNAVAILABLE'],
                         'archive_only_identities': MIN1_COVERAGE['ARCHIVE_ONLY'],
                         'retained_ohlc_exceptions': MIN1_EXCEPTIONS},
                '5MIN': {'unavailable_identities': MIN5_COVERAGE['UNAVAILABLE'],
                         'archive_only_identities': MIN5_COVERAGE['ARCHIVE_ONLY'],
                         'retained_ohlc_exceptions': MIN5_EXCEPTIONS},
                'tdx_minute_endpoint': ('no rows at offset 25600; earlier history '
                                        'uses pinned HDF5 archives'),
            }
        report['status'] = 'HIKYUU_MIGRATION_FINAL_VERIFIED_NO_WRITES'
    except Exception as exc:
        report.update(status='HIKYUU_MIGRATION_FINAL_AUDIT_STOPPED_NO_WRITES',
                      error=str(exc)[:500])
        raise
    finally:
        durable_json(output / 'report.json', report)
        console(report)


if __name__ == '__main__':
    main()
