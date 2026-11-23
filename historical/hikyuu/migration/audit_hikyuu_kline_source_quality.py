"""Read-only provenance and quality audit for the live Hikyuu K-line tables.

The accepted policy is deliberately narrow:

* historical equity bars through 2026-10-09 are backed by QMT receipts;
* daily equity additions are backed by Hikyuu's pinned TDX capture;
* index bars must exactly match a pinned capture made by Hikyuu's TDX collector;
* rows originating only from the user-supplied Mac HDF5 archives are reported
  separately and never described as official Hikyuu/TDX data.

The audit performs no ClickHouse writes. Full evidence is stored in artifacts;
the terminal output is intentionally compact.
"""
from collections import Counter
import json
import os
from pathlib import Path, PurePosixPath
import subprocess
import tempfile

from audit_cross_account_availability import BASE_EXPECTED, check_table
from audit_hikyuu_daily_release import accepted_expectations, verify_daily_targets
from audit_hikyuu_migration_final import (
    EXPECTED_DAY_BY_MARKET, EXPECTED_DAY_COMPARISON, audit_minute_indices,
    audit_stock_receipts, audit_tdx_only_indices,
)
from audit_index_archive_inventory import ARCHIVES
from audit_index_day_composed_source import (
    compare as compare_day, compose as compose_day, load_archive, load_tdx,
    target_rows as target_day_rows,
)
from collect_index_day_source import EXPECTED_IDENTITY_SHA256, source_identity
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from replace_index_klines_with_tdx import replacement_receipt
from test_qmt_isolated import BASE


CONTROL = BASE / 'kline_source_quality_audit'
MAC_RAW_ROOT = PurePosixPath(
    '/data/projects/test_home/data-platform/data/hikyuu/history/raw/k线数据')
ARCHIVE_FILES = {
    'DAY': ('merge_fixed_day', 'day'),
    '1MIN': ('merge_fixed_1min', '1min'),
    '5MIN': ('merge_fixed_5min', '5min'),
}
MINUTE_ARCHIVE_ROWS = {'1MIN': 81909661, '5MIN': 16416731}
MINUTE_TDX_TAIL_ROWS = {'1MIN': 1486322, '5MIN': 324288}


def under(path, root):
    """Return whether a POSIX path is equal to or below root."""
    value = PurePosixPath(path)
    return value == root or root in value.parents


def classify_day_index(tdx, archive, target):
    """Classify each live historical index-day row by independent evidence."""
    counts = Counter()
    examples = {}
    for key, actual in sorted(target.items()):
        if tdx.get(key) == actual:
            label = 'TDX_EXACT'
        elif key in tdx and archive.get(key) == actual:
            label = 'MAC_MATCH_TDX_CONFLICT'
        elif key in tdx:
            label = 'UNPROVEN_TDX_CONFLICT'
        elif archive.get(key) == actual:
            label = 'MAC_ONLY'
        else:
            label = 'UNPROVEN'
        counts[label] += 1
        if label != 'TDX_EXACT' and label not in examples:
            examples[label] = dict(market=key[0], code=key[1], date=key[2])
    missing_tdx = sum(key not in target for key in tdx)
    return dict(counts=dict(sorted(counts.items())),
                missing_tdx_rows=missing_tdx,
                examples=examples)


def archive_lineage(h5py):
    """Read the embedded merge receipts from all nine prepared HDF5 files."""
    details = []
    source_files = conflicts = 0
    all_mac_raw = True
    for period, (folder, suffix) in ARCHIVE_FILES.items():
        for market in ('BJ', 'SH', 'SZ'):
            path = ARCHIVES / folder / (market.lower() + '_' + suffix + '.h5')
            with h5py.File(path, 'r') as handle:
                raw = handle['/'].attrs.get('merge_report_json')
                if isinstance(raw, bytes):
                    raw = raw.decode('utf-8')
                report = json.loads(raw)
            sources = report.get('sources')
            if (report.get('market') != market or report.get('kind') != suffix
                    or report.get('policy') != 'delta_first'
                    or not isinstance(sources, list) or not sources):
                raise ValueError('Prepared HDF5 merge receipt changed: ' + str(path))
            within = all(under(source, MAC_RAW_ROOT) for source in sources)
            all_mac_raw = all_mac_raw and within
            source_files += len(sources)
            conflicts += int(report.get('conflicts', 0))
            details.append(dict(period=period, market=market, file=str(path),
                                sources=sources, all_sources_under_mac_raw=within,
                                conflicts=int(report.get('conflicts', 0))))
    return dict(files=len(details), source_files=source_files,
                all_sources_under_mac_raw=all_mac_raw,
                merge_conflicts=conflicts, details=details)


def compact_period(stock_rows, index_tdx, index_mac, index_unproven=0):
    total = stock_rows + index_tdx + index_mac + index_unproven
    return dict(live_rows=total, qmt_rows=stock_rows,
                tdx_verified_rows=index_tdx,
                mac_archive_rows=index_mac,
                unproven_rows=index_unproven)


def tdx_only_index_rows(db, keys, replacement, daily_release):
    """Verify the replacement plus accepted daily releases and count rows."""
    verification = audit_tdx_only_indices(
        db, keys, replacement, daily_release)
    rows = {name: int(detail['rows'])
            for name, detail in verification.items()}
    return verification, rows


def console(report):
    value = {name: report[name] for name in (
        'status', 'production_writes', 'accepted_through', 'by_period', 'fund_kline_rows',
        'approved_source_rows', 'mac_archive_rows', 'unproven_rows',
        'all_live_rows_from_approved_sources', 'report_directory', 'error')
             if name in report}
    print(json.dumps(value, ensure_ascii=False, indent=2), flush=True)


def main():
    import h5py

    if os.name != 'posix' or os.environ.get('SUDO_USER') != 'chenhao':
        raise ValueError('Run with sudo from the chenhao login')
    CONTROL.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=CONTROL))
    os.chmod(output, 0o755)
    report = dict(status='STARTED', production_writes=False,
                  report_directory=str(output))
    durable_json(output / 'report.json', report)
    try:
        auth = json.loads(subprocess.check_output(
            ['sudo', '-n', 'python3', '-c', READER], text=True))
        db = MinuteDB(auth)
        keys, identity_hash = source_identity(db)
        if len(keys) != 575 or identity_hash != EXPECTED_IDENTITY_SHA256:
            raise ValueError('Reviewed index identity scope changed')

        expected, daily_release = accepted_expectations(BASE_EXPECTED)
        accepted_through = max(daily_release['dates'])
        from hikyuu_extended_history import first_dates
        earliest = first_dates()
        table_details = {
            table: check_table(db, table, value, accepted_through, first=earliest.get(table,'2024-03-07'))
            for table, value in expected.items()}
        table_rows = {table: sum(int(row['rows']) for row in rows)
                      for table, rows in table_details.items()}
        daily_verified = verify_daily_targets(db, daily_release)
        from hikyuu_extended_history import verify_targets as verify_extension
        report['extended_history'] = verify_extension(db)

        daily_totals = daily_release['totals']
        replacement = replacement_receipt(required=False)
        if replacement:
            index_verification, index_rows = tdx_only_index_rows(
                db, keys, replacement, daily_release)
        else:
            archive, _ = load_archive(h5py, keys)
            tdx, statuses, tdx_report, tdx_hash = load_tdx()
            if set(statuses) != set(keys):
                raise ValueError('Pinned TDX identity scope changed')
            candidate, overlap, fallback = compose_day(archive, tdx, statuses)
            target = target_day_rows(db, keys)
            comparison, _ = compare_day(candidate, target)
            if (comparison['counts'] != EXPECTED_DAY_COMPARISON
                    or comparison['by_market'] != EXPECTED_DAY_BY_MARKET):
                raise ValueError('Historical index-day comparison changed')
            day_classification = classify_day_index(tdx, archive, target)
            if day_classification['missing_tdx_rows']:
                raise ValueError('Live target is missing pinned TDX daily rows')
            minute = audit_minute_indices(db, keys)
            index_rows = {
                'DAY': len(target) + int(daily_totals['DAY']['index_rows']),
                '1MIN': int(minute['1MIN']['rows'])
                + int(daily_totals['1MIN']['index_rows']),
                '5MIN': int(minute['5MIN']['rows'])
                + int(daily_totals['5MIN']['index_rows']),
            }
        from hikyuu_fund_release import load_fund_release, verify_fund_targets
        fund_rows = verify_fund_targets(db, load_fund_release(), extension_verified=True)
        stock = audit_stock_receipts(db, table_rows, index_rows, daily_totals, fund_rows)
        if not daily_release.get('tdx_equity_repair'):
            raise ValueError('Legacy daily equities have not been replaced by TDX')
        if replacement:
            by_period = {
                name: compact_period(
                    int(stock[name]['history_rows']),
                    int(index_rows[name]) + int(stock[name]['daily_rows']), 0, 0)
                for name in ('DAY', '1MIN', '5MIN')}
        else:
            day_counts = Counter(day_classification['counts'])
            day_mac = (day_counts['MAC_MATCH_TDX_CONFLICT']
                       + day_counts['MAC_ONLY'])
            day_unproven = (day_counts['UNPROVEN_TDX_CONFLICT']
                            + day_counts['UNPROVEN'])
            by_period = {
                'DAY': compact_period(
                    int(stock['DAY']['history_rows']),
                    day_counts['TDX_EXACT']
                    + int(daily_totals['DAY']['index_rows'])
                    + int(stock['DAY']['daily_rows']), day_mac, day_unproven),
                '1MIN': compact_period(
                    int(stock['1MIN']['history_rows']),
                    MINUTE_TDX_TAIL_ROWS['1MIN']
                    + int(daily_totals['1MIN']['index_rows'])
                    + int(stock['1MIN']['daily_rows']),
                    MINUTE_ARCHIVE_ROWS['1MIN']),
                '5MIN': compact_period(
                    int(stock['5MIN']['history_rows']),
                    MINUTE_TDX_TAIL_ROWS['5MIN']
                    + int(daily_totals['5MIN']['index_rows'])
                    + int(stock['5MIN']['daily_rows']),
                    MINUTE_ARCHIVE_ROWS['5MIN']),
            }
        expected_live = {
            'DAY': table_rows['hku_data.day_k'],
            '1MIN': table_rows['hku_data.min_k'],
            '5MIN': table_rows['hku_data.min5_k'],
        }
        for name in by_period:
            extended_equity = stock[name].get('extended_tdx_rows',0)
            by_period[name]['tdx_verified_rows'] += extended_equity
            by_period[name]['live_rows'] += extended_equity
            by_period[name]['tdx_verified_rows'] += fund_rows.get(name, 0)
            by_period[name]['live_rows'] += fund_rows.get(name, 0)
        if fund_rows:
            report['fund_kline_rows'] = fund_rows
        if any(by_period[name]['live_rows'] != expected_live[name]
               for name in by_period):
            raise ValueError('Provenance totals do not balance to live K-line tables')

        lineage = archive_lineage(h5py)
        if not lineage['all_sources_under_mac_raw']:
            raise ValueError('Prepared HDF5 has a source outside the reviewed Mac raw root')
        approved = sum(item['qmt_rows'] + item['tdx_verified_rows']
                       for item in by_period.values())
        mac_rows = sum(item['mac_archive_rows'] for item in by_period.values())
        unproven = sum(item['unproven_rows'] for item in by_period.values())
        report.update(
            status=('HIKYUU_KLINE_SOURCE_QUALITY_VERIFIED_NO_WRITES'
                    if mac_rows == 0 and unproven == 0 else
                    'HIKYUU_KLINE_SOURCE_QUALITY_REVIEW_REQUIRED_NO_WRITES'),
            accepted_through=accepted_through,
            by_period=by_period,
            approved_source_rows=approved,
            mac_archive_rows=mac_rows,
            unproven_rows=unproven,
            all_live_rows_from_approved_sources=(mac_rows == 0 and unproven == 0),
            policy=dict(QMT='approved for historical equities through 2026-10-09',
                        TDX='approved for daily equities, indices and native fund K-lines',
                        MAC_HDF5='not approved by current source policy'),
            hdf5_lineage={name: lineage[name] for name in
                          ('files', 'source_files', 'all_sources_under_mac_raw',
                           'merge_conflicts')},
            hdf5_lineage_details=lineage['details'],
            index_source_policy=(replacement['receipt']['source_policy']
                                 if replacement else 'LEGACY_COMPOSED_SOURCE'),
            index_tdx_only_verification=(index_verification
                                         if replacement else None),
            historical_index_day=(None if replacement else dict(
                tdx_rows=len(tdx), tdx_candidate_sha256=tdx_hash,
                tdx_source_statuses=tdx_report['source_statuses'],
                archive_rows=len(archive), archive_fallback_rows=fallback,
                composed_rows=len(candidate), target_rows=len(target),
                comparison=comparison['counts'], overlap=overlap,
                direct_target_classification=day_classification)),
            daily_release=daily_verified,
            stock_receipts=stock,
            minute_index_verification=(None if replacement else minute),
            live_table_rows=expected_live,
            conclusion=(
                ('Historical equity K-lines are receipt-backed QMT data; daily '
                 'equity additions are pinned TDX data. All live index K-lines '
                 'are the pinned full-depth TDX replacement; Mac HDF5 contributes '
                 'zero live rows.') if replacement else
                ('Historical equity K-lines are receipt-backed QMT data; daily '
                 'equity and index additions are pinned TDX data. Prepared '
                 'merge_fixed HDF5 rows trace to the user-supplied Mac raw folders '
                 'and are not approved under the current policy.')),
            limitations=(
                'Historical equity minute payloads are backed by the per-day import '
                'signatures and completion receipts plus current live row totals; this '
                'run does not recompute a target-wide payload hash for every equity '
                'minute row. Historical index minute payloads are fully rehashed.'),
        )
    except Exception as exc:
        report.update(status='HIKYUU_KLINE_SOURCE_QUALITY_AUDIT_STOPPED_NO_WRITES',
                      error=str(exc)[:500])
        raise
    finally:
        durable_json(output / 'report.json', report)
        console(report)


if __name__ == '__main__':
    main()
