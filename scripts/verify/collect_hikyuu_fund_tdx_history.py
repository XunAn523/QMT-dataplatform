"""Pin fund history from ten native TDX categories; never write ClickHouse.

Each identity has raw SDK pages, official storage encoding and a committed
receipt. Interrupted captures reuse only hash-verified receipts. Missing
security metadata and source limitations remain review items, not permission
to insert securities or publish bars.
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
import argparse
import datetime as dt
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import tempfile
import time

import hikyuu_fund_tdx_preflight as discovery
from hikyuu_daily_incremental import (
    FIELDS, bar_stamp, durable_json, enabled_periods, encode_rowbinary,
    epoch_from_stamp, load_registry, sha256_file, stamp_day)
from prepare_hikyuu_direct_tdx_backfill import (
    START, SourceRequestError, close_apis, current_api, official_module_hash,
    selected_closed_period)


CONTROL = discovery.BASE / 'fund_tdx_history_20261021'
SOURCE_POLICY = 'HIKYUU_OFFICIAL_TDX_NATIVE_PERIODS_NO_LOCAL_AGGREGATION'
# pytdx's request offset is UInt16. Stop explicitly before that protocol limit.
PAGE_SIZE, MAX_PAGES, ATTEMPTS = 800, 80, 3
STOCK_SQL = ('SELECT market,code,name,type,valid,startDate,endDate '
             'FROM hku_base.stock ORDER BY market,code')
RULE_SQL = ('SELECT market,codepre,type FROM hku_base.coderuletype '
            'ORDER BY market,length(codepre) DESC,codepre')
SNAPSHOT_FILES = ('report.json', 'scope.json', 'official-fund-directory.json',
                  'tdx-fund-instruments.json', 'target-coverage.json',
                  'sample-details.json', 'tdx-directory-audit.json')


def read_json(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def canonical(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True,
                       allow_nan=False, separators=(',', ':')) + '\n').encode()


def validate_snapshot(directory, db):
    directory = Path(directory).resolve()
    if (directory.parent != discovery.CONTROL.resolve()
            or not directory.name.startswith('run_')):
        raise ValueError('Expected a fund preflight directory under project artifacts')
    report = read_json(directory / 'report.json')
    if (report.get('status') != 'HIKYUU_FUND_TDX_PREFLIGHT_PROBED_NO_WRITES'
            or report.get('production_writes') is not False
            or report.get('source_errors') != 0
            or report.get('missing_from_tdx_catalog') != 0
            or report.get('metadata_changed_during_probe') is not False
            or report.get('target_start') != START.isoformat()
            or report.get('sample_identities', 0) < 2):
        raise ValueError('Fund preflight is incomplete or changed')
    for filename, field in (('scope.json', 'scope_sha256'),
                            ('official-fund-directory.json', 'official_directory_sha256')):
        if sha256_file(directory / filename) != report.get(field):
            raise ValueError('Pinned fund preflight file changed: ' + filename)
    through = dt.date.fromisoformat(report['completed_through'])
    watermark, _ = discovery.completed_through(db)
    if through < START or through > watermark:
        raise ValueError('Capture cutoff exceeds verified market completion')
    if official_module_hash() != report.get('official_module_sha256'):
        raise ValueError('Official Hikyuu importer differs from the fund probe')
    raw = read_json(directory / 'official-fund-directory.json')
    sources = {}
    for market in discovery.MARKET_NAMES:
        values, held = discovery.normalize_records(
            'fund', market, raw['markets'].get(market, []))
        if held or (market in ('SH', 'SZ') and not values):
            raise ValueError('Pinned official fund directory is incomplete')
        sources[market] = values
    scope = read_json(directory / 'scope.json')
    rules = db.rows(RULE_SQL)
    if discovery.classify_scope(db.rows(STOCK_SQL), rules, sources) != scope:
        raise ValueError('Fund metadata differs from preflight; review before capture')
    if not scope or any(row['state'] not in ('MATCHED', 'MISSING_TARGET')
                        or not row['official_present'] for row in scope):
        raise ValueError('Fund identity scope contains unresolved conflicts')
    instruments = read_json(directory / 'tdx-fund-instruments.json')
    catalog = {(row['market'], row['code']): row['tdx_metadata'] for row in instruments}
    if len(catalog) != len(instruments) or set(catalog) != {
            (row['market'], row['code']) for row in scope}:
        raise ValueError('TDX fund instrument scope differs from preflight')
    identities = []
    for row in scope:
        metadata = catalog[(row['market'], row['code'])]
        if (not metadata or metadata.get('code') != row['code']
                or type(metadata.get('volunit')) is not int or metadata['volunit'] <= 0
                or type(metadata.get('decimal_point')) is not int
                or not 0 <= metadata['decimal_point'] <= 6):
            raise ValueError('Invalid TDX fund units: ' + row['market'] + row['code'])
        kind, issue = discovery.classify(row['code'], row['market'], rules)
        identities.append(dict(
            **row, classified_type=kind, prefix_issue=issue,
            decimal_point=metadata['decimal_point'], volunit=metadata['volunit']))
    periods = enabled_periods(load_registry())
    if any(report['by_period'].get(row['name'], {}).get('statuses') !=
           {'EXACT_BOUNDARY': report['sample_identities']} for row in periods):
        raise ValueError('Native fund period samples are incomplete')
    return dict(
        schema_version=1, source_policy=SOURCE_POLICY,
        local_kline_aggregation_allowed=False, target_start=START.isoformat(),
        completed_through=through.isoformat(),
        tdx_host=discovery.HOST, tdx_port=discovery.PORT,
        official_module_sha256=report['official_module_sha256'],
        preflight_directory=str(directory),
        preflight_files_sha256={name: sha256_file(directory / name)
                                for name in SNAPSHOT_FILES},
        collector_sha256=sha256_file(Path(__file__)),
        encoding_sha256=sha256_file(discovery.ROOT /
                                    'historical/hikyuu/migration/hikyuu_daily_incremental.py'),
        native_selection_sha256=sha256_file(discovery.ROOT /
                                    'historical/hikyuu/migration/prepare_hikyuu_direct_tdx_backfill.py'),
        page_size=PAGE_SIZE, maximum_pages=MAX_PAGES,
        periods=periods, identities=identities)


def checked_stamp(period, bar):
    stamp = bar_stamp(period, bar)
    # bar_stamp assembles fields; strict parsing also rejects invalid dates/clocks.
    dt.datetime.strptime(str(stamp), '%Y%m%d%H%M')
    return stamp


def encode_fund_bar(period, market, code, bar, through):
    stamp = checked_stamp(period, bar)
    day = dt.date.fromisoformat(stamp_day(stamp))
    if not selected_closed_period(period, day, through):
        return stamp, None, None
    try:
        numbers = [float(bar[field]) for field in
                   ('open', 'high', 'low', 'close', 'amount', 'vol')]
    except (KeyError, TypeError, ValueError):
        return stamp, None, 'MALFORMED_NUMERIC'
    opening, high, low, close, amount, volume = numbers
    if (not all(math.isfinite(value) for value in numbers)
            or min(opening, high, low, close) <= 0 or amount < 0 or volume < 0):
        return stamp, None, 'UNENCODABLE_OHLCV'
    # Matches the pinned official importer; never round prices or repair OHLC.
    prices = [int(value * 1000) for value in numbers[:4]]
    amount_value, volume_value = int(amount), int(volume * 1000)
    if max(prices) > 2**32-1 or max(amount_value, volume_value) > 2**64-1:
        return stamp, None, 'TARGET_TYPE_OVERFLOW'
    issues = []
    if high < max(opening, low):
        issues.append('HIGH_RANGE')
    if low > min(opening, high):
        issues.append('LOW_RANGE')
    if close > high:
        issues.append('CLOSE_ABOVE_HIGH')
    if close < low:
        issues.append('CLOSE_BELOW_LOW')
    row = dict(zip(FIELDS, (market, code, epoch_from_stamp(stamp), *prices,
                            amount_value, volume_value)))
    return stamp, encode_rowbinary(row, period), '+'.join(issues) or None


def read_page(api, period, market, code, offset):
    def request():
        return api.get_security_bars(period['tdx_category'],
                                     discovery.MARKETS[market], code, offset, PAGE_SIZE)
    bars = request()
    if bars is None:
        if not api.get_index_bars(9, discovery.MARKETS['SH'], '000001', 0, 1):
            raise SourceRequestError('TDX sentinel unavailable after NONE response')
        bars = request()
        if bars is None:
            if not api.get_index_bars(9, discovery.MARKETS['SH'], '000001', 0, 1):
                raise SourceRequestError('TDX sentinel unavailable after repeated NONE')
            return [], 'REPEATED_NONE_WITH_LIVE_SENTINEL'
    if not isinstance(bars, list) or len(bars) > PAGE_SIZE:
        raise SourceRequestError('Unexpected TDX fund page')
    return bars, 'BARS' if bars else 'EMPTY_LIST'


def anchor(period, bars, through):
    return canonical(dict(
        stamps=[checked_stamp(period, bar) for bar in bars],
        completed_bars=[bar for bar in bars if dt.date.fromisoformat(
            stamp_day(checked_stamp(period, bar))) <= through]))


def capture_once(directory, period, identity, through, api):
    name, market, code = period['name'], identity['market'], identity['code']
    raw_path, binary_path, issues_path = (directory / value for value in
                                        ('raw.jsonl.gz', 'rows.rowbinary', 'issues.jsonl'))
    selected, issues, days = [], Counter(), Counter()
    oldest = None
    offset = source_rows = rejected = retained = 0
    first_anchor = None
    start_stamp = int(START.strftime('%Y%m%d')) * 10000
    with gzip.open(raw_path, 'wb', compresslevel=1) as raw, issues_path.open('wb') as log:
        for _ in range(MAX_PAGES):
            bars, response = read_page(api, period, market, code, offset)
            raw.write(canonical(dict(offset=offset, response=response, bars=bars)))
            if first_anchor is None:
                first_anchor = anchor(name, bars, through)
            if not bars:
                boundary = response
                break
            stamps = [checked_stamp(name, bar) for bar in bars]
            if stamps != sorted(set(stamps)) or (oldest is not None and stamps[-1] >= oldest):
                raise SourceRequestError('TDX pagination is unordered, overlaps or shifted')
            oldest = stamps[0]
            source_rows += len(bars)
            for bar in bars:
                stamp, value, issue = encode_fund_bar(name, market, code, bar, through)
                if value is not None:
                    selected.append((stamp, value))
                    days[stamp_day(stamp)] += 1
                if issue:
                    issues[issue] += 1
                    rejected += value is None
                    retained += value is not None
                    log.write(canonical(dict(datetime=stamp, issue=issue,
                                             action='REJECTED' if value is None else 'RETAINED',
                                             raw=bar)))
            offset += len(bars)
            # Equality is sufficient for DAY midnight, not for a partial first minute day.
            if oldest <= start_stamp:
                boundary = 'REQUESTED_WINDOW_START_REACHED'
                break
        else:
            raise SourceRequestError('TDX fund pagination exceeded safety limit; no receipt')
    final_bars, _ = read_page(api, period, market, code, 0)
    if anchor(name, final_bars, through) != first_anchor:
        raise SourceRequestError('TDX latest page shifted during capture; retry identity')
    selected.sort(key=lambda pair: pair[0])
    width = 44 if name == 'DAY' else 46
    with binary_path.open('wb') as stream:
        for _, value in selected:
            if len(value) != width:
                raise ValueError('Fund storage encoding width differs from official table')
            stream.write(value)
        stream.flush()
        os.fsync(stream.fileno())
    for path in (raw_path, issues_path):
        with path.open('r+b') as stream:
            os.fsync(stream.fileno())
    return dict(
        period=name, market=market, code=code, identity_class='fund',
        source_rows=source_rows, rows=len(selected), boundary=boundary,
        first=selected[0][0] if selected else None,
        last=selected[-1][0] if selected else None,
        day_counts=dict(sorted(days.items())), issues=dict(sorted(issues.items())),
        rejected_rows=rejected, retained_issue_rows=retained,
        files={path.name: dict(bytes=path.stat().st_size, sha256=sha256_file(path))
               for path in (raw_path, binary_path, issues_path)})


def verify_receipt(directory, period, identity, plan_sha256):
    receipt = read_json(directory / 'receipt.json')
    if (receipt.get('plan_sha256') != plan_sha256
            or (receipt.get('period'), receipt.get('market'), receipt.get('code')) !=
            (period['name'], identity['market'], identity['code'])
            or set(receipt.get('files', {})) != {'raw.jsonl.gz', 'rows.rowbinary', 'issues.jsonl'}):
        raise ValueError('Fund source receipt scope differs')
    for name, expected in receipt['files'].items():
        path = directory / name
        if path.stat().st_size != expected['bytes'] or sha256_file(path) != expected['sha256']:
            raise ValueError('Committed fund artifact changed: ' + str(path))
    width = 44 if period['name'] == 'DAY' else 46
    if (receipt['files']['rows.rowbinary']['bytes'] != width * receipt['rows']
            or sum(receipt['day_counts'].values()) != receipt['rows']):
        raise ValueError('Fund receipt row counts differ')
    return receipt


def capture_identity(root, period, identity, through, plan_sha256):
    destination = root / period['name'] / (identity['market'] + identity['code'])
    destination.mkdir(parents=True, exist_ok=True)
    if (destination / 'receipt.json').is_file():
        return verify_receipt(destination, period, identity, plan_sha256), True
    errors = []
    for attempt in range(ATTEMPTS):
        try:
            with tempfile.TemporaryDirectory(prefix='attempt_', dir=destination) as attempt_dir:
                work = Path(attempt_dir)
                receipt = capture_once(work, period, identity, through, current_api())
                receipt['plan_sha256'] = plan_sha256
                for name in receipt['files']:
                    os.replace(work / name, destination / name)
                # Receipt is committed last. Orphan files from a killed attempt are never reused.
                durable_json(destination / 'receipt.json', receipt)
            return verify_receipt(destination, period, identity, plan_sha256), False
        except (ConnectionError, OSError, SourceRequestError) as exc:
            errors.append(type(exc).__name__ + ': ' + str(exc)[:240])
            current_api(reset=True)
            if attempt + 1 < ATTEMPTS:
                time.sleep(0.5 * (attempt + 1))
    raise SourceRequestError('Fund capture failed after retries: ' + '; '.join(errors))


def display(stamp):
    return dt.datetime.strptime(str(stamp), '%Y%m%d%H%M').isoformat(sep=' ', timespec='minutes')


def capture_period(output, period, plan, plan_sha256, workers):
    receipts, errors, reused = [], [], 0
    through = dt.date.fromisoformat(plan['completed_through'])
    last_output = time.monotonic()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(capture_identity, output / 'source', period, identity,
                               through, plan_sha256): identity for identity in plan['identities']}
        for future in as_completed(futures):
            identity = futures[future]
            try:
                receipt, was_reused = future.result()
                receipts.append(receipt)
                reused += was_reused
            except Exception as exc:
                errors.append(dict(market=identity['market'], code=identity['code'],
                                   error_type=type(exc).__name__, error=str(exc)[:400]))
            if time.monotonic() - last_output >= 180:
                print(json.dumps(dict(period=period['name'],
                                      completed=len(receipts), errors=len(errors),
                                      total=len(futures)), separators=(',', ':')), flush=True)
                last_output = time.monotonic()
    # The executor's threads end here; their sockets must not accumulate across periods.
    close_apis()
    receipts.sort(key=lambda row: (row['market'], row['code']))
    directory = output / 'source' / period['name']
    directory.mkdir(parents=True, exist_ok=True)
    # A failed rerun must not leave an old complete-period summary in use.
    durable_json(directory / 'summary.json', dict(status='VERIFYING', production_writes=False))
    manifest = b''.join(canonical(row) for row in receipts)
    path = directory / 'manifest.jsonl'
    with path.open('wb') as stream:
        stream.write(manifest)
        stream.flush()
        os.fsync(stream.fileno())
    durable_json(directory / 'errors.json', errors)
    populated = [row for row in receipts if row['rows']]
    summary = dict(
        period=period['name'], status='CAPTURED' if not errors else 'INCOMPLETE',
        identities=len(receipts), empty_identities=len(receipts)-len(populated),
        reused_identities=reused, source_errors=len(errors),
        rows=sum(row['rows'] for row in receipts),
        first_range=[display(min(row['first'] for row in populated)),
                     display(max(row['first'] for row in populated))] if populated else None,
        rejected_rows=sum(row['rejected_rows'] for row in receipts),
        retained_issue_rows=sum(row['retained_issue_rows'] for row in receipts),
        boundaries=dict(Counter(row['boundary'] for row in receipts)),
        manifest_sha256=hashlib.sha256(manifest).hexdigest(), plan_sha256=plan_sha256)
    durable_json(directory / 'summary.json', summary)
    print(json.dumps({key: summary[key] for key in
                      ('period', 'status', 'source_errors', 'first_range')},
                     separators=(',', ':')), flush=True)
    return summary


@contextmanager
def capture_lock(output):
    import fcntl
    with (output / '.capture.lock').open('a') as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError('This fund capture is already running') from None
        try:
            yield
        finally:
            fcntl.flock(stream, fcntl.LOCK_UN)


def run(preflight_directory, workers):
    # Only SELECT is available in the database calls below. No publisher is imported or invoked.
    db = discovery.MinuteDB(discovery.load_auth())
    plan = validate_snapshot(preflight_directory, db)
    output = CONTROL / ('through_' + plan['completed_through'].replace('-', ''))
    output.mkdir(parents=True, exist_ok=True)
    with capture_lock(output):
        plan_path = output / 'capture-plan.json'
        if plan_path.exists():
            if read_json(plan_path) != plan:
                raise ValueError('Existing fund capture contract differs; no files overwritten')
        else:
            durable_json(plan_path, plan)
        plan_sha256 = sha256_file(plan_path)
        report = dict(status='HIKYUU_FUND_TDX_HISTORY_CAPTURING_NO_WRITES',
                      production_writes=False, completed_through=plan['completed_through'],
                      report_directory=str(output), plan_sha256=plan_sha256)
        durable_json(output / 'report.json', report)
        try:
            missing = [dict(market=row['market'], code=row['code'], name=row['name'],
                            classified_type=row['classified_type'], prefix_issue=row['prefix_issue'])
                       for row in plan['identities'] if row['state'] == 'MISSING_TARGET']
            durable_json(output / 'missing-metadata.json', missing)
            report['missing_metadata'] = missing
            report['unit_profiles'] = dict(Counter(
                'decimals=%d,volunit=%d' % (row['decimal_point'], row['volunit'])
                for row in plan['identities']))
            report['periods'] = {}
            for period in plan['periods']:
                report['periods'][period['name']] = capture_period(
                    output, period, plan, plan_sha256, workers)
                durable_json(output / 'report.json', report)
            # Recheck fund metadata and immutable preflight evidence, not the moving daily watermark.
            if validate_snapshot(preflight_directory, db) != plan:
                raise ValueError('Fund capture metadata or preflight evidence changed')
            report['source_errors'] = sum(row['source_errors'] for row in report['periods'].values())
            report['rejected_rows'] = sum(row['rejected_rows'] for row in report['periods'].values())
            report['retained_issue_rows'] = sum(
                row['retained_issue_rows'] for row in report['periods'].values())
            report['status'] = ('HIKYUU_FUND_TDX_HISTORY_INCOMPLETE_NO_WRITES'
                                if report['source_errors'] else
                                'HIKYUU_FUND_TDX_HISTORY_CAPTURED_NOT_PUBLISHED')
            report['publication_ready'] = False
            report['limitations'] = (
                'Observed native source history only, not proof of continuous coverage. '
                'Missing metadata, units, rejected/retained source issues and boundaries '
                'must be reviewed before a separate publisher is allowed. No timer change.')
        except Exception as exc:
            report.update(status='HIKYUU_FUND_TDX_HISTORY_STOPPED_NO_WRITES',
                          error_type=type(exc).__name__, error=str(exc)[:400])
        finally:
            close_apis()
            durable_json(output / 'report.json', report)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--preflight-directory', type=Path, required=True)
    parser.add_argument('--workers', type=int, choices=range(1, 9), default=8)
    args = parser.parse_args()
    try:
        report = run(args.preflight_directory, args.workers)
        code = 1 if report.get('error_type') else 2 if report['source_errors'] else 0
    except Exception as exc:
        report = dict(status='HIKYUU_FUND_TDX_HISTORY_STOPPED_NO_WRITES',
                      production_writes=False, error_type=type(exc).__name__, error=str(exc)[:400])
        code = 1
    keys = ('status', 'production_writes', 'completed_through', 'missing_metadata',
            'unit_profiles', 'source_errors', 'rejected_rows', 'retained_issue_rows',
            'error_type', 'error', 'report_directory')
    print(json.dumps({key: report[key] for key in keys if key in report},
                     ensure_ascii=False, separators=(',', ':')), flush=True)
    return code


if __name__ == '__main__':
    raise SystemExit(main())
