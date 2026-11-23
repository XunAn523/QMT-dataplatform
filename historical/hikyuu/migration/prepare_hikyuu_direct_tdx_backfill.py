"""Pin direct TDX history for Hikyuu periods that are still empty.

This is the read-only first phase of the additional-period backfill.  It asks
TDX for the native WEEK/MONTH/QUARTER/YEAR and 15/30/60 minute bars.  It never
derives one period from another and it never writes ClickHouse.  Closed long
periods are selected so a still-changing current month/quarter/year cannot be
published as history.
"""
from __future__ import annotations

import datetime as dt
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib
import json
import math
import os
from pathlib import Path
import re
import tempfile
import threading
import time

from hikyuu_daily_incremental import (
    EQUITY_TYPES, FIELDS, INDEX_COUNTS, INDEX_IDENTITY_SHA256, MARKET_ORDER,
    auth_and_db, durable_json, encode_rowbinary, epoch_from_stamp,
    load_registry, schema_snapshot, sha256_file,
)
from probe_index_kline_feasibility import HOST, MARKETS, MODULE_SHA256, PORT
from test_qmt_isolated import BASE, PYTHON


CONTROL = BASE / 'direct_tdx_period_backfill_20261017'
SOURCE_POLICY = 'HIKYUU_OFFICIAL_TDX_NATIVE_PERIODS_NO_LOCAL_AGGREGATION'
START = dt.date(2024, 3, 7)
PAGE_SIZE = 800
MAX_PAGES = 32
WORKERS = 8
BATCH_IDENTITIES = 32
ROW_BYTES = 46
PERIOD_NAMES = ('WEEK', 'MONTH', 'QUARTER', 'YEAR',
                '15MIN', '30MIN', '60MIN')
LONG_PERIODS = frozenset(('WEEK', 'MONTH', 'QUARTER', 'YEAR'))

_thread_local = threading.local()
_apis: list[object] = []
_apis_lock = threading.Lock()


class SourceRequestError(ValueError):
    """A complete identity capture failed and may be retried safely."""


def digest_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def official_module_hash():
    package = (Path(PYTHON).parent.parent
               / 'lib/python3.12/site-packages/hikyuu/data')
    value = hashlib.sha256(
        (package / 'pytdx_to_clickhouse.py').read_bytes()).hexdigest()
    if value != MODULE_SHA256:
        raise ValueError('Installed Hikyuu official TDX importer changed')
    return value


def reviewed_periods():
    registry = load_registry()
    if registry.get('local_kline_aggregation_allowed') is not False:
        raise ValueError('Local K-line aggregation policy changed')
    by_name = {item['name']: item for item in registry['periods']}
    periods = []
    for name in PERIOD_NAMES:
        item = by_name.get(name)
        if (not item or not isinstance(item.get('enabled'), bool)
                or item.get('handler') != 'HIKYUU_OFFICIAL_TDX'
                or not isinstance(item.get('tdx_category'), int)):
            raise ValueError('Direct TDX backfill registry changed: ' + name)
        periods.append(dict(item))
    return periods


def completed_through(db):
    rows = db.rows(
        "SELECT market,lastDate FROM hku_base.market "
        "WHERE market IN ('BJ','SH','SZ') ORDER BY market")
    values = {str(row['market']): int(row['lastDate']) for row in rows}
    if set(values) != set(MARKET_ORDER) or len(set(values.values())) != 1:
        raise ValueError('Market completion watermarks differ')
    value = next(iter(values.values()))
    return dt.datetime.strptime(str(value), '%Y%m%d').date(), values


def source_identities(db):
    types = ','.join(map(str, (*EQUITY_TYPES, 2)))
    rows = db.rows(
        'SELECT market,code,type FROM hku_base.stock WHERE type IN (' + types
        + ') ORDER BY market,code')
    result = []
    for row in rows:
        market, code, stock_type = (str(row['market']), str(row['code']),
                                    int(row['type']))
        if (market not in MARKET_ORDER or not re.fullmatch(r'\d{6}', code)
                or stock_type not in (*EQUITY_TYPES, 2)):
            raise ValueError('Unsafe Hikyuu K-line identity')
        result.append((market, code, stock_type == 2))
    keys = [(market, code) for market, code, _ in result]
    if not result or keys != sorted(set(keys)):
        raise ValueError('Hikyuu K-line identity scope is empty or duplicated')
    indices = [(market, code) for market, code, is_index in result if is_index]
    identity_hash = digest_bytes(
        ''.join(market + code + '\n' for market, code in indices).encode())
    if (len(indices) != 575
            or dict(Counter(market for market, _ in indices)) != INDEX_COUNTS
            or identity_hash != INDEX_IDENTITY_SHA256):
        raise ValueError('Reviewed 575-index identity scope changed')
    return result


def stamp_from_bar(period, bar):
    try:
        day = dt.date(int(bar['year']), int(bar['month']), int(bar['day']))
        if period in LONG_PERIODS:
            return int(day.strftime('%Y%m%d')) * 10000
        moment = dt.datetime.combine(
            day, dt.time(int(bar['hour']), int(bar['minute'])))
        return int(moment.strftime('%Y%m%d%H%M'))
    except (KeyError, TypeError, ValueError) as exc:
        raise SourceRequestError('Malformed official TDX timestamp') from exc


def selected_closed_period(period, day, through):
    """Select only source-native bars whose period is closed in the window."""
    if not START <= day <= through:
        return False
    if period not in LONG_PERIODS:
        return True
    if period == 'WEEK':
        week_start = day - dt.timedelta(days=day.weekday())
        through_week = through - dt.timedelta(days=through.weekday())
        return week_start >= START and (week_start < through_week
                                        or (through.weekday() == 4
                                            and day == through))
    if period == 'MONTH':
        return (day.year, day.month) > (START.year, START.month) and (
            day.year, day.month) < (through.year, through.month)
    if period == 'QUARTER':
        key = (day.year, (day.month - 1) // 3 + 1)
        start_key = (START.year, (START.month - 1) // 3 + 1)
        through_key = (through.year, (through.month - 1) // 3 + 1)
        return start_key < key < through_key
    if period == 'YEAR':
        return START.year < day.year < through.year
    raise ValueError('Unsupported direct TDX period: ' + period)


def encode_source_bar(period, market, code, bar, through):
    stamp = stamp_from_bar(period, bar)
    day = dt.datetime.strptime(str(stamp)[:8], '%Y%m%d').date()
    if not selected_closed_period(period, day, through):
        return None, None, stamp
    try:
        numbers = [float(bar[name]) for name in
                   ('open', 'high', 'low', 'close', 'amount', 'vol')]
    except (KeyError, TypeError, ValueError):
        return None, 'MALFORMED_NUMERIC', stamp
    opening, high, low, close, amount, volume = numbers
    if (not all(math.isfinite(value) for value in numbers)
            or min(opening, high, low, close) <= 0
            or amount < 0 or volume < 0):
        return None, 'UNENCODABLE_OHLCV', stamp
    relational = []
    if high < max(opening, low):
        relational.append('HIGH_RANGE')
    if low > min(opening, high):
        relational.append('LOW_RANGE')
    if close > high:
        relational.append('CLOSE_ABOVE_HIGH')
    if close < low:
        relational.append('CLOSE_BELOW_LOW')
    encoded = [int(value * 1000) for value in numbers[:4]]
    amount_value, volume_value = int(amount), int(volume * 1000)
    if (any(value > 2**32 - 1 for value in encoded)
            or max(amount_value, volume_value) > 2**64 - 1):
        return None, 'TARGET_TYPE_OVERFLOW', stamp
    row = dict(zip(FIELDS, (market, code, epoch_from_stamp(stamp), *encoded,
                            amount_value, volume_value)))
    return row, '+'.join(relational) if relational else None, stamp


def connect_api():
    from pytdx.hq import TdxHq_API
    api = TdxHq_API()
    if not api.connect(HOST, PORT, time_out=10):
        raise ConnectionError('Official TDX endpoint unavailable')
    with _apis_lock:
        _apis.append(api)
    return api


def current_api(reset=False):
    api = getattr(_thread_local, 'api', None)
    if reset and api is not None:
        try:
            api.disconnect()
        except Exception:
            pass
        _thread_local.api = None
        return None
    if api is None:
        api = connect_api()
        _thread_local.api = api
    return api


def close_apis():
    with _apis_lock:
        values, _apis[:] = list(_apis), []
    for api in values:
        try:
            api.disconnect()
        except Exception:
            pass


def fetch_identity_once(period, market, code, is_index, through):
    api = current_api()
    getter = api.get_index_bars if is_index else api.get_security_bars
    category = period['tdx_category']
    observed = {}
    issues = Counter()
    requests = 0
    response = 'SOURCE_EMPTY'
    for page in range(MAX_PAGES):
        try:
            bars = getter(category, MARKETS[market], code,
                          page * PAGE_SIZE, PAGE_SIZE)
        except Exception as exc:
            raise SourceRequestError('TDX request failed: ' + period['name']
                                     + ' ' + market + code) from exc
        requests += 1
        if bars is None:
            sentinel = api.get_index_bars(9, MARKETS['SH'], '000001', 0, 1)
            requests += 1
            if not sentinel:
                raise SourceRequestError('TDX sentinel unavailable')
            break
        if not isinstance(bars, list):
            raise SourceRequestError('Unexpected TDX response type')
        if not bars:
            break
        response = 'BARS'
        stamps = [stamp_from_bar(period['name'], bar) for bar in bars]
        if stamps != sorted(set(stamps)):
            raise SourceRequestError('TDX page is unordered or duplicate: '
                                     + period['name'] + ' ' + market + code)
        for stamp, bar in zip(stamps, bars):
            if stamp in observed:
                raise SourceRequestError('TDX pagination duplicated timestamp')
            row, issue, encoded_stamp = encode_source_bar(
                period['name'], market, code, bar, through)
            if encoded_stamp != stamp:
                raise SourceRequestError('TDX timestamp encoding changed')
            observed[stamp] = row
            if issue:
                issues[issue] += 1
        oldest = dt.datetime.strptime(str(stamps[0])[:8], '%Y%m%d').date()
        if oldest <= START or len(bars) < PAGE_SIZE:
            break
    else:
        raise SourceRequestError('TDX pagination exceeded reviewed limit: '
                                 + period['name'] + ' ' + market + code)
    selected = [(stamp, row) for stamp, row in sorted(observed.items())
                if row is not None]
    return dict(
        period=period['name'], market=market, code=code,
        identity_class='index' if is_index else 'equity', response=response,
        requests=requests, rows=[row for _, row in selected],
        first=selected[0][0] if selected else None,
        last=selected[-1][0] if selected else None,
        issues=dict(sorted(issues.items())))


def fetch_identity(period, market, code, is_index, through):
    errors = []
    for attempt in range(3):
        try:
            return fetch_identity_once(
                period, market, code, is_index, through)
        except (ConnectionError, OSError, SourceRequestError) as exc:
            errors.append(str(exc))
            current_api(reset=True)
            if attempt < 2:
                time.sleep(0.25 * (attempt + 1))
    raise SourceRequestError(
        'TDX identity failed after 3 attempts: ' + period['name'] + ' '
        + market + code + ': ' + errors[-1][:300])


def write_identity_result(directory, result):
    name = result['market'].lower() + result['code'] + '.rowbinary'
    path = directory / name
    digest = hashlib.sha256()
    size = 0
    with path.open('wb') as stream:
        for row in result.pop('rows'):
            value = encode_rowbinary(row, result['period'])
            if len(value) != ROW_BYTES:
                raise ValueError('Unexpected direct-period RowBinary width')
            stream.write(value)
            digest.update(value)
            size += len(value)
        stream.flush()
        os.fsync(stream.fileno())
    result.update(temp_file=name, rows=size // ROW_BYTES, bytes=size,
                  sha256=digest.hexdigest())
    return result


def consolidate_batches(period, directory, receipts):
    batches = []
    market_hashes = {}
    for market in MARKET_ORDER:
        selected = [row for row in receipts if row['market'] == market]
        market_digest = hashlib.sha256()
        market_bytes = 0
        market_rows = 0
        for batch_no, start in enumerate(
                range(0, len(selected), BATCH_IDENTITIES), 1):
            group = selected[start:start + BATCH_IDENTITIES]
            name = (period['name'].lower() + '-' + market.lower()
                    + '-%03d.rowbinary' % batch_no)
            target = directory / name
            digest = hashlib.sha256()
            size = rows = 0
            with target.open('wb') as output:
                for receipt in group:
                    source = directory / receipt['temp_file']
                    with source.open('rb') as stream:
                        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
                            output.write(chunk)
                            digest.update(chunk)
                            market_digest.update(chunk)
                            size += len(chunk)
                            market_bytes += len(chunk)
                    rows += int(receipt['rows'])
                    market_rows += int(receipt['rows'])
                output.flush()
                os.fsync(output.fileno())
            if size:
                batches.append(dict(
                    file=str(target.name), market=market, rows=rows, bytes=size,
                    sha256=digest.hexdigest(), identities=[
                        [row['market'], row['code']] for row in group]))
            else:
                target.unlink()
        market_hashes[market] = dict(
            rows=market_rows, bytes=market_bytes,
            sha256=market_digest.hexdigest())
    for receipt in receipts:
        (directory / receipt.pop('temp_file')).unlink()
    return batches, market_hashes


def range_summary(receipts, identity_class):
    selected = [row for row in receipts
                if row['identity_class'] == identity_class and row['rows']]
    empty = [row for row in receipts
             if row['identity_class'] == identity_class and not row['rows']]
    def display(stamp):
        text = str(stamp)
        if text.endswith('0000'):
            return dt.datetime.strptime(text[:8], '%Y%m%d').date().isoformat()
        return dt.datetime.strptime(text, '%Y%m%d%H%M').isoformat(
            sep=' ', timespec='minutes')

    return dict(
        identities_with_rows=len(selected), empty_identities=len(empty),
        first_range=[display(min(row['first'] for row in selected)),
                     display(max(row['first'] for row in selected))]
        if selected else None,
        last_range=[display(min(row['last'] for row in selected)),
                    display(max(row['last'] for row in selected))]
        if selected else None,
        empty_examples=[row['market'] + row['code'] for row in empty[:5]])


def capture_period(period, identities, through, output):
    directory = output / period['name'].lower()
    directory.mkdir()
    receipts = []
    with ThreadPoolExecutor(max_workers=WORKERS) as executor:
        futures = {
            executor.submit(fetch_identity, period, market, code, is_index,
                            through): (market, code)
            for market, code, is_index in identities}
        for future in as_completed(futures):
            receipts.append(write_identity_result(directory, future.result()))
    receipts.sort(key=lambda row: (row['market'], row['code']))
    if ([(row['market'], row['code']) for row in receipts]
            != [(market, code) for market, code, _ in identities]):
        raise ValueError('TDX capture identity scope differs: ' + period['name'])
    batches, market_hashes = consolidate_batches(period, directory, receipts)
    manifest = directory / 'manifest.jsonl'
    with manifest.open('wb') as stream:
        for row in receipts:
            stream.write((json.dumps(row, ensure_ascii=False, sort_keys=True,
                                     separators=(',', ':')) + '\n').encode())
        stream.flush()
        os.fsync(stream.fileno())
    issues = Counter()
    for row in receipts:
        issues.update(row['issues'])
    coverage = {
        kind: range_summary(receipts, kind) for kind in ('equity', 'index')}
    rows_by_market = {market: sum(
        row['rows'] for row in receipts if row['market'] == market)
                      for market in MARKET_ORDER}
    result = dict(
        name=period['name'], target_table=period['target_table'],
        tdx_category=period['tdx_category'],
        source_rows=sum(row['rows'] for row in receipts),
        source_rows_by_market=rows_by_market,
        source_requests=sum(row['requests'] for row in receipts),
        source_statuses=dict(sorted(Counter(
            row['response'] for row in receipts).items())),
        source_issues=dict(sorted(issues.items())), coverage=coverage,
        market_rowbinary=market_hashes,
        manifest_file=str(manifest.relative_to(output)),
        manifest_sha256=sha256_file(manifest),
        batches=[{**batch, 'file': str(
            (directory / batch['file']).relative_to(output))}
                 for batch in batches])
    print(json.dumps({'period': period['name'], 'coverage': coverage},
                     ensure_ascii=False, separators=(',', ':')), flush=True)
    return result


def prepare(emit=True):
    CONTROL.mkdir(parents=True, exist_ok=True)
    if (CONTROL / 'preflight.json').exists():
        raise ValueError('Direct TDX backfill preflight already exists; inspect it')
    output = Path(tempfile.mkdtemp(prefix='preflight_', dir=CONTROL)).resolve()
    os.chmod(output, 0o755)
    report = dict(status='STARTED', production_writes=False,
                  report_directory=str(output))
    durable_json(output / 'report.json', report)
    try:
        _, db = auth_and_db()
        module_hash = official_module_hash()
        periods = reviewed_periods()
        through, watermarks = completed_through(db)
        if through != dt.date(2026, 10, 16):
            raise ValueError('Reviewed historical cutoff changed')
        identities = source_identities(db)
        schema = schema_snapshot(db, periods)
        counts = {item['target_table']: int(db.rows(
            'SELECT count() AS rows FROM hku_data.' + item['target_table'])[0]['rows'])
                  for item in periods}
        if any(counts.values()):
            raise ValueError('Additional-period target is not empty')
        captured = []
        try:
            for period in periods:
                captured.append(capture_period(
                    period, identities, through, output))
        finally:
            close_apis()
        plan = dict(
            schema_version=1,
            status='HIKYUU_DIRECT_TDX_BACKFILL_PLAN_VERIFIED_NO_WRITES',
            production_writes=False, source_policy=SOURCE_POLICY,
            local_kline_aggregation_allowed=False,
            target_start=START.isoformat(), captured_through=through.isoformat(),
            market_last_date=watermarks, tdx_host=HOST, tdx_port=PORT,
            official_module_sha256=module_hash,
            identities=len(identities),
            identity_counts=dict(sorted(Counter(
                'index' if is_index else 'equity'
                for _, _, is_index in identities).items())),
            identity_sha256=digest_bytes(''.join(
                market + code + ('I' if is_index else 'E') + '\n'
                for market, code, is_index in identities).encode()),
            schema=schema, target_rows_before=counts, periods=captured,
            report_directory=str(output))
        durable_json(output / 'plan.json', plan)
        report = dict(
            status='HIKYUU_DIRECT_TDX_BACKFILL_PREFLIGHT_VERIFIED_NO_WRITES',
            production_writes=False, source_policy=SOURCE_POLICY,
            local_kline_aggregation_allowed=False,
            target_start=START.isoformat(), captured_through=through.isoformat(),
            periods={item['name']: item['coverage'] for item in captured},
            source_issues={item['name']: item['source_issues']
                           for item in captured if item['source_issues']},
            plan_directory=str(output), plan_sha256=sha256_file(output / 'plan.json'),
            report_directory=str(output))
        durable_json(CONTROL / 'preflight.json', report)
        return report
    except Exception as exc:
        report.update(
            status='HIKYUU_DIRECT_TDX_BACKFILL_PREFLIGHT_STOPPED_NO_WRITES',
            error=str(exc))
        raise
    finally:
        durable_json(output / 'report.json', report)
        if emit:
            print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


def main():
    try:
        prepare()
        return 0
    except Exception:
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
