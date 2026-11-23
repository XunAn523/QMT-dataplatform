"""Capture the official TDX tail after the pinned HDF5 1-minute archive.

The candidate contains only timestamps later than each archive node's last
timestamp. Missing archive nodes receive the retained TDX window available at
the fixed endpoint. This script writes artifacts only; it never writes a
ClickHouse table.
"""
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import tempfile

from audit_index_archive_inventory import ARCHIVES, lower_bound
from collect_index_day_source import (EXPECTED_IDENTITY_SHA256, FIELDS,
                                      source_identity)
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from prepare_index_minute_archive_manifest import target_state
from probe_index_kline_feasibility import HOST, MARKETS, MODULE_SHA256, PORT
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE, PYTHON


ARCHIVE_SOURCE = BASE / 'index_minute_archive_manifest/1min_u7c9irtu'
EXPECTED_ARCHIVE_MANIFEST_SHA256 = '6004703c967d0e95fe35f54f30c4c6fa727e8baa1351068c88f8b25d2d821f2f'
EXPECTED_ARCHIVE_EXCEPTIONS_SHA256 = '812a47abf1fb1cb926bc6c4f3665e1eb0b7f4ac5c371f19924380e6ea3798f25'
START, END = 202403070000, 202610100000
CATEGORY = 8
PAGE_SIZE = 800
MAX_PAGES = 100


class SourceDataError(ValueError):
    """Per-index source failure with its completed request count."""

    def __init__(self, message, requests):
        super().__init__(message)
        self.requests = requests


def load_archive_manifest(directory=ARCHIVE_SOURCE):
    report = json.loads((directory / 'report.json').read_text(encoding='utf-8'))
    manifest = (directory / 'manifest.jsonl').read_bytes()
    exceptions = (directory / 'exceptions.jsonl').read_bytes()
    if (report.get('status') != 'INDEX_1MIN_ARCHIVE_MANIFEST_VERIFIED_NO_WRITES'
            or report.get('production_writes') is not False
            or report.get('period') != '1MIN'
            or report.get('identity_sha256') != EXPECTED_IDENTITY_SHA256
            or int(report.get('source_identities', -1)) != 564
            or int(report.get('missing_identities', -1)) != 11
            or int(report.get('source_rows', -1)) != 81909661
            or int(report.get('exception_rows', -1)) != 520
            or int(report.get('target_rows', -1)) != 0
            or report.get('manifest_sha256') != EXPECTED_ARCHIVE_MANIFEST_SHA256
            or hashlib.sha256(manifest).hexdigest() != EXPECTED_ARCHIVE_MANIFEST_SHA256
            or report.get('exceptions_sha256') != EXPECTED_ARCHIVE_EXCEPTIONS_SHA256
            or hashlib.sha256(exceptions).hexdigest() != EXPECTED_ARCHIVE_EXCEPTIONS_SHA256):
        raise ValueError('Pinned 1-minute archive manifest changed')
    rows = [json.loads(line) for line in manifest.splitlines()]
    identities = [(row.get('market'), row.get('code')) for row in rows]
    if len(rows) != 575 or identities != sorted(set(identities)):
        raise ValueError('Pinned 1-minute archive identities changed')
    if Counter(row.get('status') for row in rows) != Counter(SCANNED=564,
                                                              NODE_MISSING=11):
        raise ValueError('Pinned 1-minute archive coverage changed')
    return {(row['market'], row['code']): row for row in rows}


def bar_stamp(bar):
    try:
        return ((10000 * int(bar['year']) + 100 * int(bar['month'])
                 + int(bar['day'])) * 10000 + 100 * int(bar['hour'])
                + int(bar['minute']))
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError('Malformed official index minute timestamp') from exc


def convert_page(bars, market, code, datetime_type):
    if bars is None:
        return None
    if not isinstance(bars, list):
        raise ValueError('Unexpected official TDX index response type')
    stamps = [bar_stamp(bar) for bar in bars]
    if stamps != sorted(set(stamps)):
        raise ValueError('Official index minute page is duplicate or unordered')
    rows = []
    for stamp, bar in zip(stamps, bars):
        if not START <= stamp < END:
            continue
        try:
            numbers = [float(bar[name]) for name in
                       ('open', 'high', 'low', 'close', 'amount', 'vol')]
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError('Malformed official index minute bar: ' + market + code) from exc
        opening, high, low, close, amount, volume = numbers
        if (not all(math.isfinite(value) for value in numbers)
                or opening <= 0 or high < opening or low <= 0 or low > opening
                or high < low or close <= 0 or amount < 0 or volume < 0):
            raise ValueError('Invalid official index minute bar: ' + market + code
                             + ' ' + str(stamp))
        encoded = [int(value * 1000) for value in numbers[:4]]
        epoch = datetime_type(stamp).timestamp_utc() // 1000000
        row = dict(zip(FIELDS, (market, code, epoch, *encoded,
                                int(numbers[4]), int(numbers[5] * 1000))))
        if any(value < 0 or value > 2**32 - 1 for value in encoded):
            raise ValueError('Official index minute price exceeds target UInt32')
        if row['amount'] > 2**64 - 1 or row['volume'] > 2**64 - 1:
            raise ValueError('Official index minute turnover exceeds target UInt64')
        exception = None
        if close < low or close > high:
            direction = 'close_below_low' if close < low else 'close_above_high'
            delta = (encoded[2] - encoded[3] if close < low
                     else encoded[3] - encoded[1])
            exception = dict(market=market, code=code, datetime=stamp,
                             open=encoded[0], high=encoded[1], low=encoded[2],
                             close=encoded[3], direction=direction,
                             delta=max(delta, 0),
                             relative_ppm=round(max(delta, 0) * 1000000
                                                / encoded[3], 4))
        rows.append((stamp, row, exception))
    return stamps, rows


def validate_overlap(archive_prices, official_row):
    for field in ('open', 'high', 'close'):
        saved, current = archive_prices[field], official_row[field]
        if saved <= 0 or abs(saved - current) / saved > 0.01:
            raise ValueError('Official TDX overlap differs by more than 1%: ' + field)
    saved, current = archive_prices['low'], official_row['low']
    if saved <= 0 or (abs(saved - current) / saved > 0.01
                      and abs(saved - current) > 10):
        raise ValueError('Official TDX overlap differs by more than 1%: low')


def capture_identity(api, market, code, archive_last, archive_prices, datetime_type,
                     category=CATEGORY):
    observed = {}
    response = None
    requests = 0
    reached_archive = archive_last is None
    for page in range(MAX_PAGES):
        try:
            bars = api.get_index_bars(category, MARKETS[market], code,
                                      page * PAGE_SIZE, PAGE_SIZE)
        except Exception as exc:
            raise ConnectionError('Official TDX index request failed') from exc
        requests += 1
        if bars is None:
            try:
                sentinel = api.get_index_bars(category, MARKETS['SH'],
                                              '000001', 0, 1)
            except Exception as exc:
                raise ConnectionError('Official TDX sentinel request failed') from exc
            requests += 1
            if not sentinel:
                raise ConnectionError(
                    'TDX sentinel failed after empty index response')
        try:
            converted = convert_page(bars, market, code, datetime_type)
        except ValueError as exc:
            raise SourceDataError(str(exc), requests) from exc
        if converted is None:
            response = 'SOURCE_NONE' if response is None else response
            break
        stamps, rows = converted
        if not bars:
            response = 'SOURCE_EMPTY' if response is None else response
            break
        response = 'BARS'
        for stamp, row, exception in rows:
            if stamp in observed:
                raise SourceDataError(
                    'Official TDX pagination returned a duplicate timestamp', requests)
            observed[stamp] = (row, exception)
        if archive_last is not None and stamps and stamps[0] <= archive_last:
            reached_archive = True
            break
        if len(bars) < PAGE_SIZE:
            break
    else:
        raise SourceDataError(
            'Official TDX pagination exceeded the reviewed limit', requests)
    ordered = sorted(observed.items())
    if archive_last is not None:
        newer = [item for item in ordered if item[0] > archive_last]
        if newer and (not reached_archive or archive_last not in observed):
            raise SourceDataError(
                'Official TDX tail does not overlap the archive boundary', requests)
        overlap_verified = archive_last in observed
        if overlap_verified:
            try:
                validate_overlap(archive_prices, observed[archive_last][0])
            except ValueError as exc:
                raise SourceDataError(str(exc), requests) from exc
        status = ('TAIL_BARS' if newer else
                  ('NO_NEWER_BARS' if response == 'BARS' else response))
        return ([value[0] for _, value in newer], status, requests,
                overlap_verified,
                [value[1] for _, value in newer if value[1] is not None])
    rows = [value[0] for _, value in ordered]
    exceptions = [value[1] for _, value in ordered if value[1] is not None]
    status = 'RETAINED_BARS_WITHOUT_ARCHIVE' if rows else response
    return rows, status, requests, False, exceptions


def archive_last_prices(handle, market, code, archive):
    if archive['status'] == 'NODE_MISSING':
        return None
    node_name = '/data/' + market + code
    if node_name not in handle:
        raise ValueError('Pinned archive node disappeared: ' + market + code)
    node = handle[node_name]
    position = lower_bound(node, int(archive['last']))
    if position >= len(node) or int(node[position]['datetime']) != int(archive['last']):
        raise ValueError('Pinned archive boundary disappeared: ' + market + code)
    raw = node[position]
    return {target: int(raw[source]) for target, source in
            (('open', 'openPrice'), ('high', 'highPrice'),
             ('low', 'lowPrice'), ('close', 'closePrice'))}


def console(report):
    names = ('status', 'production_writes', 'source_requests', 'source_statuses',
             'tail_rows', 'tail_rows_by_market', 'overlap_verified_identities',
             'candidate_sha256', 'source_errors', 'ohlc_exception_rows',
             'ohlc_exception_identities', 'ohlc_exceptions_sha256',
             'report_directory')
    summary = {name: report[name] for name in names if name in report}
    if 'ohlc_by_clock' in report:
        clocks = Counter(report['ohlc_by_clock'])
        summary['ohlc_by_clock_top'] = dict(clocks.most_common(5))
        summary['ohlc_by_clock_distinct'] = len(clocks)
    if report.get('error_examples'):
        summary['error_examples'] = report['error_examples'][:3]
    if 'error' in report:
        summary['error'] = report['error']
    print(json.dumps(summary, ensure_ascii=False, indent=2), flush=True)


def main():
    import h5py
    from hikyuu import Datetime
    from pytdx.hq import TdxHq_API

    archive = load_archive_manifest()
    package = Path(PYTHON).parent.parent / 'lib/python3.12/site-packages/hikyuu/data'
    module_hash = hashlib.sha256((package / 'pytdx_to_clickhouse.py').read_bytes()).hexdigest()
    if module_hash != MODULE_SHA256:
        raise ValueError('Installed Hikyuu official index importer changed')
    auth = json.loads(subprocess.check_output(
        ['sudo', '-n', 'python3', '-c', READER], text=True))
    db = MinuteDB(auth)
    keys, identity_hash = source_identity(db)
    if identity_hash != EXPECTED_IDENTITY_SHA256 or set(keys) != set(archive):
        raise ValueError('Live index identity scope differs from the archive manifest')
    target = target_state(db, '1MIN', keys)
    if target['rows'] or target['identities']:
        raise ValueError('Live 1-minute index target scope is no longer empty')
    parent = BASE / 'official_index_min1_tail'
    parent.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='run_', dir=parent))
    os.chmod(out, 0o755)
    report = dict(status='STARTED', production_writes=False,
                  report_directory=str(out))
    api = TdxHq_API()
    if not api.connect(HOST, PORT, time_out=10):
        raise ConnectionError('Official TDX endpoint unavailable')
    digest = hashlib.sha256()
    statuses, rows_by_market = Counter(), Counter()
    details, errors, ohlc_exceptions = [], [], []
    request_count = overlap_count = 0
    try:
        candidate_path = out / 'candidate.jsonl'
        with candidate_path.open('wb') as stream:
            for market in ('BJ', 'SH', 'SZ'):
                path = ARCHIVES / 'merge_fixed_1min' / (market.lower() + '_1min.h5')
                if not path.is_file():
                    raise FileNotFoundError(path)
                with h5py.File(path, 'r') as handle:
                    for identity_market, code in keys:
                        if identity_market != market:
                            continue
                        item = archive[(market, code)]
                        last = item['last']
                        try:
                            prices = archive_last_prices(handle, market, code, item)
                            rows, status, requests, overlap, source_exceptions = capture_identity(
                                api, market, code, last, prices, Datetime)
                            error = None
                        except ConnectionError:
                            raise
                        except SourceDataError as exc:
                            rows, status, requests, overlap, source_exceptions = (
                                [], 'SOURCE_ERROR', exc.requests, False, [])
                            error = str(exc)[:250]
                        except Exception as exc:
                            rows, status, requests, overlap, source_exceptions = (
                                [], 'SOURCE_ERROR', 0, False, [])
                            error = str(exc)[:250]
                        request_count += requests
                        overlap_count += bool(overlap)
                        statuses[status] += 1
                        rows_by_market[market] += len(rows)
                        detail = dict(market=market, code=code,
                                      archive_status=item['status'], archive_last=last,
                                      status=status, requests=requests, rows=len(rows),
                                      first=rows[0]['date'] if rows else None,
                                      last=rows[-1]['date'] if rows else None,
                                      overlap_verified=bool(overlap),
                                      ohlc_exception_rows=len(source_exceptions),
                                      error=error)
                        details.append(detail)
                        ohlc_exceptions.extend(source_exceptions)
                        if error:
                            errors.append(detail)
                        for row in rows:
                            data = (json.dumps(row, separators=(',', ':')) + '\n').encode()
                            stream.write(data)
                            digest.update(data)
            stream.flush()
            os.fsync(stream.fileno())
    finally:
        api.disconnect()
    with (out / 'per-index.jsonl').open('w', encoding='utf-8') as stream:
        for row in details:
            stream.write(json.dumps(row, ensure_ascii=False, separators=(',', ':')) + '\n')
        stream.flush()
        os.fsync(stream.fileno())
    exception_digest = hashlib.sha256()
    with (out / 'ohlc-exceptions.jsonl').open('wb') as stream:
        for row in sorted(ohlc_exceptions, key=lambda item: (
                item['market'], item['code'], item['datetime'])):
            data = (json.dumps(row, separators=(',', ':')) + '\n').encode()
            stream.write(data)
            exception_digest.update(data)
        stream.flush()
        os.fsync(stream.fileno())
    tail_rows = sum(rows_by_market.values())
    exception_identities = {(row['market'], row['code']) for row in ohlc_exceptions}
    by_clock = Counter(f"{row['datetime'] % 10000:04d}" for row in ohlc_exceptions)
    report.update(status=(
        'OFFICIAL_INDEX_1MIN_TDX_TAIL_INCOMPLETE_NO_DATABASE_WRITES' if errors
        else ('OFFICIAL_INDEX_1MIN_TDX_TAIL_CAPTURED_WITH_OHLC_EXCEPTIONS_NO_DATABASE_WRITES'
              if ohlc_exceptions else
              'OFFICIAL_INDEX_1MIN_TDX_TAIL_CAPTURED_NO_DATABASE_WRITES')),
                  captured_at_utc=datetime.now(timezone.utc).isoformat(),
                  tdx_host=HOST, tdx_port=PORT,
                  official_module_sha256=module_hash,
                  identity_sha256=identity_hash,
                  archive_manifest_sha256=EXPECTED_ARCHIVE_MANIFEST_SHA256,
                  source_requests=request_count,
                  source_statuses=dict(sorted(statuses.items())),
                  tail_rows=tail_rows,
                  tail_rows_by_market=dict(sorted(rows_by_market.items())),
                  overlap_verified_identities=overlap_count,
                  candidate_sha256=digest.hexdigest(),
                  source_errors=len(errors),
                  ohlc_exception_rows=len(ohlc_exceptions),
                  ohlc_exception_identities=len(exception_identities),
                  ohlc_exceptions_sha256=exception_digest.hexdigest(),
                  ohlc_by_market=dict(sorted(Counter(
                      row['market'] for row in ohlc_exceptions).items())),
                  ohlc_by_direction=dict(sorted(Counter(
                      row['direction'] for row in ohlc_exceptions).items())),
                  ohlc_by_clock=dict(sorted(by_clock.items())),
                  error_examples=[{name: row[name] for name in
                                   ('market', 'code', 'error')} for row in errors[:3]],
                  limitations=('TDX retention cannot replace history for archive-missing '
                               'identities; those retained-only rows remain explicitly labelled.'))
    durable_json(out / 'report.json', report)
    console(report)


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        print(json.dumps({
            'status': 'OFFICIAL_INDEX_1MIN_TDX_TAIL_STOPPED',
            'production_writes': False,
            'error': str(exc)[:500],
        }, ensure_ascii=False, indent=2), flush=True)
        raise SystemExit(1)
