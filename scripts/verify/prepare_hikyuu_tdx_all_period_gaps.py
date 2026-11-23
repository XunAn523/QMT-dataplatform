"""Capture all ten native periods to proven TDX boundaries; prepare missing keys only.

Read-only ClickHouse access. No INSERT/ALTER/DROP, no metadata updates, no
replacement of QMT or TDX values. Candidate artifacts require later review.
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
import argparse
import datetime as dt
import gzip
import json
import os
from pathlib import Path
import sys
import tempfile
import time
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT/'historical/hikyuu/migration'))

import hikyuu_kline_coverage_preflight as inventory
import prepare_hikyuu_tdx_extended_additions as comparison
from collect_hikyuu_tdx_extended_history import getter
from hikyuu_clickhouse_auth import load_auth
from hikyuu_daily_incremental import (
    FIELDS, LONG_PERIODS, bar_stamp, durable_json, enabled_periods,
    encode_index_bar, encode_rowbinary, load_registry, schema_snapshot,
    selected_closed_period, sha256_file, stamp_day)
from hikyuu_fund_release import load_fund_release
from import_first_minute_day import MinuteDB
from prepare_hikyuu_direct_tdx_backfill import current_api, close_apis, official_module_hash
from test_qmt_isolated import BASE

CONTROL = BASE/'tdx_all_period_gaps_20261024'
NAMES = ('DAY','WEEK','MONTH','QUARTER','YEAR','1MIN','5MIN','15MIN','30MIN','60MIN')
PAGE_SIZE, MAX_PAGES = 800, 80
SUCCESS = 'HIKYUU_TDX_ALL_PERIOD_MISSING_KEYS_PREPARED_NOT_PUBLISHED'


def read(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      allow_nan=False, separators=(',', ':')).encode()


def proof(path):
    return dict(bytes=path.stat().st_size, sha256=sha256_file(path))


def anchor(name, bars, through):
    return canonical([bar for bar in bars if dt.date.fromisoformat(
        stamp_day(bar_stamp(name, bar))) <= through])


def page(api, identity, period, offset, record=None):
    bars = getter(api, identity, period, offset, PAGE_SIZE)
    if record:
        record(dict(offset=offset, count=PAGE_SIZE, bars=bars))
    if not bars:
        confirmation = getter(api, identity, period, offset, PAGE_SIZE)
        if record:
            record(dict(offset=offset, count=PAGE_SIZE, empty_confirmation=confirmation))
        if confirmation != []:
            raise ConnectionError('TDX empty boundary not reproduced')
        # An empty target must not certify a dead source connection.
        sentinel = api.get_index_bars(9, 1, '000001', 0, 1)
        if record:
            record(dict(boundary_sentinel=dict(market='SH',code='000001',category=9,bars=sentinel)))
        if not isinstance(sentinel, list) or len(sentinel) != 1:
            raise ConnectionError('TDX sentinel unavailable at empty boundary')
    return bars


def capture_once(path, identity, period, through, api):
    name = period['name']
    selected, issues = {}, Counter()
    offset, oldest, first_anchor = 0, None, None
    with gzip.open(path/'raw.jsonl.gz', 'wt', encoding='utf-8', compresslevel=1) as raw, \
            gzip.open(path/'issues.jsonl.gz', 'wt', encoding='utf-8') as log:
        for _ in range(MAX_PAGES):
            bars = page(api, identity, period, offset,
                        lambda value:raw.write(canonical(value).decode()+'\n'))
            if first_anchor is None:
                first_anchor = anchor(name, bars, through)
            if not bars:
                break
            stamps = [bar_stamp(name, bar) for bar in bars]
            if stamps != sorted(set(stamps)) or (oldest is not None and stamps[-1] >= oldest):
                raise ValueError('TDX pagination overlapped, shifted or duplicated')
            oldest = stamps[0]
            for stamp, bar in zip(stamps, bars):
                day = dt.date.fromisoformat(stamp_day(stamp))
                if day > through or (name in LONG_PERIODS and not selected_closed_period(name, day, through)):
                    continue
                try:
                    row, issue, _ = encode_index_bar(name, identity['market'], identity['code'], bar, {day.isoformat()})
                    binary = encode_rowbinary(row, name)
                except (ValueError, TypeError, OverflowError) as exc:
                    issues['UNENCODABLE_SOURCE'] += 1
                    log.write(canonical(dict(stamp=stamp, reason='UNENCODABLE_SOURCE',
                                             error_type=type(exc).__name__, raw=bar)).decode()+'\n')
                    continue
                if issue:
                    issues['RETAINED_NATIVE_OHLC'] += 1
                    log.write(canonical(dict(stamp=stamp, issue=issue, raw=bar)).decode()+'\n')
                selected[stamp] = binary
            # Actual returned length is the protocol offset, even after a short page.
            offset += len(bars)
        else:
            raise ValueError('TDX protocol safety cap reached without proven boundary')
        final = getter(api, identity, period, 0, PAGE_SIZE)
        raw.write(canonical(dict(offset=0, final_anchor=final)).decode()+'\n')
        if anchor(name, final, through) != first_anchor:
            raise ConnectionError('TDX completed latest page changed during capture')
    with (path/'source.rowbinary').open('wb') as stream:
        for stamp in sorted(selected):
            stream.write(selected[stamp])
        stream.flush()
        os.fsync(stream.fileno())
    return dict(rows=len(selected), first=min(selected) if selected else None,
                last=max(selected) if selected else None, source_depth_rows=offset,
                boundary='REPEATED_EMPTY_WITH_LIVE_SENTINEL', issues=dict(issues))


def capture(path, identity, period, through, plan_sha):
    path.mkdir(parents=True, exist_ok=True)
    marker = path/'source.json'
    if marker.exists():
        receipt = read(marker)
        if receipt.get('plan_sha256') != plan_sha:
            raise ValueError('Source receipt belongs to a different plan')
        expected = {'raw.jsonl.gz', 'issues.jsonl.gz', 'source.rowbinary'}
        if set(receipt.get('files', {})) != expected:
            raise ValueError('Committed source manifest changed')
        for name, value in receipt['files'].items():
            if proof(path/name) != value:
                raise ValueError('Committed source artifact changed: '+str(path/name))
        return receipt
    for attempt in range(3):
        try:
            with tempfile.TemporaryDirectory(prefix='capture_', dir=path) as temp:
                work = Path(temp)
                receipt = capture_once(work, identity, period, through, current_api())
                files = {name:proof(work/name) for name in ('raw.jsonl.gz','issues.jsonl.gz','source.rowbinary')}
                for name in files:
                    os.replace(work/name, path/name)
                receipt.update(plan_sha256=plan_sha, files=files)
                durable_json(marker, receipt)
                return receipt
        except (TimeoutError, ConnectionError) as exc:
            current_api(reset=True)
            if attempt == 2:
                raise
            time.sleep(attempt+1)


def source_values(path, name, identity, receipt):
    # The existing decoder validates identity, width, unique keys and boundaries.
    return comparison.decode_source(path/'source.rowbinary', name, identity, receipt)


def read_live(db, period, identity, source):
    if not source:
        return []
    market, code = identity['market'], identity['code']
    if (market not in inventory.MARKETS or not inventory.re.fullmatch(r'\d{6}', code)
            or period['name'] not in NAMES):
        raise ValueError('Unsafe live comparison identity')
    table = {row['name']:row['target_table'] for row in enabled_periods(load_registry())}[period['name']]
    if table != period['target_table']:
        raise ValueError('Unexpected target table')
    # One identity/range avoids a whole minute table scan and giant groupArray.
    rows = db.rows('SELECT groupArray(tuple(toUInt32(date),open,high,low,close,amount,volume)) AS payloads '
                   'FROM hku_data.'+table+" PREWHERE market='"+market+"' AND code='"+code+"' "
                   'WHERE date>=toDateTime('+str(min(source))+') AND date<=toDateTime('+str(max(source))+')',
                   max_rows_to_read=50000000)
    if len(rows) != 1:
        raise ValueError('Target comparison returned unexpected aggregate')
    return rows[0]['payloads']


def compare(path, identity, period, source, live):
    name = period['name']
    with gzip.open(path/'conflicts.jsonl.gz', 'wt', encoding='utf-8') as log, \
            (path/'missing.rowbinary').open('wb') as candidate:
        result = comparison.compare_identity(source, live, identity, name, log, candidate)
    # Record SDK/DST-incompatible missing keys; publication may not silently shift them.
    live_keys = {int(row[0]) for row in live}
    held = [epoch for epoch in source.keys()-live_keys if dt.datetime.fromtimestamp(
        epoch, ZoneInfo('Asia/Shanghai')).utcoffset() != dt.timedelta(hours=8)]
    result.update(timestamp_review_rows=len(held),
                  timestamp_review_epochs=sorted(held),
                  existing_values_action='KEEP_ALL_EXISTING_VALUES',
                  comparison_scope='SOURCE_FIRST_TO_LAST_ONLY')
    result['files'] = {name:proof(path/name) for name in ('conflicts.jsonl.gz','missing.rowbinary')}
    durable_json(path/'comparison.json', result)
    return result


@contextmanager
def work_lock(path):
    with (path/'lock').open('a') as stream:
        if os.name == 'posix':
            import fcntl
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def run(db, output):
    fund = load_fund_release()
    if fund is None:
        raise ValueError('Verified fund baseline is required')
    periods = enabled_periods(load_registry())
    if set(row['name'] for row in periods) != set(NAMES):
        raise ValueError('Expected the ten approved direct native periods')
    fresh = dict(scope=inventory.identity_scope(db, fund), snapshot=inventory.snapshot(db, fund),
                 schema=schema_snapshot(db, periods), official_module_sha256=official_module_hash(),
                 source_policy='ALL_TDX_AVAILABLE_KEYS_ADD_MISSING_PRESERVE_EXISTING',
                 script_sha256=sha256_file(Path(__file__)),
                 dependencies={name:sha256_file(Path(module.__file__)) for name,module in (
                     ('inventory',inventory),('comparison',comparison))},
                 paging_sha256=sha256_file(ROOT/'scripts/verify/collect_hikyuu_tdx_extended_history.py'),
                 connection_sha256=sha256_file(ROOT/'historical/hikyuu/migration/prepare_hikyuu_direct_tdx_backfill.py'),
                 encoding_sha256=sha256_file(ROOT/'historical/hikyuu/migration/hikyuu_daily_incremental.py'),
                 registry_sha256=sha256_file(ROOT/'historical/hikyuu/migration/hikyuu_daily_periods.json'))
    if (output/'plan.json').exists():
        plan = read(output/'plan.json')
        # Preserve cutoff when subsequent daily releases advance; require stable
        # source code, scope and table UUIDs, and refuse any watermark regression.
        stable = [key for key in fresh if key != 'snapshot']
        if (any(plan.get(key) != fresh[key] for key in stable)
                or fresh['snapshot']['through'] < plan['snapshot']['through']):
            raise ValueError('Pinned scope, code or formal schema changed; review before resuming')
    else:
        plan = fresh
        durable_json(output/'plan.json', plan)
    plan_sha = sha256_file(output/'plan.json')
    through = dt.date.fromisoformat(plan['snapshot']['through'])
    durable_json(output/'report.json', dict(status='STARTED_NO_WRITES',production_writes=False,
                                           captured_through=through.isoformat(),plan_sha256=plan_sha))
    summaries, errors, all_details = {}, [], []
    for name in NAMES:
        period = next(row for row in periods if row['name']==name)
        counts = Counter()
        started = time.monotonic()
        with ThreadPoolExecutor(max_workers=4) as pool:
            jobs = {pool.submit(capture, output/name/(row['market']+row['code']), row,
                                period, through, plan_sha):row for row in plan['scope']}
            for future in as_completed(jobs):
                identity = jobs[future]
                path = output/name/(identity['market']+identity['code'])
                try:
                    receipt = future.result()
                    source = source_values(path, name, identity, receipt)
                    live = read_live(db, period, identity, source)
                    result = compare(path, identity, period, source, live)
                    all_details.append(dict(period=name, market=identity['market'], code=identity['code'],
                                            path=str(path.relative_to(output)),
                                            source_sha256=sha256_file(path/'source.json'),
                                            comparison_sha256=sha256_file(path/'comparison.json')))
                    for key in ('missing','exact','conflicting','duplicate_live_rows','timestamp_review_rows'):
                        counts[key] += result[key]
                    counts['source_empty_identities'] += not source
                    counts['unencodable_rows'] += receipt['issues'].get('UNENCODABLE_SOURCE',0)
                except Exception as exc:
                    errors.append(dict(period=name, market=identity['market'], code=identity['code'],
                                       error_type=type(exc).__name__, error=str(exc)[:400]))
                    counts['errors'] += 1
                if time.monotonic()-started >= 120:
                    print(json.dumps(dict(period=name, completed=len(all_details), phase='READ_ONLY_CAPTURE_AND_COMPARE')), flush=True)
                    started = time.monotonic()
        close_apis()
        summaries[name] = dict(counts)
        print(json.dumps(dict(period=name, missing=counts['missing'], conflicts_kept=counts['conflicting'],
                              errors=counts['errors']), separators=(',',':')), flush=True)
    durable_json(output/'details.json', all_details)
    durable_json(output/'errors.json', errors)
    if schema_snapshot(db, periods) != plan['schema']:
        raise ValueError('Formal schema or UUID changed during comparison')
    report = dict(status=SUCCESS if not errors else 'HIKYUU_TDX_ALL_PERIOD_GAPS_INCOMPLETE_NO_WRITES',
                  production_writes=False, captured_through=through.isoformat(),
                  periods=summaries, source_errors=len(errors), plan_sha256=plan_sha,
                  missing_rows=sum(row.get('missing',0) for row in summaries.values()),
                  requires_review=True, target_recheck_required_before_publish=True,
                  report_directory=str(output), details_sha256=sha256_file(output/'details.json'))
    durable_json(output/'report.json', report)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work-name', default='full_depth_v1')
    args = parser.parse_args()
    if not inventory.re.fullmatch(r'[a-z0-9_]{1,48}', args.work_name):
        parser.error('work name must be a simple artifact directory name')
    output = CONTROL/args.work_name
    output.mkdir(parents=True, exist_ok=True)
    owns_lock = False
    try:
        with work_lock(output):
            owns_lock = True
            report = run(MinuteDB(load_auth()), output)
        print(json.dumps({key:value for key,value in report.items() if key!='periods'},
                         ensure_ascii=False, separators=(',',':')), flush=True)
        return 0 if report['status']==SUCCESS else 1
    except Exception as exc:
        report = dict(status='HIKYUU_TDX_ALL_PERIOD_GAPS_STOPPED_NO_WRITES',
                              production_writes=False, error_type=type(exc).__name__, error=str(exc)[:600],
                              report_directory=str(output))
        if owns_lock:
            durable_json(output/'report.json', report)
        print(json.dumps(report, ensure_ascii=False), flush=True)
        return 1
    finally:
        close_apis()


if __name__ == '__main__':
    raise SystemExit(main())
