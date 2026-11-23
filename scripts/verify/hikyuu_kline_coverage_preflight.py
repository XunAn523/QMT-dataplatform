"""Read-only, per-security coverage inventory before native TDX backfills.

No K-line values are generated or changed. Date/count gaps are review candidates,
not proof of missing trades. Full day counts are compressed in artifacts; only
range summaries are printed. TDX depth checks are explicitly sampled.
"""
from collections import Counter, defaultdict
import datetime as dt
import gzip
import json
from pathlib import Path
import re
import sys
import tempfile
from urllib.error import HTTPError

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))

from hikyuu_clickhouse_auth import load_auth
from hikyuu_daily_incremental import durable_json, enabled_periods, index_identities, load_registry, sha256_file
from hikyuu_fund_release import HELD, load_fund_release
from import_first_minute_day import MinuteDB
from prepare_hikyuu_daily_incremental import market_watermark
from probe_hikyuu_tdx_period_depth import probe_depth
from probe_index_kline_feasibility import HOST, MARKETS, PORT
from test_qmt_isolated import BASE

OUTPUT_ROOT = BASE / 'kline_coverage_preflight_20261022'
BATCH_SIZE = 32
KINDS = ('EQUITY', 'INDEX', 'FUND')
MINUTE_COUNTS = {'1MIN': {240, 241}, '5MIN': {48}, '15MIN': {16},
                 '30MIN': {8}, '60MIN': {4}}


def save_line(stream, value):
    stream.write(json.dumps(value, ensure_ascii=False, separators=(',', ':')) + '\n')


def identity_scope(db, fund):
    rows = db.rows('SELECT market,code,name,type,valid,startDate,endDate '
                   'FROM hku_base.stock ORDER BY market,code')
    by_key = {}
    for row in rows:
        key = row['market'], row['code']
        if key in by_key:
            raise ValueError('Duplicate security directory identity')
        by_key[key] = row
    index_keys = set(index_identities(db))
    fund_keys = {(row['market'], row['code']) for row in fund['plan']['identities']}
    keys = set(key for key, row in by_key.items() if int(row['type']) in (1, 8, 9, 11))
    keys |= index_keys | fund_keys
    if not keys or not fund_keys or fund_keys & HELD:
        raise ValueError('Invalid accepted identity scope')
    result = []
    for market, code in sorted(keys):
        if market not in MARKETS or not re.fullmatch(r'\d{6}', code):
            raise ValueError('Unsafe identity')
        row = by_key.get((market, code))
        if row is None:
            raise ValueError('Accepted identity missing from directory: ' + market + code)
        kind = 'INDEX' if (market, code) in index_keys else 'FUND' if (market, code) in fund_keys else 'EQUITY'
        allowed = {'INDEX': {2}, 'FUND': {4, 5}, 'EQUITY': {1, 8, 9, 11}}[kind]
        if int(row['type']) not in allowed:
            raise ValueError('Accepted security type changed: ' + market + code)
        result.append(dict(row, kind=kind))
    return result


def snapshot(db, fund):
    from hikyuu_fund_daily import accepted
    markets, compact = market_watermark(db)
    fund_through = accepted(fund)['through']
    return dict(market_watermark=markets, fund_through=fund_through,
                through=min(dt.datetime.strptime(str(compact), '%Y%m%d').date().isoformat(),
                            fund_through),
                tables=db.rows("SELECT name,toString(uuid) AS uuid FROM system.tables "
                               "WHERE database='hku_data' AND name IN ("
                               + ','.join("'"+row['target_table']+"'" for row in enabled_periods(load_registry()))
                               + ') ORDER BY name'))


def coverage_query(period, market, codes, through):
    table = period['target_table']
    allowed = {row['target_table'] for row in enabled_periods(load_registry())}
    if (table not in allowed or market not in MARKETS or not codes
            or any(not re.fullmatch(r'\d{6}', code) for code in codes)):
        raise ValueError('Unsafe coverage query')
    end = (dt.date.fromisoformat(through) + dt.timedelta(days=1)).isoformat()
    return (
        'SELECT toString(code) AS code,min(first_stamp) AS first,max(last_stamp) AS last,'
        'arraySort(groupArray(tuple(toString(trade_day),bars,stamps))) AS days FROM ('
        "SELECT code,toDate(date,'Asia/Shanghai') AS trade_day,count() AS bars,"
        "uniqExact(date) AS stamps,toString(min(date),'Asia/Shanghai') AS first_stamp,"
        "toString(max(date),'Asia/Shanghai') AS last_stamp FROM hku_data." + table
        + " PREWHERE market='"+market+"' AND code IN ("
        + ','.join("'"+code+"'" for code in codes) + ')'
        + " WHERE date<toDateTime('"+end+" 00:00:00','Asia/Shanghai')"
        + ' GROUP BY code,trade_day) GROUP BY code'
    )


def query_batch(db, period, market, codes, through):
    sql = coverage_query(period, market, codes, through)
    try:
        return db.rows(sql, max_rows_to_read=50000000)
    except HTTPError as exc:
        detail = exc.read(4096).decode('utf-8', errors='replace')
        # Only a proven read-limit failure permits smaller read-only queries.
        if exc.code == 500 and 'Code: 158.' in detail and 'TOO_MANY_ROWS' in detail and len(codes) > 1:
            middle = len(codes) // 2
            return (query_batch(db, period, market, codes[:middle], through)
                    + query_batch(db, period, market, codes[middle:], through))
        raise ValueError('Coverage SELECT failed: HTTP '+str(exc.code)+': '+detail[:700]) from exc


def date_ranges(days):
    """Describe candidate dates without inventing trading-day adjacency."""
    days = sorted(set(days))
    return dict(count=len(days), first=days[0] if days else None,
                last=days[-1] if days else None, dates=days)


def period_unit(name, day):
    day = dt.date.fromisoformat(day)
    if name == 'WEEK':
        return (day-dt.timedelta(days=day.weekday())).isoformat()
    if name == 'MONTH':
        return day.strftime('%Y-%m')
    if name == 'QUARTER':
        return str(day.year)+'-Q'+str((day.month-1)//3+1)
    if name == 'YEAR':
        return str(day.year)
    raise ValueError('Not a long period')


def analyze(period, identity, actual, day_dates):
    name = period['name']
    values = [] if actual is None else actual['days']
    days = [row[0] for row in values]
    if days != sorted(set(days)) or any(len(row) != 3 or not 0 < int(row[2]) <= int(row[1]) for row in values):
        raise ValueError('Malformed per-day inventory')
    for day in days:
        dt.date.fromisoformat(day)
    duplicate_dates = [row[0] for row in values if int(row[1]) != int(row[2])]
    unusual = [row[0] for row in values if int(row[2]) not in MINUTE_COUNTS.get(name, {1})]
    present = set(days)
    missing = sorted(day for day in day_dates if days and days[0] <= day <= days[-1] and day not in present) if name in MINUTE_COUNTS else []
    before = sorted(day for day in day_dates if days and day < days[0]) if name in MINUTE_COUNTS else []
    after = sorted(day for day in day_dates if days and day > days[-1]) if name in MINUTE_COUNTS else []
    units = []
    if name in {'WEEK', 'MONTH', 'QUARTER', 'YEAR'} and days:
        observed = {period_unit(name, day) for day in days}
        units = sorted({period_unit(name, day) for day in day_dates
                        if days[0] <= day <= days[-1]} - observed)
    return dict(period=name, kind=identity['kind'], market=identity['market'], code=identity['code'],
                name=identity['name'], active=bool(identity['valid']),
                status='HAS_DATA' if days else 'NO_DATA',
                first=actual['first'] if days else None, last=actual['last'] if days else None,
                trading_dates=len(days), duplicate_dates=date_ranges(duplicate_dates),
                count_review_dates=date_ranges(unusual),
                missing_dates_vs_own_day_within_observed_span=date_ranges(missing),
                day_reference_before_period_start=date_ranges(before),
                day_reference_after_period_end=date_ranges(after),
                missing_long_units_vs_own_day=dict(count=len(units), units=units),
                continuity='NOT_CERTIFIED_REQUIRES_NATIVE_SOURCE_AND_TRADING_STATUS')


def range_summary(rows):
    result = {}
    for kind in KINDS:
        selected = [row for row in rows if row['kind'] == kind]
        first = sorted(row['first'] for row in selected if row['first'])
        last = sorted(row['last'] for row in selected if row['last'])
        result[kind] = dict(first_range=[first[0], first[-1]] if first else None,
                            last_range=[last[0], last[-1]] if last else None,
                            empty_identities=sum(row['status'] == 'NO_DATA' for row in selected),
                            review_identities=sum(bool(row['duplicate_dates']['count']
                                or row['count_review_dates']['count']
                                or row['missing_dates_vs_own_day_within_observed_span']['count']
                                or row['missing_long_units_vs_own_day']['count']
                                or row.get('missing_benchmark_day_candidates', {}).get('count', 0)) for row in selected))
    return result


def depth_samples(scope, day_inventory):
    groups = defaultdict(list)
    for row in scope:
        record = day_inventory[(row['market'], row['code'])]
        if record['first']:
            groups[(row['kind'], row['market'])].append(row)
    selected = []
    for group in sorted(groups):
        rows = sorted(groups[group], key=lambda row: (
            day_inventory[(row['market'], row['code'])]['first'], row['code']))
        for row in (rows[0], rows[-1]):
            if row not in selected:
                selected.append(row)
    return selected


class CheckedTDX:
    def __init__(self, api):
        self.api = api

    def __getattr__(self, name):
        if name not in ('get_index_bars', 'get_security_bars'):
            raise AttributeError(name)
        def fetch(*args):
            value = getattr(self.api, name)(*args)
            if not isinstance(value, list):
                raise ConnectionError('TDX returned a non-list reply')
            if not value:
                confirmation = getattr(self.api, name)(*args)
                if confirmation != []:
                    raise ConnectionError('TDX empty boundary was not reproduced')
            return value
        return fetch


def source_probe(samples, periods, stream):
    from pytdx.hq import TdxHq_API
    results = []
    for identity in samples:
        api = TdxHq_API(raise_exception=True)
        try:
            if not api.connect(HOST, PORT, time_out=10):
                raise ConnectionError('TDX depth endpoint unavailable')
            checked = CheckedTDX(api)
            for period in periods:
                try:
                    result = probe_depth(checked,
                        'get_index_bars' if identity['kind'] == 'INDEX' else 'get_security_bars',
                        identity['market'], identity['code'], period['tdx_category'],
                        period['name'] in MINUTE_COUNTS, None)
                except Exception as exc:
                    result = dict(status='SOURCE_ERROR', error_type=type(exc).__name__, error=str(exc)[:300])
                row = dict(period=period['name'], kind=identity['kind'], market=identity['market'],
                           code=identity['code'], sample_only=True, **result)
                save_line(stream, row)
                stream.flush()
                results.append(row)
        except Exception as exc:
            row = dict(kind=identity['kind'], market=identity['market'], code=identity['code'],
                       sample_only=True, status='SOURCE_ERROR', error_type=type(exc).__name__,
                       error=str(exc)[:300])
            save_line(stream, row)
            stream.flush()
            results.append(row)
        finally:
            api.disconnect()
    return results


def run(db, output):
    fund = load_fund_release(required=True)
    before = snapshot(db, fund)
    if len(before['tables']) != 10:
        raise ValueError('One or more official period tables are missing')
    scope = identity_scope(db, fund)
    durable_json(output / 'scope.json', scope)
    durable_json(output / 'snapshot-before.json', before)
    periods = enabled_periods(load_registry())
    day_dates, day_inventory, summaries = {}, {}, {}
    with gzip.open(output / 'day-counts.jsonl.gz', 'wt', encoding='utf-8') as counts, \
            gzip.open(output / 'ranges-and-review.jsonl.gz', 'wt', encoding='utf-8') as ranges:
        for period in periods:
            records = []
            for market in sorted(MARKETS):
                identities = [row for row in scope if row['market'] == market]
                for offset in range(0, len(identities), BATCH_SIZE):
                    batch = identities[offset:offset+BATCH_SIZE]
                    found = query_batch(db, period, market, [row['code'] for row in batch], before['through'])
                    by_code = {row['code']: row for row in found}
                    if len(by_code) != len(found) or set(by_code) - {row['code'] for row in batch}:
                        raise ValueError('Coverage SELECT returned duplicate or unrelated identities')
                    for identity in batch:
                        key = identity['market'], identity['code']
                        actual = by_code.get(identity['code'])
                        record = analyze(period, identity, actual, day_dates.get(key, set()))
                        save_line(counts, dict(period=period['name'], market=market, code=identity['code'],
                                               days=actual['days'] if actual else []))
                        records.append(record)
                        if period['name'] == 'DAY':
                            day_inventory[key] = record
                            day_dates[key] = {row[0] for row in actual['days']} if actual else set()
            if period['name'] == 'DAY':
                benchmark = day_dates.get(('SH', '000001'), set())
                if not benchmark:
                    raise ValueError('Daily reference SH000001 is unavailable')
                for record in records:
                    first, last = record['first'], record['last']
                    present = day_dates[(record['market'], record['code'])]
                    record['missing_benchmark_day_candidates'] = date_ranges([
                        day for day in benchmark if first and first[:10] <= day <= last[:10]
                        and day not in present])
                    record['benchmark'] = 'DATABASE_SH000001_NOT_A_CERTIFIED_TRADING_CALENDAR'
            for record in records:
                save_line(ranges, record)
            summaries[period['name']] = range_summary(records)
            print(json.dumps(dict(period=period['name'], ranges=summaries[period['name']]),
                             ensure_ascii=False, separators=(',', ':')), flush=True)
    with (output / 'tdx-depth-samples.jsonl').open('w', encoding='utf-8') as stream:
        samples = depth_samples(scope, day_inventory)
        # Explicitly re-probe held funds and empty index identities; no admission
        # or metadata dates are invented when the source begins returning bars.
        samples += [row for row in scope if row['kind']=='INDEX'
                    and not day_inventory[(row['market'], row['code'])]['first']]
        samples += [dict(kind='FUND', market=market, code=code) for market,code in sorted(HELD)]
        depth = source_probe(samples, periods, stream)
    durable_json(output / 'tdx-depth-samples-summary.json', {
        period['name']: {kind: dict(
            statuses=dict(Counter(row['status'] for row in depth
                                 if row.get('period')==period['name'] and row['kind']==kind)),
            first_range=(lambda values: [min(values), max(values)] if values else None)([
                row['first'] for row in depth if row.get('period')==period['name']
                and row['kind']==kind and row.get('first')])) for kind in KINDS}
        for period in periods})
    after = snapshot(db, fund)
    durable_json(output / 'snapshot-after.json', after)
    if before != after or scope != identity_scope(db, fund):
        raise ValueError('Directory, table UUIDs or accepted watermarks changed during inventory; do not use as a backfill plan')
    durable_json(output / 'evidence-sha256.json', {
        path.name: sha256_file(path) for path in sorted(output.iterdir())
        if path.is_file() and path.name not in {'report.json', 'evidence-sha256.json'}})
    return dict(status='HIKYUU_KLINE_COVERAGE_INVENTORIED_NOT_A_COMPLETENESS_CERTIFICATE',
                production_writes=False, captured_through=before['through'], periods=summaries,
                scope_by_kind=dict(Counter(row['kind'] for row in scope)),
                inactive_equities_included=sum(row['kind'] == 'EQUITY' and not row['valid'] for row in scope),
                held_funds=[market+code for market, code in sorted(HELD)],
                tdx_depth_sample_identities=len(samples), source_errors=sum(row['status']=='SOURCE_ERROR' for row in depth),
                tdx_depth_sample_status='INCOMPLETE' if any(row['status']=='SOURCE_ERROR' for row in depth) else 'CAPTURED',
                source_depth_is_sample_only=True,
                limitations='Date/count/period gaps are candidates, not proven missing trades. DAY benchmark is the live SH000001 table, not an independently certified calendar. No native value or full timestamp comparison. Source depth samples (including possibly unclosed latest bars) do not certify all identities.',
                report_directory=str(output))


def main():
    OUTPUT_ROOT.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=OUTPUT_ROOT))
    report = dict(status='HIKYUU_KLINE_COVERAGE_PREFLIGHT_STARTED_NO_WRITES', production_writes=False,
                  report_directory=str(output))
    durable_json(output / 'report.json', report)
    try:
        report = run(MinuteDB(load_auth()), output)
        # Full ranges already printed once, and preserved in report.json.
        print(json.dumps({key:value for key,value in report.items() if key not in {'periods', 'limitations'}},
                         ensure_ascii=False, separators=(',', ':')), flush=True)
        return 0
    except Exception as exc:
        report.update(status='HIKYUU_KLINE_COVERAGE_PREFLIGHT_STOPPED_NO_WRITES',
                      error_type=type(exc).__name__, error=str(exc)[:1000])
        print(json.dumps(report, ensure_ascii=False), flush=True)
        return 1
    finally:
        durable_json(output / 'report.json', report)


if __name__ == '__main__':
    raise SystemExit(main())
