"""Read-only TDX depth probe for every Hikyuu K-line table period."""
import datetime as dt
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile

from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_index_kline_feasibility import HOST, PORT, MARKETS, MODULE_SHA256
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE, PYTHON


PERIODS = {
    'DAY': ('day_k', 9, 'HIKYUU_OFFICIAL_TDX', None),
    'WEEK': ('week_k', 5, 'HIKYUU_OFFICIAL_TDX', None),
    'MONTH': ('month_k', 6, 'HIKYUU_OFFICIAL_TDX', None),
    'QUARTER': ('quarter_k', 10, 'HIKYUU_OFFICIAL_TDX', None),
    'YEAR': ('year_k', 11, 'HIKYUU_OFFICIAL_TDX', None),
    '1MIN': ('min_k', 8, 'HIKYUU_OFFICIAL_TDX', 240),
    '5MIN': ('min5_k', 0, 'HIKYUU_OFFICIAL_TDX', 48),
    '15MIN': ('min15_k', 1, 'HIKYUU_OFFICIAL_TDX', 16),
    '30MIN': ('min30_k', 2, 'HIKYUU_OFFICIAL_TDX', 8),
    '60MIN': ('min60_k', 3, 'HIKYUU_OFFICIAL_TDX', 4),
}
TDX_PARAM_NAMES = {
    'DAY': 'KLINE_TYPE_RI_K',
    'WEEK': 'KLINE_TYPE_WEEKLY',
    'MONTH': 'KLINE_TYPE_MONTHLY',
    'QUARTER': 'KLINE_TYPE_3MONTH',
    'YEAR': 'KLINE_TYPE_YEARLY',
    '1MIN': 'KLINE_TYPE_1MIN',
    '5MIN': 'KLINE_TYPE_5MIN',
    '15MIN': 'KLINE_TYPE_15MIN',
    '30MIN': 'KLINE_TYPE_30MIN',
    '60MIN': 'KLINE_TYPE_1HOUR',
}
NO_DIRECT_SOURCE = {
    'HALFYEAR': {'table': 'halfyear_k', 'handler': 'NO_APPROVED_DIRECT_SOURCE'},
    '2HOUR': {'table': 'hour2_k', 'handler': 'NO_APPROVED_DIRECT_SOURCE'},
}
INDEX_SAMPLES = (('SH', '000001'), ('SZ', '399001'), ('BJ', '899050'))
MAX_OFFSET = 1 << 20


def bar_datetime(bar, intraday):
    values = [int(bar[key]) for key in ('year', 'month', 'day')]
    if intraday:
        values.extend(int(bar[key]) for key in ('hour', 'minute'))
        return dt.datetime(*values).isoformat(sep=' ', timespec='minutes')
    return dt.date(*values).isoformat()


def table_inventory(db):
    names = set(PERIODS[name][0] for name in PERIODS)
    names.update(item['table'] for item in NO_DIRECT_SOURCE.values())
    rows = db.rows(
        "SELECT name,toString(total_rows) AS rows FROM system.tables "
        "WHERE database='hku_data' AND name IN ("
        + ','.join("'" + name + "'" for name in sorted(names)) + ')')
    found = {row['name']: int(row['rows']) for row in rows}
    missing = sorted(names - set(found))
    if missing:
        raise ValueError('Missing formal Hikyuu K-line tables: ' + ','.join(missing))
    return found


def equity_samples(db):
    rows = db.rows(
        "SELECT market,code,name,startDate FROM hku_base.stock "
        "WHERE market IN ('SH','SZ','BJ') AND type IN (1,8,9,11) "
        "AND valid=1 ORDER BY market,startDate,code")
    result = {}
    for row in rows:
        result.setdefault(row['market'], row)
    if set(result) != set(MARKETS):
        raise ValueError('Cannot select one active equity sample for every market')
    return [result[market] for market in sorted(result)]


def fetch(api, method, category, market, code, offset, count):
    return getattr(api, method)(category, MARKETS[market], code, offset, count)


def probe_depth(api, method, market, code, category, intraday, bars_per_day):
    latest_page = fetch(api, method, category, market, code, 0, 800)
    if not latest_page:
        return {'status': 'SOURCE_EMPTY', 'depth_rows': 0}

    low, high = 0, 800
    while high <= MAX_OFFSET:
        if fetch(api, method, category, market, code, high, 1):
            low, high = high, high * 2
        else:
            break
    if high > MAX_OFFSET:
        return {
            'status': 'DEPTH_EXCEEDS_PROBE_LIMIT',
            'depth_rows_lower_bound': low + 1,
            'latest': bar_datetime(latest_page[-1], intraday),
        }

    while low + 1 < high:
        middle = (low + high) // 2
        if fetch(api, method, category, market, code, middle, 1):
            low = middle
        else:
            high = middle
    oldest = fetch(api, method, category, market, code, low, 1)
    if not oldest:
        raise ValueError('TDX depth boundary was not reproducible')
    first = bar_datetime(oldest[0], intraday)
    last = bar_datetime(latest_page[-1], intraday)
    result = {
        'status': 'EXACT_BOUNDARY',
        'depth_rows': low + 1,
        'first': first,
        'last': last,
        'span_calendar_days': (dt.date.fromisoformat(last[:10])
                               - dt.date.fromisoformat(first[:10])).days + 1,
    }
    if bars_per_day:
        result['approx_full_sessions'] = round((low + 1) / bars_per_day, 2)
    return result


def source_samples(db):
    indexes = db.rows(
        "SELECT market,code,name,startDate FROM hku_base.stock WHERE type=2 "
        "AND (market,code) IN (('SH','000001'),('SZ','399001'),('BJ','899050')) "
        "ORDER BY market,code")
    if {(row['market'], row['code']) for row in indexes} != set(INDEX_SAMPLES):
        raise ValueError('Representative index identities are absent from Hikyuu directory')
    return [('INDEX', 'get_index_bars', row) for row in indexes] + [
        ('EQUITY', 'get_security_bars', row) for row in equity_samples(db)]


def run_probes(samples):
    from pytdx.hq import TdxHq_API
    from pytdx.params import TDXParams

    for period, attribute in TDX_PARAM_NAMES.items():
        if getattr(TDXParams, attribute) != PERIODS[period][1]:
            raise ValueError('Installed pytdx period mapping changed: ' + period)

    details = []
    for kind, method, identity in samples:
        api = TdxHq_API()
        if not api.connect(HOST, PORT, time_out=10):
            raise ConnectionError('Official TDX endpoint unavailable')
        try:
            for period, (table, category, handler, bars_per_day) in PERIODS.items():
                try:
                    result = probe_depth(
                        api, method, identity['market'], identity['code'], category,
                        bars_per_day is not None, bars_per_day)
                except Exception as exc:
                    result = {'status': 'SOURCE_ERROR', 'error': str(exc)[:250]}
                details.append({
                    'period': period, 'table': table, 'tdx_category': category,
                    'configured_handler': handler, 'kind': kind,
                    'market': identity['market'], 'code': identity['code'],
                    'name': identity['name'], 'directory_start_date': identity['startDate'],
                    **result,
                })
        finally:
            api.disconnect()
    return details


def summarize(details):
    def kind_summary(rows, kind):
        selected = [row for row in rows if row['kind'] == kind]
        statuses = {}
        for row in selected:
            statuses[row['status']] = statuses.get(row['status'], 0) + 1
        first = [row['first'] for row in selected if row.get('first')]
        depths = [row['depth_rows'] for row in selected if 'depth_rows' in row]
        result = {'samples': len(selected), 'statuses': statuses}
        if first:
            result['first_earliest'] = min(first)
            result['first_latest'] = max(first)
        if depths:
            result['depth_rows_min'] = min(depths)
            result['depth_rows_max'] = max(depths)
        return result

    summary = {}
    for period, (table, category, handler, _) in PERIODS.items():
        rows = [row for row in details if row['period'] == period]
        summary[period] = {
            'table': table,
            'tdx_category': category,
            'configured_handler': handler,
            'index': kind_summary(rows, 'INDEX'),
            'equity': kind_summary(rows, 'EQUITY'),
        }
    return summary


def console_period(period, item):
    def compact(kind):
        source = item[kind]
        result = {'statuses': source['statuses']}
        if source.get('first_earliest'):
            result['first_range'] = [source['first_earliest'], source['first_latest']]
        if source.get('depth_rows_min') is not None:
            result['depth_rows_range'] = [source['depth_rows_min'],
                                          source['depth_rows_max']]
        return result

    return {
        'period': period,
        'table': item['table'],
        'tdx_category': item['tdx_category'],
        'configured_handler': item['configured_handler'],
        'index': compact('index'),
        'equity': compact('equity'),
    }


def main():
    package = Path(PYTHON).parent.parent / 'lib/python3.12/site-packages/hikyuu/data'
    module_hash = hashlib.sha256((package / 'pytdx_to_clickhouse.py').read_bytes()).hexdigest()
    if module_hash != MODULE_SHA256:
        raise ValueError('Installed official Hikyuu TDX importer changed')
    auth = json.loads(subprocess.check_output(
        ['sudo', '-n', 'python3', '-c', READER], text=True))
    db = MinuteDB(auth)
    tables = table_inventory(db)
    samples = source_samples(db)
    details = run_probes(samples)
    failed = sum(row['status'] == 'SOURCE_ERROR' for row in details)
    report = {
        'status': ('HIKYUU_TDX_PERIOD_DEPTH_PROBED_NO_WRITES' if not failed
                   else 'HIKYUU_TDX_PERIOD_DEPTH_INCOMPLETE_NO_WRITES'),
        'production_writes': False,
        'tdx_host': HOST,
        'tdx_port': PORT,
        'official_module_sha256': module_hash,
        'hikyuu_table_rows': tables,
        'sample_identities': len(samples),
        'by_period': summarize(details),
        'without_direct_tdx_category': NO_DIRECT_SOURCE,
        'source_errors': failed,
        'details': details,
        'limitations': ('Depth is endpoint- and identity-specific. Intraday session counts '
                        'assume standard A-share sessions; detailed dates are authoritative.'),
    }
    out = BASE / 'tdx_period_depth'
    out.mkdir(parents=True, exist_ok=True)
    path = Path(tempfile.mkdtemp(prefix='run_', dir=out)) / 'report.json'
    report['report_path'] = str(path)
    durable_json(path, report)
    for period, item in report['by_period'].items():
        print(json.dumps(console_period(period, item), ensure_ascii=False), flush=True)
    print(json.dumps({key: report[key] for key in (
        'status', 'production_writes', 'sample_identities',
        'without_direct_tdx_category', 'source_errors', 'report_path')},
        ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
