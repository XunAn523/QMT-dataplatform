"""Read-only TDX history-depth probe for Hikyuu timeline/transdata tables."""
import datetime as dt
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile

from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_hikyuu_tdx_period_depth import source_samples
from probe_index_kline_feasibility import HOST, PORT, MARKETS, MODULE_SHA256
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE, PYTHON


COMMON_PYTDX_SHA256 = '73739aaa7f3cf9d16787c0dff5406c2a7888df9550614dc53f723b8b51a1eb31'
DAY_CATEGORY = 9
DAY_PAGE_SIZE = 800
MAX_DAY_PAGES = 128
TIMELINE_ROWS = 240
TRANS_PAGE_SIZE = 2000
TRANS_OFFICIAL_PAGES = 21
BOUNDARY_CHECK_DAYS = 3


def table_inventory(db):
    rows = db.rows(
        "SELECT name,toString(total_rows) AS rows FROM system.tables "
        "WHERE database='hku_data' AND name IN ('timeline','transdata')")
    found = {row['name']: int(row['rows']) for row in rows}
    missing = sorted({'timeline', 'transdata'} - set(found))
    if missing:
        raise ValueError('Missing formal Hikyuu detail tables: ' + ','.join(missing))
    return found


def trading_days(api, method, market, code):
    """Use the official TDX DAY series as the security's active-day calendar."""
    found = {}
    for page in range(MAX_DAY_PAGES):
        rows = getattr(api, method)(
            DAY_CATEGORY, MARKETS[market], code, page * DAY_PAGE_SIZE,
            DAY_PAGE_SIZE)
        if not rows:
            break
        for row in rows:
            if float(row.get('vol', 0)) <= 0:
                continue
            day = dt.date(int(row['year']), int(row['month']), int(row['day']))
            found[int(day.strftime('%Y%m%d'))] = day.isoformat()
        if len(rows) < DAY_PAGE_SIZE:
            break
    else:
        raise ValueError('TDX DAY calendar exceeded probe page limit')
    if not found:
        raise ValueError('TDX DAY calendar is empty')
    return [(key, found[key]) for key in sorted(found)]


def timeline_day(api, market, code, day):
    rows = api.get_history_minute_time_data(MARKETS[market], code, day)
    count = len(rows) if rows else 0
    return {'available': count == TIMELINE_ROWS, 'rows': count,
            'response': 'EXACT_240' if count == TIMELINE_ROWS
            else ('PARTIAL' if count else 'EMPTY')}


def trans_day(api, market, code, day, full=False):
    pages = TRANS_OFFICIAL_PAGES if full else 1
    total = 0
    fetched = 0
    for page in range(pages):
        rows = api.get_history_transaction_data(
            MARKETS[market], code, page * TRANS_PAGE_SIZE,
            TRANS_PAGE_SIZE, day)
        if not rows:
            break
        fetched += 1
        total += len(rows)
    result = {'available': total > 0, 'rows': total, 'pages': fetched,
              'response': 'BARS' if total else 'EMPTY'}
    if full and fetched == TRANS_OFFICIAL_PAGES:
        overflow = api.get_history_transaction_data(
            MARKETS[market], code, TRANS_OFFICIAL_PAGES * TRANS_PAGE_SIZE,
            1, day)
        result['official_page_cap_reached'] = bool(overflow)
    elif full:
        result['official_page_cap_reached'] = False
    return result


def boundary(days, fetch):
    """Find and locally validate the first available active trading day."""
    cache = {}

    def get(index):
        if index not in cache:
            cache[index] = fetch(days[index][0])
        return cache[index]

    newest = len(days) - 1
    latest = None
    for index in range(newest, max(-1, newest - 10), -1):
        if get(index)['available']:
            latest = index
            break
    if latest is None:
        return {
            'status': 'NO_RECENT_SOURCE_DATA',
            'history_days': len(days),
            'history_first': days[0][1],
            'history_last': days[-1][1],
        }

    if get(0)['available']:
        first = 0
        status = 'AVAILABLE_THROUGH_DAY_HISTORY_START'
    else:
        low, high = 0, latest
        while low + 1 < high:
            middle = (low + high) // 2
            if get(middle)['available']:
                high = middle
            else:
                low = middle
        first = high
        status = 'EXACT_OBSERVED_BOUNDARY'

    older = range(max(0, first - BOUNDARY_CHECK_DAYS), first)
    newer = range(first, min(latest + 1, first + BOUNDARY_CHECK_DAYS + 1))
    older_available = sum(bool(get(index)['available']) for index in older)
    newer_unavailable = sum(not bool(get(index)['available']) for index in newer)
    if older_available or newer_unavailable:
        status = 'NON_MONOTONIC_NEAR_BOUNDARY'
    return {
        'status': status,
        'history_days': len(days),
        'history_first': days[0][1],
        'history_last': days[-1][1],
        'first': days[first][1],
        'last': days[latest][1],
        'available_sessions': latest - first + 1,
        'span_calendar_days': (
            dt.date.fromisoformat(days[latest][1])
            - dt.date.fromisoformat(days[first][1])).days + 1,
        'boundary_checks': {
            'older_available': older_available,
            'newer_unavailable': newer_unavailable,
        },
        'boundary_response': get(first),
        'latest_response': get(latest),
        '_first_index': first,
        '_latest_index': latest,
    }


def probe_identity(api, kind, method, identity):
    market, code = identity['market'], identity['code']
    days = trading_days(api, method, market, code)
    result = {
        'kind': kind,
        'market': market,
        'code': code,
        'name': identity['name'],
        'directory_start_date': identity['startDate'],
    }
    try:
        timeline = boundary(
            days, lambda day: timeline_day(api, market, code, day))
    except Exception as exc:
        timeline = {'status': 'SOURCE_ERROR', 'error': str(exc)[:250]}
    try:
        trans = boundary(days, lambda day: trans_day(api, market, code, day))
        if trans.get('_first_index') is not None:
            for label, index_key in (('boundary_response', '_first_index'),
                                     ('latest_response', '_latest_index')):
                trans[label] = trans_day(
                    api, market, code, days[trans[index_key]][0], full=True)
    except Exception as exc:
        trans = {'status': 'SOURCE_ERROR', 'error': str(exc)[:250]}
    for item in (timeline, trans):
        item.pop('_first_index', None)
        item.pop('_latest_index', None)
    result['TIMELINE'] = timeline
    result['TRANSACTION'] = trans
    return result


def run_probes(samples):
    from pytdx.hq import TdxHq_API

    details = []
    for kind, method, identity in samples:
        api = TdxHq_API()
        if not api.connect(HOST, PORT, time_out=10):
            raise ConnectionError('Official TDX endpoint unavailable')
        try:
            try:
                details.append(probe_identity(api, kind, method, identity))
            except Exception as exc:
                details.append({
                    'kind': kind, 'market': identity['market'],
                    'code': identity['code'], 'name': identity['name'],
                    'status': 'SOURCE_ERROR', 'error': str(exc)[:250],
                })
        finally:
            api.disconnect()
    return details


def summarize(details, dataset):
    result = {}
    for kind in ('INDEX', 'EQUITY'):
        rows = [row[dataset] for row in details
                if row.get('kind') == kind and dataset in row]
        statuses = {}
        for row in rows:
            statuses[row['status']] = statuses.get(row['status'], 0) + 1
        first = [row['first'] for row in rows if row.get('first')]
        sessions = [row['available_sessions'] for row in rows
                    if row.get('available_sessions') is not None]
        spans = [row['span_calendar_days'] for row in rows
                 if row.get('span_calendar_days') is not None]
        cap = sum(bool(row.get('boundary_response', {}).get(
            'official_page_cap_reached')) or bool(row.get(
                'latest_response', {}).get('official_page_cap_reached'))
                  for row in rows)
        item = {'samples': len(rows), 'statuses': statuses}
        if first:
            item['first_range'] = [min(first), max(first)]
        if sessions:
            item['available_sessions_range'] = [min(sessions), max(sessions)]
        if spans:
            item['span_calendar_days_range'] = [min(spans), max(spans)]
        if dataset == 'TRANSACTION':
            item['official_page_cap_reached_samples'] = cap
        result[kind.lower()] = item
    return result


def console_line(dataset, summary):
    return {
        'dataset': dataset,
        'table': 'timeline' if dataset == 'TIMELINE' else 'transdata',
        'official_acceptance': ('exactly 240 rows per trading day'
                                if dataset == 'TIMELINE'
                                else 'up to 21 pages x 2000 rows per trading day'),
        **summary,
    }


def main():
    package = Path(PYTHON).parent.parent / 'lib/python3.12/site-packages/hikyuu/data'
    module_hash = hashlib.sha256((package / 'pytdx_to_clickhouse.py').read_bytes()).hexdigest()
    common_hash = hashlib.sha256((package / 'common_pytdx.py').read_bytes()).hexdigest()
    if module_hash != MODULE_SHA256 or common_hash != COMMON_PYTDX_SHA256:
        raise ValueError('Installed official Hikyuu TDX importer changed')
    auth = json.loads(subprocess.check_output(
        ['sudo', '-n', 'python3', '-c', READER], text=True))
    db = MinuteDB(auth)
    tables = table_inventory(db)
    samples = source_samples(db)
    details = run_probes(samples)
    errors = sum(
        row.get('status') == 'SOURCE_ERROR'
        or any(row.get(name, {}).get('status') == 'SOURCE_ERROR'
               for name in ('TIMELINE', 'TRANSACTION'))
        for row in details)
    by_dataset = {name: summarize(details, name)
                  for name in ('TIMELINE', 'TRANSACTION')}
    report = {
        'status': ('HIKYUU_TDX_INTRADAY_DETAIL_DEPTH_PROBED_NO_WRITES'
                   if not errors else
                   'HIKYUU_TDX_INTRADAY_DETAIL_DEPTH_INCOMPLETE_NO_WRITES'),
        'production_writes': False,
        'tdx_host': HOST,
        'tdx_port': PORT,
        'official_module_sha256': module_hash,
        'official_common_pytdx_sha256': common_hash,
        'hikyuu_table_rows': tables,
        'sample_identities': len(samples),
        'by_dataset': by_dataset,
        'source_errors': errors,
        'details': details,
        'limitations': ('Boundaries are observed on three representative indices and '
                        'three active equities using their positive-volume TDX DAY '
                        'calendars; endpoint retention can change.'),
    }
    out = BASE / 'tdx_intraday_detail_depth'
    out.mkdir(parents=True, exist_ok=True)
    path = Path(tempfile.mkdtemp(prefix='run_', dir=out)) / 'report.json'
    report['report_path'] = str(path)
    durable_json(path, report)
    for name in ('TIMELINE', 'TRANSACTION'):
        print(json.dumps(console_line(name, by_dataset[name]),
                         ensure_ascii=False), flush=True)
    print(json.dumps({key: report[key] for key in (
        'status', 'production_writes', 'hikyuu_table_rows',
        'sample_identities', 'source_errors', 'report_path')},
        ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
