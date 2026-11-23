"""Shared contracts for the Hikyuu daily incremental pipeline.

The historical importers stay pinned to their accepted date window.  This
module provides the separate, registry-driven daily path used after that
window.  Enabled periods use Hikyuu's official TDX collection chain for both
equities and indices.  The older QMT helpers remain only so legacy receipts can
still be audited; the active planner never calls them.  Disabled periods either
pin a direct official TDX category for later enablement or explicitly declare
that no approved direct source exists.  Local K-line aggregation is forbidden.
"""
from collections import Counter
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import re
import struct
import subprocess
import urllib.parse
import urllib.request
from zoneinfo import ZoneInfo

from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from hikyuu_clickhouse_auth import READER
from probe_index_kline_feasibility import HOST, MARKETS, MODULE_SHA256, PORT
from test_qmt_isolated import BASE, PYTHON, compare_client


REGISTRY_PATH = Path(__file__).with_name('hikyuu_daily_periods.json')
CONTROL = BASE / 'daily_incremental'
BOUNDARY = dt.date(2026, 10, 9)
MARKET_ORDER = ('BJ', 'SH', 'SZ')
FIELDS = ('market', 'code', 'date', 'open', 'high', 'low', 'close',
          'amount', 'volume')
EQUITY_TYPES = (1, 8, 9, 11)
INDEX_IDENTITY_SHA256 = (
    'f395d60612ad8f84178a398d659a8aa56d15372b6e8e9b259756aafe78fcfdb8')
INDEX_COUNTS = {'BJ': 1, 'SH': 209, 'SZ': 365}
CLIENT_USER = 'xuanling'
TDX_SENTINELS = (('BJ', '899050'), ('SH', '000001'), ('SZ', '399001'))
LONG_PERIODS = frozenset(('WEEK', 'MONTH', 'QUARTER', 'YEAR'))
DIRECT_PERIODS = (
    'DAY', '1MIN', '5MIN', 'WEEK', 'MONTH', 'QUARTER', 'YEAR',
    '15MIN', '30MIN', '60MIN')
DIRECT_TABLES = frozenset((
    'day_k', 'min_k', 'min5_k', 'week_k', 'month_k', 'quarter_k',
    'year_k', 'min15_k', 'min30_k', 'min60_k'))

CLIENT_WORKER = r'''
import json, sys
from pathlib import Path
payload=json.load(sys.stdin)
import hikyuu as hku
def param(values):
    p=hku.Parameter()
    for k,v in values.items(): p[k]=v
    return p
if not hku.is_valid_license(): raise RuntimeError('Current user license invalid')
sm=hku.StockManager.instance()
sm.set_plugin_path(str(Path(hku.__file__).parent/'plugin'))
conn=param(dict(type='clickhouse',host=payload.get('host','127.0.0.1'),port=str(payload['port']),usr=payload.get('user','probe'),pwd=payload['password']))
preload=param({k:False for k in 'day week month quarter halfyear year min min5 min15 min30 min60 hour2 timeline trans'.split()})
settings=param(dict(tmpdir=payload['out'],datadir=payload['out'],load_history_finance=False,load_stock_weight=False,lazy_preload=False,use_shm_server=False))
symbols=sorted({(x['market'],x['code']) for x in payload['cases']})
sm.init(conn,conn,conn,preload,settings,hku.StrategyContext([m.lower()+c for m,c in symbols]))
ktypes={'day_k':hku.Query.DAY,'week_k':hku.Query.WEEK,'month_k':hku.Query.MONTH,'quarter_k':hku.Query.QUARTER,'year_k':hku.Query.YEAR,'min_k':hku.Query.MIN,'min5_k':hku.Query.MIN5,'min15_k':hku.Query.MIN15,'min30_k':hku.Query.MIN30,'min60_k':hku.Query.MIN60}
rows=[]
for case in payload['cases']:
    stock=sm.get_stock(case['market'].lower()+case['code'])
    if stock.code != case['code']: raise RuntimeError('Missing sample stock')
    q=hku.Query(hku.Datetime(case['start']),hku.Datetime(case['end']),ktypes[case['table']],hku.Query.NO_RECOVER)
    values=list(stock.get_kdata(q))
    if len(values)!=1: raise RuntimeError('Expected one client sample: '+case['table']+' '+case['market']+case['code'])
    r=values[0]
    rows.append(dict(table=case['table'],market=case['market'],code=case['code'],datetime=str(r.datetime),open=r.open,high=r.high,low=r.low,close=r.close,amount=r.amount,volume=r.volume))
Path(payload['out'],'client-rows.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2))
print('CLIENT_READ_ROWS',len(rows),flush=True)
'''


def sha256_bytes(value):
    return hashlib.sha256(value).hexdigest()


def sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def strict_day(value):
    if not isinstance(value, str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', value):
        raise ValueError('Expected YYYY-MM-DD date')
    day = dt.date.fromisoformat(value)
    if day <= BOUNDARY:
        raise ValueError('Daily incremental date does not follow the accepted history')
    return day


def load_registry(path=REGISTRY_PATH):
    value = json.loads(Path(path).read_text(encoding='utf-8'))
    if (value.get('schema_version') != 2
            or value.get('local_kline_aggregation_allowed') is not False
            or not isinstance(value.get('periods'), list)):
        raise ValueError('Invalid daily-period registry')
    names = [item.get('name') for item in value['periods']]
    targets = [item.get('target_table') for item in value['periods']]
    if len(names) != len(set(names)) or len(targets) != len(set(targets)):
        raise ValueError('Duplicate period or target table in registry')
    enabled = [item for item in value['periods'] if item.get('enabled') is True]
    if tuple(item['name'] for item in enabled) != DIRECT_PERIODS:
        raise ValueError('Reviewed direct-period enablement changed')
    direct_categories = {
        'day_k': 9, 'week_k': 5, 'month_k': 6, 'quarter_k': 10,
        'year_k': 11, 'min_k': 8, 'min5_k': 0, 'min15_k': 1,
        'min30_k': 2, 'min60_k': 3,
    }
    unavailable = {'halfyear_k', 'hour2_k'}
    for item in value['periods']:
        handler = item.get('handler')
        target = item.get('target_table', '')
        if str(handler).startswith('DERIVED_FROM_'):
            raise ValueError('Local K-line aggregation is forbidden')
        if handler == 'HIKYUU_OFFICIAL_TDX':
            if ('qmt_table' in item or target not in direct_categories
                    or item.get('tdx_category') != direct_categories.get(target)
                    or item.get('client_ktype') != target):
                raise ValueError('Unsafe direct-period registry entry')
        elif (handler != 'NO_APPROVED_DIRECT_SOURCE'
                or item.get('enabled') is not False
                or target not in unavailable
                or 'tdx_category' in item):
            raise ValueError('Period lacks an approved direct-source contract')
    for item in enabled:
        if (item.get('handler') != 'HIKYUU_OFFICIAL_TDX'
                or item.get('target_table') not in DIRECT_TABLES):
            raise ValueError('Unsafe enabled-period registry entry')
    return value


def enabled_periods(registry):
    return [item for item in registry['periods'] if item['enabled']]


def connect_tdx():
    from pytdx.hq import TdxHq_API
    api = TdxHq_API()
    if not api.connect(HOST, PORT, time_out=10):
        raise ConnectionError('Official TDX endpoint unavailable')
    return api


def stamp_day(stamp):
    value = str(stamp // 10000)
    return value[:4] + '-' + value[4:6] + '-' + value[6:]


def tdx_daily_dates(api, through=None):
    """Return completed dates jointly visible on three official TDX sentinels."""
    maximum = (strict_day(through) if through else
               dt.datetime.now(ZoneInfo('Asia/Shanghai')).date())
    observed = {}
    for market, code in TDX_SENTINELS:
        stamps = set()
        for page in range(32):
            bars = api.get_index_bars(9, MARKETS[market], code, page * 800, 800)
            if not isinstance(bars, list) or not bars:
                raise ConnectionError('TDX daily sentinel unavailable: ' + market + code)
            page_stamps = [bar_stamp('DAY', bar) for bar in bars]
            if (page_stamps != sorted(set(page_stamps))
                    or stamps.intersection(page_stamps)):
                raise ValueError('TDX daily sentinel is unordered or duplicate: '
                                 + market + code)
            stamps.update(page_stamps)
            if (dt.date.fromisoformat(stamp_day(page_stamps[0])) <= BOUNDARY
                    or len(bars) < 800):
                break
        else:
            raise ValueError('TDX daily calendar exceeded its bounded history scan')
        observed[market] = {
            stamp_day(stamp) for stamp in stamps
            if BOUNDARY < dt.date.fromisoformat(stamp_day(stamp)) <= maximum
        }
    return sorted(set.intersection(*observed.values()))


def selected_closed_period(period_name, day, through):
    """Return whether a native long-period bar can no longer change."""
    if period_name not in LONG_PERIODS:
        return True
    if period_name == 'WEEK':
        week = day - dt.timedelta(days=day.weekday())
        current = through - dt.timedelta(days=through.weekday())
        return week < current or (through.weekday() == 4 and day == through)
    if period_name == 'MONTH':
        return (day.year, day.month) < (through.year, through.month)
    if period_name == 'QUARTER':
        return (day.year, (day.month - 1) // 3) < (
            through.year, (through.month - 1) // 3)
    if period_name == 'YEAR':
        return day.year < through.year
    raise ValueError('Unsupported long period: ' + period_name)


def tdx_closed_period_dates(api, period, through):
    """Validate closed history, then select new native dates in the daily window."""
    through_day = strict_day(through)
    observed = {}
    for market, code in TDX_SENTINELS:
        bars = api.get_index_bars(
            period['tdx_category'], MARKETS[market], code, 0, 800)
        if not isinstance(bars, list) or not bars:
            raise ConnectionError(
                'TDX long-period sentinel unavailable: ' + market + code)
        stamps = [bar_stamp(period['name'], bar) for bar in bars]
        if stamps != sorted(set(stamps)):
            raise ValueError('TDX long-period sentinel is unordered or duplicate')
        observed[market] = {
            stamp_day(stamp) for stamp in stamps
            if dt.date.fromisoformat(stamp_day(stamp)) <= through_day
            and selected_closed_period(
                period['name'], dt.date.fromisoformat(stamp_day(stamp)),
                through_day)
        }
        if not observed[market]:
            raise ValueError('TDX long-period sentinel has no closed bar: '
                             + period['name'] + ' ' + market + code)
    common = sorted(set.intersection(*observed.values()))
    if not common or len({max(values) for values in observed.values()}) != 1:
        raise ValueError('TDX long-period sentinel boundaries differ: ' + period['name'])
    # An unchanged month/quarter/year is a valid no-op.  Filtering before the
    # source check incorrectly treated its already-backfilled history as absent.
    candidates = [day for day in common if dt.date.fromisoformat(day) > BOUNDARY]
    # Published coverage is filtered by the planner. A fixed lookback here can
    # silently lose closed weeks during a longer outage.
    return candidates


def tdx_dates_ready(api, dates, periods):
    """Cheap post-close gate for every enabled direct TDX period."""
    if not dates:
        return False
    accepted = set(dates)
    earliest = int(dates[0].replace('-', '')) * 10000
    for period in periods:
        if period['name'] in LONG_PERIODS:
            tdx_closed_period_dates(api, period, dates[-1])
            continue
        expected_by_day = {
            day: expected_index_stamps(period['name'], day) for day in dates}
        max_pages = 1 if period['name'] == 'DAY' else 32
        for market, code in TDX_SENTINELS:
            stamps = set()
            reached = False
            for page in range(max_pages):
                bars = api.get_index_bars(
                    period['tdx_category'], MARKETS[market], code,
                    page * 800, 800)
                if not isinstance(bars, list) or not bars:
                    break
                page_stamps = [bar_stamp(period['name'], bar) for bar in bars]
                if page_stamps != sorted(set(page_stamps)):
                    raise ValueError('TDX readiness page is unordered or duplicate')
                stamps.update(stamp for stamp in page_stamps
                              if stamp_day(stamp) in accepted)
                if page_stamps[0] <= earliest or len(bars) < 800:
                    reached = True
                    break
            if not reached:
                return False
            for day, expected in expected_by_day.items():
                if {stamp for stamp in stamps if stamp_day(stamp) == day} != expected:
                    return False
    return True


def published_predicate():
    return ("run_id IN (SELECT run_id FROM qmt_history_dev.qmt_ingest_runs "
            "GROUP BY run_id HAVING argMax(state,tuple(state_version,recorded_at))="
            "'PUBLISHED')")


def qmt_relation(period, day):
    strict_day(day)
    return ("qmt_history_dev." + period['qmt_table']
            + " WHERE trade_date=toDate('" + day + "') AND adjustment='none' AND "
            + published_predicate())


def qmt_converted(relation):
    fields = ','.join(
        'toUInt32(floor(' + name + '*1000+0.5)) AS ' + name
        for name in ('open', 'high', 'low', 'close'))
    return ("SELECT exchange AS market,substring(symbol,1,6) AS code,"
            "bar_time AS date," + fields
            + ",toUInt64(trunc(amount)) AS amount,"
            "toUInt64(volume*1000) AS volume FROM " + relation)


def target_relation(period, day, stock_type):
    start = strict_day(day)
    end = start + dt.timedelta(days=1)
    if stock_type == 'equity':
        predicate = 's.type IN (' + ','.join(map(str, EQUITY_TYPES)) + ')'
    elif stock_type == 'index':
        predicate = 's.type=2'
    else:
        raise ValueError('Unsafe target identity class')
    return ("SELECT toString(k.market) AS market,toString(k.code) AS code,k.date,"
            "k.open,k.high,k.low,k.close,k.amount,k.volume FROM hku_data."
            + period['target_table'] + " AS k INNER JOIN hku_base.stock AS s "
            "ON k.market=s.market AND k.code=s.code WHERE " + predicate
            + " AND k.date>=toDateTime('" + start.isoformat() + " 00:00:00')"
            " AND k.date<toDateTime('" + end.isoformat() + " 00:00:00')")


def signature_query(relation):
    normalized = ("SELECT toString(market) AS market,toString(code) AS code,date,"
                  "open,high,low,close,amount,volume FROM (" + relation + ")")
    return ("SELECT market,count() AS rows,"
            "uniqExact(tuple(code,date)) AS unique_keys,"
            "toString(sum(toUInt128(cityHash64(tuple(market,code,date,open,high,low,close,amount,volume))))) AS city_sum,"
            "toString(sum(toUInt128(sipHash64(tuple(market,code,date,open,high,low,close,amount,volume))))) AS sip_sum,"
            "toString(min(date)) AS first,toString(max(date)) AS last FROM ("
            + normalized + ") GROUP BY market ORDER BY market")


def normalize_signature(rows):
    result = []
    for row in rows:
        item = dict(row)
        item['market'] = str(item['market'])
        item['rows'] = int(item['rows'])
        item['unique_keys'] = int(item['unique_keys'])
        if item['rows'] != item['unique_keys']:
            raise ValueError('Duplicate K-line identity in signature')
        for name in ('city_sum', 'sip_sum', 'first', 'last'):
            item[name] = str(item[name])
        result.append(item)
    return sorted(result, key=lambda row: row['market'])


def outside_equity_scope(db, period, day, limit=3):
    if type(limit) is not int or not 1 <= limit <= 10:
        raise ValueError('Outside-scope example limit must be 1..10')
    relation = qmt_relation(period, day)
    rows = db.rows(
        "SELECT toString(q.market) AS market,toString(q.code) AS code,"
        "if(empty(ifNull(toString(s.code),'')),'MISSING_METADATA',"
        "concat('TYPE_',ifNull(toString(s.type),''))) AS classification,"
        "ifNull(toString(s.name),'') AS name,count() OVER () AS total "
        "FROM (SELECT DISTINCT exchange AS market,substring(symbol,1,6) AS code FROM "
        + relation
        + ") AS q LEFT JOIN hku_base.stock AS s ON q.market=s.market AND q.code=s.code "
        "WHERE empty(ifNull(toString(s.code),'')) OR s.type NOT IN ("
        + ','.join(map(str, EQUITY_TYPES)) + ") ORDER BY q.market,q.code LIMIT "
        + str(limit))
    examples = []
    total = 0
    for row in rows:
        total = int(row['total'])
        examples.append({name: str(row[name])
                         for name in ('market', 'code', 'classification', 'name')})
    return dict(total=total, examples=examples)


def source_checks(db, period, day):
    relation = qmt_relation(period, day)
    row = db.rows(
        "SELECT count() AS rows,uniqExact(tuple(symbol,bar_time)) AS unique_keys,"
        "countIf(quality_status!='valid') AS bad_quality,"
        "countIf(exchange NOT IN ('SH','SZ','BJ') OR "
        "NOT match(symbol,'^[0-9]{6}[.](SH|SZ|BJ)$') OR right(symbol,2)!=exchange) AS bad_symbol,"
        "countIf(toDate(bar_time)!=trade_date OR qmt_time_ms!=toUnixTimestamp(bar_time)*1000) AS bad_clock,"
        "countIf(low<=0 OR low>open OR open>high OR low>close OR close>high "
        "OR amount<0 OR volume<0 OR volume!=trunc(volume)) AS bad_numeric,"
        "countIf(greatest(open,high,low,close)*1000>=4294967295 "
        "OR amount>=18446744073709551615 OR volume*1000>=18446744073709551615) AS overflow "
        "FROM " + relation)[0]
    result = {name: int(value) for name, value in row.items()}
    if (result['rows'] <= 0 or result['rows'] != result['unique_keys']
            or any(result[name] for name in
                   ('bad_quality', 'bad_symbol', 'bad_clock', 'bad_numeric', 'overflow'))):
        raise ValueError(period['name'] + ' QMT source failed checks on ' + day
                         + ': ' + json.dumps(result, sort_keys=True))
    outside = outside_equity_scope(db, period, day)
    if outside['total']:
        raise ValueError(str(outside['total'])
                         + ' QMT identities are outside reviewed equity scope: '
                         + json.dumps(outside['examples'], ensure_ascii=False,
                                      sort_keys=True))
    result['outside_equity_scope'] = 0
    return result


def accepted_daily_dates(db, through=None):
    maximum = (strict_day(through) if through else
               dt.datetime.now(ZoneInfo('Asia/Shanghai')).date())
    rows = db.rows(
        "SELECT toString(target_date) AS day,count() AS published_runs FROM ("
        "SELECT run_id,argMax(state,tuple(state_version,recorded_at)) AS state,"
        "argMax(task_kind,tuple(state_version,recorded_at)) AS task_kind,"
        "argMax(target_date,tuple(state_version,recorded_at)) AS target_date "
        "FROM qmt_history_dev.qmt_ingest_runs GROUP BY run_id) "
        "WHERE state='PUBLISHED' AND task_kind='DAILY' "
        "AND target_date>toDate('" + BOUNDARY.isoformat() + "') "
        "AND target_date<=toDate('" + maximum.isoformat() + "') "
        "GROUP BY target_date ORDER BY target_date")
    result = []
    for row in rows:
        strict_day(row['day'])
        if int(row['published_runs']) != 1:
            raise ValueError('Expected one published QMT DAILY run for ' + row['day'])
        result.append(row['day'])
    if result != sorted(set(result)):
        raise ValueError('Accepted QMT daily dates are not unique and ordered')
    return result


def index_identities(db):
    rows = db.rows('SELECT market,code FROM hku_base.stock WHERE type=2 ORDER BY market,code')
    keys = [(str(row['market']), str(row['code'])) for row in rows]
    digest = sha256_bytes(''.join(market + code + '\n' for market, code in keys).encode())
    if (len(keys) != 575 or keys != sorted(set(keys))
            or dict(Counter(market for market, _ in keys)) != INDEX_COUNTS
            or digest != INDEX_IDENTITY_SHA256):
        raise ValueError('Reviewed index identity scope changed')
    return keys


def equity_identities(db):
    rows = db.rows(
        "SELECT market,code,type FROM hku_base.stock WHERE valid=1 AND type IN ("
        + ','.join(map(str, EQUITY_TYPES)) + ") ORDER BY market,code")
    keys = [(str(row['market']), str(row['code']), int(row['type'])) for row in rows]
    identities = [(market, code) for market, code, _ in keys]
    if (not keys or identities != sorted(set(identities))
            or any(market not in MARKET_ORDER or not re.fullmatch(r'\d{6}', code)
                   or stock_type not in EQUITY_TYPES
                   for market, code, stock_type in keys)):
        raise ValueError('Active equity identity scope is invalid')
    return keys


def bar_stamp(period_name, bar):
    try:
        day = 10000 * int(bar['year']) + 100 * int(bar['month']) + int(bar['day'])
        if period_name == 'DAY' or period_name in LONG_PERIODS:
            return day * 10000
        return day * 10000 + 100 * int(bar['hour']) + int(bar['minute'])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError('Malformed official index timestamp') from exc


def encode_index_bar(period_name, market, code, bar, accepted):
    stamp = bar_stamp(period_name, bar)
    day = str(stamp // 10000)
    day = day[:4] + '-' + day[4:6] + '-' + day[6:]
    if day not in accepted:
        return None, None, stamp
    try:
        numbers = [float(bar[name]) for name in
                   ('open', 'high', 'low', 'close', 'amount', 'vol')]
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError('Malformed official index bar: ' + market + code) from exc
    opening, high, low, close, amount, volume = numbers
    import math
    if (not all(math.isfinite(value) for value in numbers)
            or min(opening, high, low, close) <= 0
            or amount < 0 or volume < 0):
        raise ValueError('Invalid official index bar: ' + market + code + ' ' + str(stamp))
    issues = []
    if high < max(opening, low):
        issues.append('high_range')
    if low > min(opening, high):
        issues.append('low_range')
    if close > high:
        issues.append('close_above_high')
    if close < low:
        issues.append('close_below_low')
    exception = (dict(market=market, code=code, datetime=stamp,
                      direction=issues[0], issues=issues)
                 if issues else None)
    encoded = [int(value * 1000) for value in numbers[:4]]
    if any(value < 0 or value > 2**32 - 1 for value in encoded):
        raise ValueError('Official index price exceeds UInt32')
    amount_value, volume_value = int(amount), int(volume * 1000)
    if max(amount_value, volume_value) > 2**64 - 1:
        raise ValueError('Official index turnover exceeds UInt64')
    value = dict(zip(FIELDS, (market, code, epoch_from_stamp(stamp), *encoded,
                              amount_value, volume_value)))
    return value, exception, stamp


def epoch_from_stamp(stamp):
    text = str(stamp)
    moment = dt.datetime.strptime(text, '%Y%m%d%H%M').replace(
        tzinfo=ZoneInfo('Asia/Shanghai'))
    return int(moment.timestamp())


def encode_rowbinary(row, period_name):
    values = tuple(int(row[name]) for name in
                   ('date', 'open', 'high', 'low', 'close', 'amount', 'volume'))
    market = row['market'].encode('ascii')
    code = row['code'].encode('ascii')
    if len(market) != 2 or len(code) != 6:
        raise ValueError('Invalid RowBinary K-line identity')
    if period_name == 'DAY':
        return struct.pack('<2s6sIIIIIQQ', market, code, *values)
    return struct.pack('<B2sB6sIIIIIQQ', 2, market, 6, code, *values)


def expected_index_stamps(period_name, day):
    compact = int(day.replace('-', ''))
    if period_name == 'DAY' or period_name in LONG_PERIODS:
        return {compact * 10000}
    steps = {'1MIN': 1, '5MIN': 5, '15MIN': 15, '30MIN': 30, '60MIN': 60}
    if period_name not in steps:
        raise ValueError('Unsupported direct TDX period: ' + period_name)
    step = steps[period_name]
    starts = {
        '1MIN': ((9, 31), (13, 1)),
        '5MIN': ((9, 35), (13, 5)),
        '15MIN': ((9, 45), (13, 15)),
        '30MIN': ((10, 0), (13, 30)),
        '60MIN': ((10, 30), (14, 0)),
    }
    morning, afternoon = starts[period_name]
    morning_start = dt.datetime.combine(
        dt.date.fromisoformat(day), dt.time(*morning))
    afternoon_start = dt.datetime.combine(
        dt.date.fromisoformat(day), dt.time(*afternoon))
    values = []
    for start in (morning_start, afternoon_start):
        for index in range(120 // step):
            value = start + dt.timedelta(minutes=index * step)
            values.append(int(value.strftime('%Y%m%d%H%M')))
    return set(values)


def capture_index_period(api, period, dates, keys, output):
    accepted = set(dates)
    earliest = int(dates[0].replace('-', '')) * 10000
    page_size = 800
    max_pages = 1 if period['name'] == 'DAY' else 32
    rows_by_day = {day: [] for day in dates}
    receipts, exceptions = [], []
    requests = 0
    for market, code in keys:
        observed = {}
        response = 'SOURCE_EMPTY'
        reached = False
        identity_rows = 0
        identity_stamps = set()
        counts_by_day = Counter()
        active_days = set()
        for page in range(max_pages):
            bars = api.get_index_bars(period['tdx_category'], MARKETS[market], code,
                                      page * page_size, page_size)
            requests += 1
            if bars is None:
                sentinel = api.get_index_bars(period['tdx_category'],
                                              MARKETS['SH'], '000001', 0, 1)
                requests += 1
                if not sentinel:
                    raise ConnectionError('TDX sentinel failed after empty response')
                break
            if not isinstance(bars, list):
                raise ValueError('Unexpected TDX index response')
            if not bars:
                break
            response = 'BARS'
            stamps = [bar_stamp(period['name'], bar) for bar in bars]
            if stamps != sorted(set(stamps)):
                raise ValueError('Official index page is unordered or duplicate')
            for bar in bars:
                row, exception, stamp = encode_index_bar(
                    period['name'], market, code, bar, accepted)
                if stamp in observed:
                    raise ValueError('Official index pagination duplicated a timestamp')
                observed[stamp] = True
                if row is not None:
                    day = dt.datetime.fromtimestamp(
                        row['date'], ZoneInfo('Asia/Shanghai')).date().isoformat()
                    rows_by_day[day].append(row)
                    identity_rows += 1
                    identity_stamps.add(stamp)
                    counts_by_day[day] += 1
                    if row['amount'] > 0 or row['volume'] > 0:
                        active_days.add(day)
                    if exception:
                        exceptions.append(exception)
            if stamps[0] <= earliest or len(bars) < page_size:
                reached = True
                break
        if response == 'BARS' and not reached:
            raise ValueError('TDX pagination did not reach requested date: '
                             + period['name'] + ' ' + market + code)
        for day in dates:
            actual = {stamp for stamp in identity_stamps
                      if stamp_day(stamp) == day}
            expected = expected_index_stamps(period['name'], day)
            if actual and actual != expected:
                raise ValueError('Official index daily coverage is partial: '
                                 + period['name'] + ' ' + market + code + ' '
                                 + day + ' rows=' + str(len(actual))
                                 + ' expected=' + str(len(expected)))
        receipts.append(dict(market=market, code=code, response=response,
                             rows=identity_rows,
                             rows_by_day={day: counts_by_day[day] for day in dates},
                             active_days=sorted(active_days)))
    files = []
    for day, rows in rows_by_day.items():
        rows.sort(key=lambda row: (row['market'], row['code'], row['date']))
        keys_seen = [(row['market'], row['code'], row['date']) for row in rows]
        if len(keys_seen) != len(set(keys_seen)):
            raise ValueError('Duplicate official index candidate key')
        payload = b''.join(encode_rowbinary(row, period['name']) for row in rows)
        path = output / ('index-' + period['name'].lower() + '-' + day + '.rowbinary')
        path.write_bytes(payload)
        files.append(dict(day=day, file=path.name, rows=len(rows), bytes=len(payload),
                          sha256=sha256_bytes(payload),
                          rows_by_market=dict(sorted(Counter(
                              row['market'] for row in rows).items()))))
    return dict(source_requests=requests,
                source_statuses=dict(sorted(Counter(
                    row['response'] for row in receipts).items())),
                files=files, exception_rows=len(exceptions),
                exception_examples=exceptions[:3], _exceptions=exceptions,
                receipts=receipts)


def equity_session_clock_variant(period_name, market, code, day, stamps):
    """Recognize the observed TDX noon shape without changing provider bars."""
    expected = expected_index_stamps(period_name, day)
    if stamps == expected:
        return None
    if period_name in ('1MIN', '5MIN', '15MIN', '30MIN', '60MIN'):
        prefix = day.replace('-', '')
        opening = {int(prefix + '0930')} if period_name == '1MIN' else set()
        if stamps == expected | opening:
            return None
        # Observed on SH600293, 2026-10-19, in all five native minute periods.
        # Every other expected bar time must still be present.
        # This is retained source evidence, not a claim that 13:00 equals 11:30.
        noon = expected - {int(prefix + '1130')} | {int(prefix + '1300')}
        if stamps == noon or stamps == noon | opening:
            return dict(period=period_name, identity=market + code, day=day,
                        policy='TDX_' + period_name + '_1130_ABSENT_1300_PRESENT',
                        rows=len(stamps),
                        missing_clocks=[str(value)[-4:]
                                        for value in sorted(expected - stamps)],
                        extra_clocks=[str(value)[-4:]
                                      for value in sorted(stamps - expected)])
    missing = ','.join(str(value)[-4:] for value in sorted(expected - stamps)[:5])
    extra = ','.join(str(value)[-4:] for value in sorted(stamps - expected)[:5])
    raise ValueError('Official equity session is partial: '
                     + period_name + ' ' + market + code + ' '
                     + day + ' rows=' + str(len(stamps))
                     + ' missing=' + (missing or 'none')
                     + ' extra=' + (extra or 'none'))


def capture_equity_identity(api, period, dates, market, code):
    """Fetch and validate one equity without sharing a TDX connection."""
    accepted = set(dates)
    earliest = int(dates[0].replace('-', '')) * 10000
    max_pages = 1 if period['name'] == 'DAY' else 32
    rows_by_day = {day: [] for day in dates}
    requests = 0
    observed = set()
    accepted_stamps = {day: set() for day in dates}
    response = 'SOURCE_EMPTY'
    reached = False
    exceptions = []
    for page in range(max_pages):
        bars = api.get_security_bars(
            period['tdx_category'], MARKETS[market], code,
            page * 800, 800)
        requests += 1
        if bars is None:
            sentinel = api.get_index_bars(9, MARKETS['SH'], '000001', 0, 1)
            requests += 1
            if not sentinel:
                raise ConnectionError('TDX sentinel failed after empty response')
            break
        if not isinstance(bars, list):
            raise ValueError('Unexpected TDX equity response')
        if not bars:
            break
        response = 'BARS'
        stamps = [bar_stamp(period['name'], bar) for bar in bars]
        if stamps != sorted(set(stamps)):
            raise ValueError('Official equity page is unordered or duplicate')
        for bar in bars:
            row, exception, stamp = encode_index_bar(
                period['name'], market, code, bar, accepted)
            if stamp in observed:
                raise ValueError('Official equity pagination duplicated a timestamp')
            observed.add(stamp)
            if row is not None:
                day = stamp_day(stamp)
                if exception:
                    exceptions.append(exception)
                rows_by_day[day].append(row)
                accepted_stamps[day].add(stamp)
        if stamps[0] <= earliest or len(bars) < 800:
            reached = True
            break
    if response == 'BARS' and not reached:
        raise ValueError('TDX pagination did not reach requested date: '
                         + period['name'] + ' ' + market + code)
    identity_rows = 0
    clock_variants = []
    for day, stamps in accepted_stamps.items():
        if not stamps:
            continue
        variant = equity_session_clock_variant(
            period['name'], market, code, day, stamps)
        if variant:
            clock_variants.append(variant)
        identity_rows += len(stamps)
    return dict(rows_by_day=rows_by_day, requests=requests,
                exceptions=exceptions, session_clock_variants=clock_variants,
                receipt=dict(market=market, code=code, response=response,
                             rows=identity_rows,
                             rows_by_day={day: len(rows) for day, rows in rows_by_day.items()},
                             active_days=[day for day, rows in rows_by_day.items()
                                          if any(row['amount'] > 0 or row['volume'] > 0
                                                 for row in rows)]))


def capture_equity_period(api, period, dates, keys, output, *, workers=1,
                          connector=connect_tdx):
    """Pin active-equity bars using isolated TDX sessions per worker."""
    if type(workers) is not int or not 1 <= workers <= 16:
        raise ValueError('TDX equity worker count must be 1..16')
    rows_by_day = {day: [] for day in dates}
    receipts = []
    exceptions = []
    clock_variants = []
    requests = 0

    if workers == 1:
        results = [capture_equity_identity(
            api, period, dates, market, code) for market, code, _ in keys]
    else:
        from concurrent.futures import ThreadPoolExecutor
        import threading

        local = threading.local()
        sessions = []
        session_lock = threading.Lock()

        def fetch(key):
            if not hasattr(local, 'api'):
                local.api = connector()
                with session_lock:
                    sessions.append(local.api)
            return capture_equity_identity(
                local.api, period, dates, key[0], key[1])

        try:
            with ThreadPoolExecutor(
                    max_workers=workers,
                    thread_name_prefix='hikyuu-tdx-equity') as pool:
                results = list(pool.map(fetch, keys))
        finally:
            for session in sessions:
                session.disconnect()

    for result in results:
        requests += result['requests']
        receipts.append(result['receipt'])
        exceptions.extend(result['exceptions'])
        clock_variants.extend(result['session_clock_variants'])
        for day, rows in result['rows_by_day'].items():
            rows_by_day[day].extend(rows)
    files = []
    for day, rows in rows_by_day.items():
        rows.sort(key=lambda row: (row['market'], row['code'], row['date']))
        keys_seen = [(row['market'], row['code'], row['date']) for row in rows]
        if len(keys_seen) != len(set(keys_seen)):
            raise ValueError('Duplicate official equity candidate key')
        payload = b''.join(encode_rowbinary(row, period['name']) for row in rows)
        path = output / ('equity-' + period['name'].lower() + '-' + day
                         + '.rowbinary')
        path.write_bytes(payload)
        files.append(dict(day=day, file=path.name, rows=len(rows), bytes=len(payload),
                          sha256=sha256_bytes(payload),
                          rows_by_market=dict(sorted(Counter(
                              row['market'] for row in rows).items()))))
    return dict(source_requests=requests,
                source_statuses=dict(sorted(Counter(
                    row['response'] for row in receipts).items())),
                source_workers=workers, files=files,
                session_clock_variants=clock_variants,
                exception_rows=len(exceptions),
                exception_examples=exceptions[:3], _exceptions=exceptions,
                receipts=receipts)


def rowbinary_query(db, sql, max_rows=3000000000):
    settings = dict(readonly=1, max_threads=4, max_execution_time=1800,
                    max_memory_usage=8589934592, max_rows_to_read=max_rows,
                    max_result_rows=0, max_result_bytes=0, wait_end_of_query=1)
    url = db.auth['url'].rstrip('/') + '/?' + urllib.parse.urlencode(settings)
    request = urllib.request.Request(
        url, data=(sql + ' FORMAT RowBinary').encode(), method='POST',
        headers={'X-ClickHouse-User': db.auth['usr'],
                 'X-ClickHouse-Key': db.auth['pwd']})
    digest, size = hashlib.sha256(), 0
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(
            request, timeout=1900) as response:
        for chunk in iter(lambda: response.read(1024 * 1024), b''):
            digest.update(chunk)
            size += len(chunk)
    return dict(bytes=size, sha256=digest.hexdigest())


def rowbinary_target_state(db, period, day, expected, identity_class, *, accepted_audit=False):
    start = strict_day(day)
    end = start + dt.timedelta(days=1)
    if identity_class == 'index':
        predicate = 's.type=2'
    elif identity_class == 'equity':
        predicate = 's.type IN (' + ','.join(map(str, EQUITY_TYPES)) + ')'
    else:
        raise ValueError('Unsafe target identity class')
    query = ("SELECT k." + ",k.".join(FIELDS)
             + " FROM hku_data." + period['target_table']
             + " AS k INNER JOIN hku_base.stock AS s ON k.market=s.market "
             "AND k.code=s.code WHERE " + predicate + " AND k.date>=toDateTime('"
             + start.isoformat() + " 00:00:00') AND k.date<toDateTime('"
             + end.isoformat() + " 00:00:00') ORDER BY k.market,k.code,k.date")
    if accepted_audit:
        from hikyuu_extended_history import baseline_query
        actual = baseline_query(db,query,period['name'],original=rowbinary_query)
    else:
        actual = rowbinary_query(db, query)
    if actual['bytes'] == 0 and expected['bytes'] != 0:
        state = 'EMPTY'
    elif actual == {name: expected[name] for name in ('bytes', 'sha256')}:
        state = 'EXACT'
    else:
        state = 'CONFLICT'
    return dict(state=state, **actual)


def index_target_state(db, period, day, expected, *, accepted_audit=False):
    return rowbinary_target_state(db, period, day, expected, 'index',accepted_audit=accepted_audit)


def equity_target_state(db, period, day, expected, *, accepted_audit=False):
    return rowbinary_target_state(db, period, day, expected, 'equity',accepted_audit=accepted_audit)


def stock_target_state(db, period, day, expected_signature):
    actual = normalize_signature(db.rows(signature_query(
        target_relation(period, day, 'equity'))))
    if actual == expected_signature:
        state = 'EXACT'
    elif not actual:
        state = 'EMPTY'
    else:
        state = 'CONFLICT'
    return dict(state=state, signature=actual)


def schema_snapshot(db, periods):
    tables = ','.join("'" + item['target_table'] + "'" for item in periods)
    rows = db.rows(
        "SELECT database,name,uuid,engine,create_table_query FROM system.tables "
        "WHERE database='hku_data' AND name IN (" + tables + ") ORDER BY name")
    columns = db.rows(
        "SELECT database,table,name,type,position FROM system.columns "
        "WHERE database='hku_data' AND table IN (" + tables
        + ") ORDER BY table,position")
    if len(rows) != len(periods) or len(columns) != 9 * len(periods):
        raise ValueError('Enabled K-line schema is incomplete')
    expected_names = list(FIELDS)
    for item in periods:
        names = [row['name'] for row in columns if row['table'] == item['target_table']]
        if names != expected_names:
            raise ValueError('K-line columns changed: ' + item['target_table'])
    payload = json.dumps(dict(tables=rows, columns=columns), ensure_ascii=False,
                         sort_keys=True, separators=(',', ':')).encode()
    return dict(tables=rows, columns=columns, sha256=sha256_bytes(payload))


def auth_and_db():
    auth = json.loads(subprocess.check_output(
        ['sudo', '-n', 'python3', '-c', READER], text=True))
    return auth, MinuteDB(auth)


def load_plan(directory):
    directory = Path(directory).resolve()
    plan_path = directory / 'plan.json'
    report_path = directory / 'report.json'
    if not plan_path.is_file() or not report_path.is_file():
        raise ValueError('Daily plan directory is incomplete')
    plan_raw = plan_path.read_bytes()
    report = json.loads(report_path.read_text(encoding='utf-8'))
    plan = json.loads(plan_raw)
    if (report.get('plan_sha256') != sha256_bytes(plan_raw)
            or plan.get('schema_version') not in (1, 2)
            or plan.get('report_directory') != str(directory)):
        raise ValueError('Daily plan receipt mismatch')
    for period in plan['periods']:
        groups = [period['index']]
        if plan['schema_version'] == 2:
            groups.append(period['equity'])
        for item in (item for group in groups for item in group['files']):
            path = directory / item['file']
            if (not path.is_file() or path.stat().st_size != int(item['bytes'])
                    or sha256_file(path) != item['sha256']):
                raise ValueError('Pinned TDX candidate changed: ' + item['file'])
    return plan, report


def send_rowbinary(db, table, path, query_id):
    if table not in DIRECT_TABLES:
        raise ValueError('Unsafe daily target table')
    query = 'INSERT INTO hku_data.' + table + ' (' + ','.join(FIELDS) + ') FORMAT RowBinary'
    settings = dict(query=query, query_id=query_id, async_insert=0,
                    wait_end_of_query=1, max_execution_time=1800,
                    max_memory_usage=8589934592)
    url = db.auth['url'].rstrip('/') + '/?' + urllib.parse.urlencode(settings)
    with Path(path).open('rb') as stream:
        request = urllib.request.Request(
            url, data=stream.read(), method='POST',
            headers={'X-ClickHouse-User': db.auth['usr'],
                     'X-ClickHouse-Key': db.auth['pwd'],
                     'Content-Type': 'application/octet-stream'})
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(
                request, timeout=1900) as response:
            return response.read()


def qmt_insert_sql(period, day):
    relation = qmt_relation(period, day)
    return ('INSERT INTO hku_data.' + period['target_table'] + ' ('
            + ','.join(FIELDS) + ') ' + qmt_converted(relation)
            + ' ORDER BY market,code,date')


def client_sample_cases(db, periods):
    """Select client samples through exact primary-key identity reads."""
    candidates = {}
    rows = db.rows(
        "SELECT toString(market) AS market,toString(code) AS code,"
        "if(type=2,'index','equity') AS identity_class "
        "FROM hku_base.stock WHERE market IN ('BJ','SH','SZ') AND "
        "(type=2 OR type IN (1,8,9,11)) "
        "ORDER BY market,identity_class,code")
    for row in rows:
        market = str(row['market'])
        code = str(row['code'])
        identity_class = str(row['identity_class'])
        if (market not in MARKET_ORDER
                or identity_class not in ('equity', 'index')
                or not re.fullmatch(r'\d{6}', code)):
            raise ValueError('Invalid Hikyuu client sample identity')
        candidates.setdefault((market, identity_class), []).append(code)

    cases = []
    expected = {}
    for period in periods:
        table = period['target_table']
        if table not in DIRECT_TABLES:
            raise ValueError('Unsafe Hikyuu client sample table')
        expected[table] = []
        for market in MARKET_ORDER:
            for identity_class in ('equity', 'index'):
                selected = None
                for code in candidates.get((market, identity_class), []):
                    found = db.rows(
                        "SELECT toString(market) AS market,toString(code) AS code,"
                        "toUnixTimestamp(date) AS date,open,high,low,close,"
                        "amount,volume FROM hku_data." + table
                        + " WHERE market='" + market + "' AND code='" + code
                        + "' ORDER BY date DESC LIMIT 1")
                    if found:
                        selected = found[0]
                        break
                if selected is None:
                    continue
                row = selected
                expected[table].append(row)
                moment = dt.datetime.fromtimestamp(
                    int(row['date']), ZoneInfo('Asia/Shanghai'))
                end = moment + (dt.timedelta(days=1)
                                if period['name'] in LONG_PERIODS
                                else dt.timedelta(minutes=1))
                cases.append(dict(
                    table=table, identity_class=identity_class,
                    market=row['market'], code=row['code'],
                    start=int(moment.strftime('%Y%m%d%H%M')),
                    end=int(end.strftime('%Y%m%d%H%M'))))
        if not expected[table]:
            raise ValueError('Hikyuu client sample SQL scope is empty: ' + table)
    return cases, expected


def client_verify(db, auth, output, periods, day):
    # Query one latest SQL row for each available market/identity class and
    # require the licensed Hikyuu client to return that exact native-period row.
    # Exact identity predicates keep this independent of whole-table size.
    del day
    cases, expected = client_sample_cases(db, periods)
    client_out = output / 'client-live'
    client_out.mkdir(mode=0o700)
    if os.name == 'posix':
        import pwd
        account = pwd.getpwnam(CLIENT_USER)
        if account.pw_uid == 0:
            raise ValueError('Hikyuu client account resolves to root')
        os.chown(client_out, account.pw_uid, account.pw_gid)
    payload = dict(host=db.host, port=9000, user=auth['usr'], password=auth['pwd'],
                   out=str(client_out), cases=cases)
    worker = subprocess.run(
        ['sudo', '-n', '-H', '-u', CLIENT_USER, '--', str(PYTHON), '-c',
         CLIENT_WORKER],
        input=json.dumps(payload), text=True, capture_output=True, timeout=600)
    log = worker.stdout + worker.stderr
    if auth['pwd']:
        log = log.replace(auth['pwd'], '[REDACTED]')
    (output / 'client-live.log').write_text(log, encoding='utf-8')
    if worker.returncode:
        raise ValueError('Hikyuu client sample failed after SQL verification')
    actual = json.loads((client_out / 'client-rows.json').read_text(encoding='utf-8'))
    compare_client(expected, actual)
    return len(actual)


def console(report):
    names = ('status', 'production_writes', 'source_policy', 'accepted_dates',
             'observed_source_dates', 'previously_published_dates',
             'market_last_date_before',
             'completed_steps', 'inserted_steps', 'reused_steps',
             'client_sample_rows', 'market_last_date', 'plan_sha256',
             'report_directory', 'error')
    value = {name: report[name] for name in names if name in report}
    periods = {
        name: item for name, item in report.get('periods', {}).items()
        if any(int(item.get(field, 0)) for field in (
            'stock_rows', 'index_rows', 'equity_exceptions',
            'index_exceptions'))
    }
    if periods:
        value['periods'] = periods
    if 'metadata' in report:
        value['metadata_ready'] = report['metadata'].get('ready')
    print(json.dumps(value, ensure_ascii=False, indent=2), flush=True)
