"""Capture native fund deltas without imposing an equity minute grid."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
import gzip
import hashlib
import json
import threading

from hikyuu_daily_incremental import (
    MARKETS, bar_stamp, connect_tdx, encode_index_bar, encode_rowbinary,
    expected_index_stamps, sha256_file, stamp_day)


def bounds(name, day):
    day = dt.date.fromisoformat(day) if isinstance(day, str) else day
    start, end = day, day + dt.timedelta(days=1)
    if name == 'WEEK':
        start = day - dt.timedelta(days=day.weekday())
        end = start + dt.timedelta(days=5)  # Saturday; Friday closes the trading week.
    elif name in ('MONTH', 'QUARTER', 'YEAR'):
        month = 1 if name == 'YEAR' else ((day.month-1)//3*3+1 if name == 'QUARTER' else day.month)
        start = day.replace(month=month, day=1)
        months = 12 if name == 'YEAR' else 3 if name == 'QUARTER' else 1
        index = start.year*12 + start.month-1 + months
        end = dt.date(index//12, index % 12+1, 1)
    return start, end


def baseline_edge(name):
    start, end = bounds(name, '2026-10-20')
    return start if name in ('WEEK', 'MONTH', 'QUARTER', 'YEAR') else end


def units_for(name, dates, through, published):
    if name not in ('WEEK', 'MONTH', 'QUARTER', 'YEAR'):
        candidates = [bounds(name, day) for day in dates]
    else:
        last = dt.date.fromisoformat(through)
        cursor = baseline_edge(name)
        candidates = []
        while cursor <= last:
            start, end = bounds(name, cursor)
            if end <= last + dt.timedelta(days=1):
                candidates.append((start, end))
            cursor = end if name != 'WEEK' else start + dt.timedelta(days=7)
    return [dict(unit=start.isoformat(), start=start.isoformat(), end=end.isoformat())
            for start, end in candidates if start.isoformat() not in published]


def capture_identity(api, period, units, key, output):
    """Walk to the oldest requested boundary; retain raw replies and native clocks."""
    market, code = key
    earliest = int(min(unit['start'] for unit in units).replace('-', ''))*10000
    rows = {unit['unit']: [] for unit in units}
    accepted = set()
    for unit in units:
        day, end = dt.date.fromisoformat(unit['start']), dt.date.fromisoformat(unit['end'])
        while day < end:
            accepted.add(day.isoformat())
            day += dt.timedelta(days=1)
    raw = output / (market+code+'.jsonl.gz')
    offset, observed, head = 0, set(), None
    issues, clocks, active, requests = [], Counter(), set(), 0
    previous_first = None
    response, boundary = 'SOURCE_EMPTY', None
    with gzip.open(raw, 'wt', encoding='utf-8') as stream:
        for _ in range(80):
            bars = None
            for attempt in range(3):
                bars = api.get_security_bars(period['tdx_category'], MARKETS[market], code, offset, 800)
                requests += 1
                stream.write(json.dumps(dict(offset=offset, attempt=attempt+1, bars=bars),
                                        ensure_ascii=False, allow_nan=False)+'\n')
                if bars is not None:
                    break
            if bars is None:
                sentinel = api.get_index_bars(9, MARKETS['SH'], '000001', 0, 1)
                requests += 1
                if not sentinel:
                    raise ConnectionError('Fund TDX sentinel unavailable after NONE: '+market+code)
                boundary = 'REPEATED_NONE_WITH_LIVE_SENTINEL_NOT_ABSENCE_PROOF'
                break
            if not isinstance(bars, list):
                raise ValueError('Unexpected fund TDX response: '+market+code)
            if not bars:
                boundary = 'EMPTY_LIST'
                break
            stamps = [bar_stamp(period['name'], bar) for bar in bars]
            if (stamps != sorted(set(stamps)) or observed.intersection(stamps)
                    or (previous_first is not None and stamps[-1] >= previous_first)):
                raise ValueError('Fund TDX pagination is unordered or overlapping: '+market+code)
            previous_first = stamps[0]
            for stamp in stamps:
                dt.datetime.strptime(str(stamp), '%Y%m%d%H%M')
            if offset == 0:
                head = bars
            response = 'BARS'
            observed.update(stamps)
            for bar, stamp in zip(bars, stamps):
                day = stamp_day(stamp)
                selected = next((unit for unit in units if unit['start'] <= day < unit['end']), None)
                if selected is None:
                    continue
                value, issue, _ = encode_index_bar(period['name'], market, code, bar, accepted)
                rows[selected['unit']].append(value)
                clocks[day] += 1
                if value['amount'] or value['volume']:
                    active.add(day)
                if issue:
                    issues.append(issue)
            # Fetch another page even after a short page, including all of the first day.
            if stamps[0] < earliest:
                boundary = 'REQUESTED_WINDOW_REACHED'
                break
            offset += len(bars)
            if offset > 64000:
                raise ValueError('Fund TDX bounded offset exhausted: '+market+code)
        else:
            raise ValueError('Fund TDX pagination exceeded its safety bound: '+market+code)
        if head is not None:
            anchor = api.get_security_bars(period['tdx_category'], MARKETS[market], code, 0, 800)
            requests += 1
            stream.write(json.dumps(dict(anchor=True, bars=anchor), ensure_ascii=False, allow_nan=False)+'\n')
            def relevant(values):
                return [bar for bar in values if any(unit['start'] <= stamp_day(
                    bar_stamp(period['name'],bar)) < unit['end'] for unit in units)]
            if not isinstance(anchor,list) or relevant(anchor) != relevant(head):
                raise ValueError('Fund native source changed during capture: '+market+code)
    for values in rows.values():
        values.sort(key=lambda row: row['date'])
    return dict(rows=rows, issues=issues, requests=requests, receipt=dict(
        market=market, code=code, response=response, boundary=boundary,
        raw_file=raw.name, raw_bytes=raw.stat().st_size, raw_sha256=sha256_file(raw),
        day_counts=dict(sorted(clocks.items())),
        active_days=sorted(active)))


def capture_period(period, units, keys, output, connector=connect_tdx, workers=8):
    output.mkdir(parents=True, exist_ok=True)
    local, sessions, lock = threading.local(), [], threading.Lock()

    def fetch(key):
        if not hasattr(local, 'api'):
            local.api = connector()
            with lock:
                sessions.append(local.api)
        return capture_identity(local.api, period, units, key, output)

    rows = {unit['unit']: [] for unit in units}
    receipts, issues, requests = [], [], 0
    try:
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix='hikyuu-tdx-fund') as pool:
            for result in pool.map(fetch, keys):
                receipts.append(result['receipt'])
                issues.extend(result['issues'])
                requests += result['requests']
                for unit, values in result['rows'].items():
                    rows[unit].extend(values)
    finally:
        for api in sessions:
            api.disconnect()
    files = []
    for unit in units:
        values = sorted(rows[unit['unit']], key=lambda row: (row['market'], row['code'], row['date']))
        data = b''.join(encode_rowbinary(row, period['name']) for row in values)
        path = output / (unit['unit']+'.rowbinary')
        path.write_bytes(data)
        files.append(dict(**unit, file=str(path.relative_to(output.parent.parent)), rows=len(values),
                          bytes=len(data), sha256=hashlib.sha256(data).hexdigest(),
                          rows_by_market={market:sum(row['market']==market for row in values)
                                          for market in ('BJ','SH','SZ')}))
    variants = 0
    if period['name'] not in ('DAY','WEEK','MONTH','QUARTER','YEAR'):
        for result in receipts:
            for day, count in result['day_counts'].items():
                if count != len(expected_index_stamps(period['name'], day)):
                    variants += 1
    return dict(files=files, receipts=receipts, issues=issues,
                requests=requests, nonstandard_session_counts=variants)
