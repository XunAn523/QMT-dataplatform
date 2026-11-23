"""Resumable, bounded, read-only inventory of the recent market plan."""
import argparse
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import urllib.parse
import urllib.request

from historical.hikyuu.ingest.daily_scratch_publication import _save
from historical.hikyuu.ingest.recent_market_audit import classify_daily, classify_long, read_chunk
from historical.hikyuu.ingest.recent_market_calendar import decode as decode_calendar
from historical.hikyuu.ingest.recent_market_plan import KIND, LONG_TABLES, canonical, decode as decode_plan
from historical.hikyuu.ingest.recent_market_periods import TABLES, period_bounds


ROOT = Path('/data/projects/test_home/data-platform')
DELIVERY = Path('/data/projects/test_home/deliveries/historical')
PLANS = DELIVERY / 'hikyuu_market_recent_plans'
CALENDARS = DELIVERY / 'hikyuu_market_recent_calendars'
OUTPUT = ROOT / 'artifacts/historical/hikyuu/terminal_acceptance/recent_market_continuity'
ZONE = timezone(timedelta(hours=8))
REPORTED_DAYS = ('2026-10-08', '2026-10-09', '2026-10-12', '2026-10-13', '2026-10-14',
                 '2026-10-15', '2026-10-16', '2026-10-19', '2026-10-20', '2026-10-21',
                 '2026-10-22', '2026-10-23', '2026-10-26', '2026-10-27', '2026-10-28',
                 '2026-10-29', '2026-10-30', '2026-11-02', '2026-11-03', '2026-11-04', '2026-11-05')


class ReadDB:
    def __init__(self, auth):
        self.auth = auth
        self.open = urllib.request.build_opener(urllib.request.ProxyHandler({})).open

    def rows(self, sql, **_):
        if not sql.startswith('SELECT '):
            raise ValueError('Only read-only SELECT is permitted')
        settings = dict(readonly=1, max_threads=2, max_execution_time=60,
                        max_memory_usage=2147483648, max_rows_to_read=50000000,
                        max_result_rows=20000, result_overflow_mode='throw', wait_end_of_query=1)
        url = self.auth['url'].rstrip('/') + '/?' + urllib.parse.urlencode(settings)
        request = urllib.request.Request(url, data=(sql + ' FORMAT JSONEachRow').encode(),
            headers={'X-ClickHouse-User': self.auth['usr'], 'X-ClickHouse-Key': self.auth['pwd']})
        with self.open(request, timeout=90) as response:
            return [json.loads(line) for line in response.read().decode().splitlines()]


def may_start(now, service_state):
    if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
        raise ValueError('A timezone-aware clock is required')
    local = now.astimezone(ZONE)
    if (15, 20) <= (local.hour, local.minute) < (18, 0):
        return False
    if service_state not in ('inactive', 'failed', 'active', 'activating', 'deactivating', 'reloading'):
        raise ValueError('Daily service state unavailable')
    return service_state in ('inactive', 'failed')


def wait_for_daily():
    announced = False
    while True:
        states=[]
        for unit in ('hikyuu-market-daily-auto.service','hikyuu-daily-incremental.service',
                     'hikyuu-reference-compensation.service'):
            result=subprocess.run(['systemctl','show',unit,'-p','ActiveState','--value'],
                                  capture_output=True,text=True,timeout=10)
            if result.returncode: raise ValueError('Daily service state unavailable')
            states.append(result.stdout.strip())
        if all(may_start(datetime.now(ZONE),state) for state in states):
            return
        if not announced:
            print('AUDIT_PAUSED_FOR_DAILY', flush=True)
            announced = True
        time.sleep(15)


def chunks(plan):
    for table in (*TABLES, *LONG_TABLES):
        for market in ('SH', 'SZ', 'BJ'):
            rows = sorted((row for row in plan['securities'] if row['symbol'].endswith('.' + market)),
                          key=lambda row: row['symbol'])
            for index in range(0, len(rows), 64):
                yield table, market, rows[index:index+64]


def gather(db, plan, calendar, table, market, securities):
    codes = [row['symbol'][:6] for row in securities]
    days = [day for day in calendar['markets'][market]['days'] if plan['start'] <= day <= plan['end']]
    if table in LONG_TABLES:
        start = period_bounds(table, plan['start'])[0]
        end = period_bounds(table, plan['end'])[1] + timedelta(days=1)
    else:
        start = date.fromisoformat(plan['start'])
        end = date.fromisoformat(plan['end']) + timedelta(days=1)
    observed = read_chunk(db, table, market, codes, start.isoformat(), end.isoformat())
    result = []
    for row in securities:
        code = row['symbol'][:6]
        def boundary(value):
            if type(value) is not int or not 19000101 <= value <= 20991231: return None
            text=str(value)
            try: return date(int(text[:4]),int(text[4:6]),int(text[6:]))
            except ValueError: return None
        first=boundary(row.get('recorded_start'))
        last=boundary(row.get('recorded_end'))
        if first and last and first>last: first=last=None
        eligible=[day for day in days if (first is None or date.fromisoformat(day)>=first)
                  and (last is None or date.fromisoformat(day)<=last)]
        value = (classify_long(table, eligible, observed[code], as_of=plan['end']) if table in LONG_TABLES
                 else classify_daily(eligible, observed[code], table=table))
        lifetime=dict(recorded_start=first.isoformat() if first else None,
                      recorded_end=last.isoformat() if last else None,
                      excluded_before_start=sum(first is not None and date.fromisoformat(day)<first for day in days),
                      excluded_after_end=sum(last is not None and date.fromisoformat(day)>last for day in days),
                      start_unverified=first is None)
        result.append(dict(symbol=row['symbol'], category=row['category'], coverage=value,recorded_lifetime=lifetime))
    return result


def _digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def add_breakdown(breakdown,table,item):
    """Keep date/period counts and a few symbols without storing a second inventory."""
    coverage=item['coverage']
    for entry in coverage['periods' if table in LONG_TABLES else 'days']:
        key=(entry['period_start']+'..'+entry['period_end']) if table in LONG_TABLES else entry['day']
        slot=breakdown[table].setdefault(key,dict(counts=Counter(),examples={}))
        status=entry['status'];slot['counts'][status]+=1
        if status not in ('PRESENT_SOURCE_UNVERIFIED',):
            samples=slot['examples'].setdefault(status,[])
            if len(samples)<5: samples.append(item['symbol'])


def reported_audit_inputs(catalog):
    """Use the operator's pasted calendar for database audit only, never for writes."""
    if not isinstance(catalog, list) or not catalog:
        raise ValueError('Empty catalog')
    selected, seen = [], set()
    for row in catalog:
        market, code = row['market'], row['code']
        if market not in ('SH', 'SZ', 'BJ') or not isinstance(code, str) or not re.fullmatch(r'[0-9]{6}', code):
            raise ValueError('Invalid catalog identity')
        category = KIND.get(int(row['type']))
        if category is None:
            continue
        symbol = code + '.' + market
        if symbol in seen:
            raise ValueError('Duplicate catalog identity: ' + symbol)
        seen.add(symbol)
        selected.append(dict(symbol=symbol, category=category, type=int(row['type']), valid=int(row['valid']),
                             recorded_start=int(row['startDate']), recorded_end=int(row['endDate'])))
    if not selected:
        raise ValueError('No requested market securities in catalog')
    selected.sort(key=lambda row: row['symbol'])
    calendar = dict(start='2026-10-06', end='2026-11-05',
                    markets={market:dict(days=list(REPORTED_DAYS)) for market in ('SH', 'SZ', 'BJ')})
    plan = dict(schema='recent-market-reported-calendar-audit-only-v1', start=calendar['start'],
                end=calendar['end'], securities=selected,
                calendar_provenance='USER_REPORTED_UNVERIFIED_FOR_WRITES', executable=False)
    return plan, calendar


def load_chunk(path, identity):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 16 * 1024 * 1024:
        raise ValueError('Invalid recent audit checkpoint')
    wrapper = json.loads(path.read_bytes())
    body = wrapper.get('body')
    if (not isinstance(body, dict) or body.get('schema') != 'recent-continuity-audit-chunk-v1'
            or wrapper.get('sha256') != _digest(body) or body.get('identity') != identity):
        raise ValueError('Recent audit checkpoint differs')
    if [row.get('symbol') for row in body.get('items', [])] != identity['symbols']:
        raise ValueError('Recent audit checkpoint inventory differs')
    return body


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    choices = parser.add_mutually_exclusive_group(required=True)
    choices.add_argument('--plan-sha256')
    choices.add_argument('--reported-20261006-20261105', action='store_true')
    args = parser.parse_args()
    if os.name != 'posix' or os.geteuid() != 0:
        raise ValueError('Run as root on Linux')
    sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
    from hikyuu_clickhouse_auth import load_auth
    db = ReadDB(load_auth())
    if db.rows('SELECT timezone() AS timezone') != [dict(timezone='Asia/Shanghai')]:
        raise ValueError('Unexpected database timezone')
    if args.reported_20261006_20261105:
        catalog = db.rows("SELECT market,code,type,valid,startDate,endDate FROM hku_base.stock "
                          "WHERE market IN ('SH','SZ','BJ') ORDER BY market,code")
        plan, calendar = reported_audit_inputs(catalog)
        plan_id = _digest(dict(plan=plan, calendar=calendar))
        calendar_provenance = 'USER_REPORTED_UNVERIFIED_FOR_WRITES'
    else:
        if not re.fullmatch(r'[0-9a-f]{64}', args.plan_sha256):
            raise ValueError('Invalid plan digest')
        path = PLANS / ('plan_' + args.plan_sha256 + '.json')
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 8 * 1024 * 1024:
            raise ValueError('Recent plan unavailable')
        raw = path.read_bytes()
        untrusted = json.loads(raw)
        calendar_sha = untrusted.get('calendar_sha256', '')
        if not re.fullmatch(r'[0-9a-f]{64}', calendar_sha):
            raise ValueError('Invalid calendar identity')
        calendar_path = CALENDARS / ('calendar_' + calendar_sha + '.json')
        if calendar_path.is_symlink() or not calendar_path.is_file() or calendar_path.stat().st_size > 65536:
            raise ValueError('Calendar evidence unavailable')
        calendar_raw = calendar_path.read_bytes()
        plan = decode_plan(raw, args.plan_sha256, calendar_raw)
        calendar = decode_calendar(calendar_raw, calendar_sha)
        plan_id = args.plan_sha256
        calendar_provenance = 'HASH_VERIFIED_TERMINAL_CALENDAR'
    root = OUTPUT / plan_id
    if OUTPUT.is_symlink() or root.is_symlink():
        raise ValueError('Invalid audit directory')
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    import fcntl
    lock_path = root / 'audit.lock'
    if lock_path.is_symlink():
        raise ValueError('Invalid audit lock')
    lock = lock_path.open('a+b')
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    input_path = root / 'audit-input.json'
    frozen_input = dict(plan=plan, calendar=calendar, calendar_provenance=calendar_provenance, executable=False)
    if input_path.exists():
        if input_path.is_symlink() or json.loads(input_path.read_bytes()) != frozen_input:
            raise ValueError('Frozen audit input differs')
    else:
        _save(input_path, frozen_input)
    all_chunks = list(chunks(plan))
    totals = defaultdict(Counter)
    breakdown = defaultdict(dict)
    for index, (table, market, securities) in enumerate(all_chunks, 1):
        symbols = [row['symbol'] for row in securities]
        identity = dict(audit_identity=plan_id, classification='recorded-lifetime-v2',
                        table=table, market=market, symbols=symbols)
        name = table + '-' + market + '-' + _digest(symbols)[:16] + '-v2.json'
        checkpoint = root / name
        if checkpoint.exists():
            body = load_chunk(checkpoint, identity)
        else:
            wait_for_daily()
            body = dict(schema='recent-continuity-audit-chunk-v1', identity=identity,
                        items=gather(db, plan, calendar, table, market, securities))
            _save(checkpoint, dict(body=body, sha256=_digest(body)))
        for item in body['items']:
            coverage = item['coverage']
            add_breakdown(breakdown,table,item)
            lifetime = item.get('recorded_lifetime',{})
            totals[table]['excluded_before_recorded_listing'] += lifetime.get('excluded_before_start',0)
            totals[table]['excluded_after_recorded_end'] += lifetime.get('excluded_after_end',0)
            totals[table]['unverified_recorded_start_symbols'] += int(lifetime.get('start_unverified',False))
            for entry in coverage['periods' if table in LONG_TABLES else 'days']:
                totals[table][entry['status']] += 1
            totals[table]['unconfirmed_database_days_or_periods'] += len(
                coverage['rows_in_unconfirmed_periods' if table in LONG_TABLES else 'rows_on_unconfirmed_days'])
        if index % 20 == 0 or index == len(all_chunks):
            print(json.dumps(dict(event='RECENT_AUDIT_PROGRESS', completed=index, total=len(all_chunks),
                                  table=table, market=market)), flush=True)
    summary = dict(status='RECENT_MARKET_AUDIT_NO_DATABASE_WRITES', audit_identity=plan_id,
                   start=plan['start'], end=plan['end'], securities=len(plan['securities']),
                   tables={key: dict(value) for key, value in sorted(totals.items())},
                   by_day_or_period={table:{day:dict(counts=dict(value['counts']),examples=value['examples'])
                                            for day,value in sorted(days.items())}
                                     for table,days in sorted(breakdown.items())},
                   calendar_provenance=calendar_provenance, executable=False,
                   catalog_coverage_verified=False, source_availability_verified=False,
                   historical_asof_verified=False, database_written=False, chunks=len(all_chunks),
                   limitations=['Database presence is not proof of source or intraday completeness.',
                                'Low counts are only candidates: suspensions and source conventions require review.',
                                'Empty rows do not distinguish suspension, listing boundaries, or source gaps.',
                                'Recorded listing boundaries are catalog metadata, not independent proof.',
                                'Queries are independently timed and are rechecked before any write.'])
    report = root / 'summary.json'
    _save(report, summary)
    print(json.dumps(dict(**summary, report=str(report)), ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
