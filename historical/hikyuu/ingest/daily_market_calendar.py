"""Collect per-market trading-day evidence without inferring holidays.

SH and SZ use the terminal calendar; BJ uses the terminal timestamp-list API.
An empty, unstable, malformed or unavailable response remains unconfirmed.
No database writes, calendar downloads or cache deletions occur here.
"""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import re

ZONE=timezone(timedelta(hours=8))
MARKETS=('SH','SZ','BJ')


def _parse(values, method, start, end):
    if not isinstance(values,(tuple,list)):
        raise ValueError('Calendar response is not a list')
    days=[]
    for item in values:
        if method == 'get_trading_calendar':
            if not isinstance(item,str) or not re.fullmatch(r'\d{8}',item):
                raise ValueError('Invalid calendar date')
            day=datetime.strptime(item,'%Y%m%d').date()
            if day.strftime('%Y%m%d') != item: raise ValueError('Invalid calendar date')
        else:
            if isinstance(item,bool): raise ValueError('Invalid trading timestamp')
            stamp=Decimal(str(item))
            if not stamp.is_finite() or stamp != stamp.to_integral_value() or not 10**12 <= stamp < 10**13:
                raise ValueError('Invalid trading timestamp')
            day=datetime.fromtimestamp(int(stamp)/1000,ZONE).date()
        if not start <= day <= end: raise ValueError('Calendar response outside requested range')
        days.append(day.isoformat())
    if days != sorted(set(days)):
        raise ValueError('Calendar dates duplicate or unordered')
    return days


def capture_calendar(api, trade_day, captured_at):
    if not isinstance(trade_day,str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}',trade_day):
        raise ValueError('Invalid trade date')
    day=date.fromisoformat(trade_day)
    if not isinstance(captured_at,datetime) or captured_at.tzinfo is None or captured_at.utcoffset() is None:
        raise ValueError('Capture time must include timezone')
    local=captured_at.astimezone(ZONE)
    if local.date() < day or (local.date() == day and (local.hour,local.minute) < (15,0)):
        raise ValueError('Calendar capture predates market close')
    start=day-timedelta(days=14)
    bounds=(start.strftime('%Y%m%d'),day.strftime('%Y%m%d'))
    results={}
    for market in MARKETS:
        method='get_trading_dates' if market == 'BJ' else 'get_trading_calendar'
        try:
            call=getattr(api,method)
            first=_parse(call(market,*bounds),method,start,day)
            second=_parse(call(market,*bounds),method,start,day)
            results[market]=dict(status='OPEN_CONFIRMED' if first == second and day.isoformat() in first
                                 else 'UNCONFIRMED',method=method,stable=first == second,
                                 days=first if first == second else [],count=len(first))
        except Exception as exc:
            results[market]=dict(status='UNCONFIRMED',method=method,error_type=type(exc).__name__)
    return dict(schema='terminal-daily-calendar-evidence-v1',trade_day=trade_day,captured_at=captured_at.isoformat(),
                start=start.isoformat(),markets=results,production_writes=False,cache_deleted=False)


def valid_open(evidence,market,day):
    """Check only the requested market and date; do not infer closed days."""
    if (not isinstance(evidence,dict) or evidence.get('schema') != 'terminal-daily-calendar-evidence-v1'
            or evidence.get('trade_day') != day or evidence.get('production_writes') is not False
            or evidence.get('cache_deleted') is not False or market not in MARKETS):
        return False
    try:
        captured=datetime.fromisoformat(evidence['captured_at'])
        if captured.tzinfo is None or captured.utcoffset() is None: return False
        target=date.fromisoformat(day)
        local=captured.astimezone(ZONE)
        if local.date() < target or (local.date()==target and (local.hour,local.minute)<(15,0)): return False
        start=date.fromisoformat(evidence['start'])
        if start != target-timedelta(days=14): return False
        result=evidence['markets'][market]
        expected='get_trading_dates' if market=='BJ' else 'get_trading_calendar'
        days=result['days']
        if (result.get('status') != 'OPEN_CONFIRMED' or result.get('stable') is not True
                or result.get('method') != expected or not isinstance(days,list)
                or result.get('count') != len(days) or days != sorted(set(days))):
            return False
        if any(not isinstance(d,str) or date.fromisoformat(d).isoformat()!=d
               or not start <= date.fromisoformat(d) <= target for d in days): return False
        return day in days
    except (KeyError,TypeError,ValueError,OverflowError):
        return False
