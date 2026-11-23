"""Build a daily active-security universe from a caller-read Hikyuu catalog."""
from collections import Counter
from datetime import date
import hashlib
import json
import re

from historical.hikyuu.ingest.market_daily_holdings import HOLDINGS, frozen_holdings
from historical.hikyuu.ingest.market_daily_schedule import make_plan

KIND={1:'stock',3:'stock',8:'stock',9:'stock',11:'stock',2:'index',5:'etf'}


def canonical(value):
    return json.dumps(value,ensure_ascii=True,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def build_plan(catalog,trade_day,*,holdings=HOLDINGS):
    if not isinstance(trade_day,str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}',trade_day):
        raise ValueError('Invalid trade date')
    date.fromisoformat(trade_day)
    if not isinstance(catalog,list) or not catalog: raise ValueError('Empty security catalog')
    securities=[]
    seen=set()
    for row in catalog:
        market,code=row['market'],row['code']
        if market not in ('SH','SZ','BJ') or not isinstance(code,str) or not re.fullmatch(r'[0-9]{6}',code):
            raise ValueError('Invalid security identity')
        symbol=code+'.'+market
        if symbol in seen: raise ValueError('Duplicate security identity')
        seen.add(symbol)
        kind=int(row['type'])
        valid=int(row['valid'])
        if valid not in (0,1): raise ValueError('Invalid security status')
        if kind in KIND and valid == 1:
            securities.append(dict(symbol=symbol,category=KIND[kind],type=kind))
    securities.sort(key=lambda row:row['symbol'])
    draft=make_plan(trade_day,[r['symbol'] for r in securities],holdings=holdings)
    if draft['holdings_missing']:
        raise ValueError('Fixed holdings missing from active catalog')
    return dict(schema='terminal-market-daily-run-plan-v1',status='PREPARED_NOT_STARTED',trade_day=trade_day,
                securities=securities,holdings=draft['phases'][0]['symbols'],
                category_counts=dict(sorted(Counter(r['category'] for r in securities).items())),
                period_tables=[p['table'] for p in draft['periods']],
                adjustment='none',fill_data=False,volume_policy='SOURCE_UNCHANGED',
                catalog_coverage_verified=False,trading_calendar_verified=False,
                production_writes=False,schedule_enabled=False)


def load_plan(payload,expected_sha):
    if not isinstance(expected_sha,str) or not re.fullmatch(r'[0-9a-f]{64}',expected_sha):
        raise ValueError('Invalid plan digest')
    if not isinstance(payload,bytes) or len(payload)>4*1024*1024 or hashlib.sha256(payload).hexdigest()!=expected_sha:
        raise ValueError('Plan digest differs')
    value=json.loads(payload)
    if (value.get('schema')!='terminal-market-daily-run-plan-v1' or value.get('status')!='PREPARED_NOT_STARTED'
            or value.get('adjustment')!='none' or value.get('fill_data') is not False
            or value.get('volume_policy')!='SOURCE_UNCHANGED' or value.get('production_writes') is not False
            or value.get('schedule_enabled') is not False):
        raise ValueError('Invalid daily plan')
    items=value.get('securities')
    if not isinstance(items,list): raise ValueError('Invalid security inventory')
    catalog=[]
    for row in items:
        symbol=row.get('symbol','')
        if not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)',symbol) or row.get('category')!=KIND.get(row.get('type')):
            raise ValueError('Invalid plan security')
        catalog.append(dict(code=symbol[:6],market=symbol[-2:],type=row['type'],valid=1))
    rebuilt=build_plan(catalog,value.get('trade_day'),holdings=frozen_holdings(value.get('holdings')))
    if rebuilt != value: raise ValueError('Plan content differs from contract')
    return value
