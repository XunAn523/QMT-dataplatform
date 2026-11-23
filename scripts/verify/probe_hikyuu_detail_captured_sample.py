"""Verify pinned real TDX samples in disposable ClickHouse, never production.

No TDX download, no OHLC fitting, no synthetic seconds, no deduplication.
Timeline positional clocks are an explicit SDK convention, not source timestamps.
"""
import argparse
from collections import Counter
import datetime as dt
from decimal import Decimal
import json
from pathlib import Path
import re

from review_hikyuu_detail_mapping import read, canonical, sha, verify_receipt
from replay_hikyuu_detail_time_rules import ordered_pages
from probe_hikyuu_detail_isolated import main as run_isolated, signature

PLAN_SHA = '2a50a33057081ee2d76a638e3b9d58c9187c60dff299ba9ff5157b7ae92be015'
SAMPLES = ('SH600030','SZ000001','BJ920799','SH000001','SH510300',
           'SZ160105','SH511880','SH501023','SH512390')
DAY = 20261023


def exact_uint(value, scale=1, bits=32):
    if type(value) not in (int,float):
        raise ValueError('Expected numeric source field')
    number = Decimal(str(value))*scale
    if not number.is_finite() or number!=number.to_integral_value() or not 0<=number<2**bits:
        raise ValueError('Source value cannot be stored exactly without rounding')
    return int(number)


def stamp(clock):
    if not re.fullmatch(r'(?:[01][0-9]|2[0-3]):[0-5][0-9]',clock):
        raise ValueError('Invalid source minute')
    local = dt.datetime.strptime('20261023 '+clock,'%Y%m%d %H:%M')
    return int(local.replace(tzinfo=dt.timezone(dt.timedelta(hours=8))).timestamp())


def timeline_clocks(count):
    if count not in (0,240):
        raise ValueError('Cannot map partial positional timeline')
    # Existing SDK convention: 09:30..11:29, 13:00..14:59.
    return [f'{m//60:02}:{m%60:02}' for m in [*range(570,690),*range(780,900)]][:count]


def convert(identity, stock_type, payload, transactions):
    expected = {'timeline': [], 'transdata': []}
    client, order = [], []
    for table, rows, clocks in (
            ('timeline',payload['TIMELINE'],timeline_clocks(len(payload['TIMELINE']))),
            ('transdata',transactions,[r['time'] for r in transactions])):
        for position,(raw,clock) in enumerate(zip(rows,clocks)):
            date = stamp(clock)
            value = dict(market=identity[:2],code=identity[2:],date=date,
                         price=exact_uint(raw['price'],1000),vol=exact_uint(raw['vol']))
            if table=='transdata': value['buyorsell']=exact_uint(raw['buyorsell'],bits=8)
            expected[table].append(value)
            order.append(dict(identity=identity,day=DAY,table=table,source_position=position,
                              raw=raw,time_origin='SOURCE_MINUTE' if table=='transdata' else 'SDK_POSITIONAL_CONVENTION',
                              mapped_clock=clock))
            # Independent client expectation directly from source, not encoded integer.
            price = Decimal(str(raw['price']))*(Decimal('.1') if stock_type in (4,5) else Decimal(1))
            for mode in ('date','index'):
                client.append(dict(market=identity[:2],code=identity[2:],table=table,mode=mode,
                    date='2026-10-23 '+clock+':00',price=round(float(price),8),vol=float(raw['vol']),
                    direct=int(raw['buyorsell']) if table=='transdata' else None))
    return expected,client,order


def compare(expected,actual):
    normalized=[{**r,'price':round(float(r['price']),8),'vol':float(r['vol'])} for r in actual]
    if signature(expected)!=signature(normalized):
        raise ValueError('Real source/client multiset, values or timestamps differ')
    return dict(client_rows=len(actual),source_multiset_verified=True,
                duplicates_preserved=True,source_quality_approved=False,
                within_minute_order_guaranteed=False)


def prepare(root):
    plan,report = read(root/'plan.json'),read(root/'report.json')
    if (sha(canonical(plan))!=PLAN_SHA or plan['day']!=DAY or report['plan_sha256']!=PLAN_SHA
            or report['status']!='TDX_DETAIL_MARKET_DAY_STUDIED_NO_WRITES' or report['errors']
            or report['completed_jobs']!=report['planned_jobs']):
        raise ValueError('Expected completed pinned source capture')
    scope={r['market']+r['code']:r for r in plan['scope']}
    if len(scope)!=len(plan['scope']): raise ValueError('Duplicate scope identity')
    expected={'timeline':[],'transdata':[]}
    wanted,source_order,symbols,evidence = [],[],[],[]
    for identity in SAMPLES:
        row=scope[identity]
        stock_type=int(row['type'])
        if stock_type not in (1,2,4,5,8,9,11): raise ValueError('Unexpected source security type')
        folder=root/identity/str(DAY)
        receipt,payload=verify_receipt(folder,PLAN_SHA,identity,DAY)
        if receipt['kind']!=row['kind']: raise ValueError('Source kind mismatch')
        if receipt['datasets']['TRANSACTION']['status'] not in ('EMPTY','EMPTY_END_OBSERVED'):
            raise ValueError('Source transaction boundary unverified')
        transactions=ordered_pages(folder/'requests.jsonl.gz',identity,DAY,payload['TRANSACTION'])
        values,client,order=convert(identity,stock_type,payload,transactions)
        for name in expected: expected[name].extend(values[name])
        wanted.extend(client)
        source_order.extend(order)
        symbols.append((identity[:2],identity[2:],stock_type))
        evidence.append(dict(identity=identity,kind=row['kind'],files=receipt['files'],
            rows={k:len(v) for k,v in values.items()},
            flags={k:v['flags'] for k,v in receipt['datasets'].items()},
            source_minute_max_multiplicity=max(Counter(r['time'] for r in transactions).values(),default=0),
            day_reference=payload['DAY_reference']))
    return dict(expected=expected,symbols=symbols,verify=lambda actual:compare(wanted,actual),
                source_order=source_order,evidence=dict(source_directory=str(root),plan_sha256=PLAN_SHA,
                day=DAY,securities=evidence,source_order_sha256=sha(canonical(source_order)),
                candidate_sha256=sha(canonical(expected)),source_quality_approved=False,
                timeline_clock_convention='SDK_0930_1129_1300_1459_NOT_SOURCE_TIMESTAMPS',
                transdata_time_precision='MINUTE_NO_SYNTHETIC_SECONDS'))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory',required=True,type=Path)
    args=parser.parse_args()
    case=prepare(args.source_directory.resolve())
    print(json.dumps(dict(phase='PINNED_REAL_SAMPLES_VERIFIED',production_writes=False,
        symbols=len(case['symbols']),rows={k:len(v) for k,v in case['expected'].items()})),flush=True)
    run_isolated(case)


if __name__=='__main__':
    main()
