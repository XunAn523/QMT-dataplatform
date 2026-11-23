"""Read-only daily entry-point check using sealed class samples and real calendar evidence."""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile

from historical.hikyuu.ingest.daily_market_bundle import bundle_files, sha
from historical.hikyuu.ingest.daily_market_calendar_bundle import load as load_calendar
from historical.hikyuu.ingest.daily_market_calendar import valid_open
from historical.hikyuu.ingest.daily_market_run_plan import load_plan
from historical.hikyuu.ingest.rehearse_daily_market_classes import SYMBOLS, load_bundle as load_class_bundle
from historical.hikyuu.ingest.run_daily_market_delivery import BASE, CALENDAR_ROOT, PLAN_ROOT, auth_and_db, run

ROOT=Path(__file__).resolve().parents[3]


def extract(source,expected_sha,destination):
    """Repackage verified source bytes; never change prices or volume."""
    source=Path(source)
    load_class_bundle(source,expected_sha)
    meta_raw=(source/'bundle.json').read_bytes()
    if sha(meta_raw)!=expected_sha: raise ValueError('Class bundle changed during extraction')
    meta=json.loads(meta_raw)
    def read(name):
        path=source/name
        if path.is_symlink() or not path.is_file(): raise ValueError('Unexpected class source path')
        data=path.read_bytes()
        expected=meta['files'][name]
        if len(data)!=expected['bytes'] or hashlib.sha256(data).hexdigest()!=expected['sha256']:
            raise ValueError('Class source changed during extraction')
        return data
    output={}
    for code in SYMBOLS:
        prefix=code.replace('.','_')+'__'
        report=json.loads(read(prefix+'manifest.json'))
        raw={item['file']:read(prefix+item['file']) for item in report['periods'] if 'file' in item}
        files=bundle_files(report,raw)
        digest=sha(files['bundle.json'])
        folder=Path(destination)/code.replace('.','_')
        folder.mkdir()
        for name,data in files.items(): (folder/name).write_bytes(data)
        output[code]=(folder,digest)
    return output


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-sha256',required=True)
    parser.add_argument('--calendar-sha256',required=True)
    parser.add_argument('--class-bundle',required=True,type=Path)
    parser.add_argument('--class-sha256',required=True)
    args=parser.parse_args()
    if os.name!='posix' or os.geteuid()!=0: raise RuntimeError('Run on Linux via sudo')
    if any(not re.fullmatch(r'[0-9a-f]{64}',value) for value in
           (args.plan_sha256,args.calendar_sha256,args.class_sha256)):
        raise ValueError('Invalid input digest')
    plan_path=PLAN_ROOT/('plan_'+args.plan_sha256+'.json')
    calendar_path=CALENDAR_ROOT/('calendar_'+args.calendar_sha256+'.json')
    if plan_path.is_symlink() or not plan_path.is_file() or plan_path.stat().st_size>4*1024*1024:
        raise ValueError('Invalid plan file')
    plan=load_plan(plan_path.read_bytes(),args.plan_sha256)
    calendar=load_calendar(calendar_path,args.calendar_sha256,args.plan_sha256,plan['trade_day'])
    allowed={row['symbol'] for row in plan['securities']}
    if not set(SYMBOLS).issubset(allowed): raise ValueError('Some pilot symbols absent from active catalog')
    base=ROOT/'artifacts/historical/hikyuu/terminal_acceptance/daily_real_calendar_preflight'
    base.mkdir(parents=True,exist_ok=True)
    out=Path(tempfile.mkdtemp(prefix='preflight_',dir=base))
    bundles=extract(args.class_bundle,args.class_sha256,out)
    _,db=auth_and_db()
    results=[]
    for code in SYMBOLS:
        folder,digest=bundles[code]
        result=run(db,plan,calendar,folder,digest,'preflight',out/'unused-control',BASE/'minute-production-writer.lock')
        if result['status']!='DAILY_DELIVERY_PREFLIGHT_NO_WRITES':
            raise ValueError('Trading day was not confirmed: '+code)
        totals=Counter()
        needs_review=[]
        for period in result['periods']:
            source=period['source']
            if source['status']!='ENCODED_NOT_APPROVED' or source.get('other_loss_rows',0):
                needs_review.append(dict(table=period['table'],status=source['status'],
                                         other_loss_rows=source.get('other_loss_rows',0)))
            comparison=period.get('comparison',{})
            for key in ('source_rows','target_rows','missing_rows','identical_rows','conflicting_keys',
                        'duplicate_rows','target_only_keys'):
                totals[key]+=comparison.get(key,0)
        summary=dict(code=code,periods=len(result['periods']),calendar='OPEN_CONFIRMED',
                     source_review=needs_review,**totals)
        results.append(result)
        print(json.dumps(dict(event='REAL_CALENDAR_PREFLIGHT_SYMBOL',**summary)),flush=True)
    markets={market:'OPEN_CONFIRMED' if valid_open(calendar,market,plan['trade_day']) else 'UNCONFIRMED'
             for market in ('SH','SZ','BJ')}
    report=dict(status='REAL_CALENDAR_PREFLIGHT_NO_WRITES',production_writes=False,calendar_markets=markets,
                historical_asof_verified=False,plan_sha256=args.plan_sha256,calendar_sha256=args.calendar_sha256,
                class_sha256=args.class_sha256,results=results)
    (out/'report.json').write_text(json.dumps(report,sort_keys=True,indent=2),encoding='utf-8')
    print(json.dumps(dict(status=report['status'],production_writes=False,calendar_markets=markets,
                          historical_asof_verified=False,report=str(out/'report.json'))),flush=True)


if __name__=='__main__':main()
