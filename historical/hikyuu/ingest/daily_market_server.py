"""Process one verified daily delivery; caller manages the worker lifecycle.

This library starts no task. The caller must verify plan/calendar digests,
hold a singleton worker lock, provide checked target locks, and retain bundles.
"""
from pathlib import Path
import json

from historical.hikyuu.ingest.daily_market_bundle import load_bundle
from historical.hikyuu.ingest.daily_market_calendar import valid_open
from historical.hikyuu.ingest.daily_market_dispatch import dispatch
from historical.hikyuu.ingest.daily_scratch_publication import _save, digest


def process_delivery(db, plan, calendar, folder, bundle_sha256, root, *, lock_factory):
    """Return/persist one symbol outcome before another symbol is processed."""
    report,_=load_bundle(folder,bundle_sha256)
    code,day=report['code'],report['trade_day']
    if (plan.get('schema') != 'terminal-market-daily-run-plan-v1' or plan.get('trade_day') != day
            or plan.get('production_writes') is not False or plan.get('schedule_enabled') is not False):
        raise ValueError('Unexpected daily plan')
    universe=[row['symbol'] for row in plan['securities']]
    if code not in universe: raise ValueError('Symbol outside frozen daily universe')
    if not valid_open(calendar,code[-2:],day):
        return dict(status='TRADING_DAY_UNCONFIRMED',code=code,trade_day=day,
                    bundle_sha256=bundle_sha256,production_writes=False)
    control=Path(root)
    control.mkdir(mode=0o700,parents=True,exist_ok=True)
    if control.is_symlink() or not control.is_dir(): raise ValueError('Invalid daily control directory')
    receipts=control/'delivery-results'
    receipts.mkdir(mode=0o700,parents=True,exist_ok=True)
    result_path=receipts/(bundle_sha256+'.json')
    if result_path.exists():
        if result_path.is_symlink() or not result_path.is_file(): raise ValueError('Invalid result file')
        result=json.loads(result_path.read_text(encoding='utf-8'))
        if (result.get('bundle_sha256'),result.get('code'),result.get('trade_day')) != (bundle_sha256,code,day):
            raise ValueError('Stored delivery result identity differs')
        return dict(result,delivery_replay=True,production_writes_this_delivery=False)
    entries=[dict(code=code,folder=folder,bundle_sha256=bundle_sha256)]
    result=next(dispatch(db,entries,universe,day,control/'work',
                         calendar_check=lambda market,check_day:valid_open(calendar,market,check_day),
                         lock_factory=lock_factory,recent_root=control.parent/'terminal-recent-continuity',
                         holdings=plan['holdings'],
                         stock_symbols={item['symbol'] for item in plan['securities']
                                        if item.get('category') == 'stock'}))
    if (result.get('code'),result.get('trade_day')) != (code,day):
        raise ValueError('Daily dispatch identity differs')
    result['bundle_sha256']=bundle_sha256
    result['calendar_market']=code[-2:]
    result['calendar_status']='OPEN_CONFIRMED'
    result['calendar_evidence_sha256']=digest(calendar)
    result['cache_deleted']=False
    _save(result_path,result)
    outcomes=[item.get('production_writes',False) for item in result.get('periods',[])]
    changed='UNKNOWN' if ('UNKNOWN' in outcomes or result.get('production_writes') == 'UNKNOWN') else any(outcomes)
    return dict(result,delivery_replay=False,production_writes_this_delivery=changed)
