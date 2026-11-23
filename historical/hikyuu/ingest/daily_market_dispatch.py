"""Yield verified per-symbol daily results in holdings-first order.

This is a dispatcher, not a service. Callers must authenticate the universe,
calendar and target layout, persist each yielded receipt and supply real locks.
"""
from historical.hikyuu.ingest.daily_market_bundle import load_bundle
from historical.hikyuu.ingest.daily_market_process_symbol import process_symbol
from historical.hikyuu.ingest.market_daily_holdings import HOLDINGS
from historical.hikyuu.ingest.market_daily_schedule import make_plan


def dispatch(db, entries, universe, day, work_root, *, calendar_check, lock_factory,
             stock_symbols=(), recent_root=None, holdings=HOLDINGS):
    """Process available bundles one at a time; yield before starting the next."""
    plan=make_plan(day,universe,holdings=holdings)
    if plan['holdings_missing']:
        raise ValueError('Fixed holdings missing from daily universe')
    allowed=set(plan['phases'][0]['symbols']+plan['phases'][1]['symbols'])
    queue={}
    for entry in entries:
        if not isinstance(entry,dict) or set(entry) != {'code','folder','bundle_sha256'}:
            raise ValueError('Invalid dispatch entry')
        code=entry['code']
        if code not in allowed or code in queue: raise ValueError('Invalid or duplicate daily symbol')
        queue[code]=entry
    holdings=plan['phases'][0]['symbols']
    ordered=[code for code in holdings if code in queue]
    ordered += [code for code in plan['phases'][1]['symbols'] if code in queue]
    for code in ordered:
        item=queue[code]
        report=None
        try:
            report,_ = load_bundle(item['folder'],item['bundle_sha256'])
            if (report['code'],report['trade_day']) != (code,day):
                raise ValueError('Bundle identity differs from queue')
            result=process_symbol(db,item['folder'],item['bundle_sha256'],work_root,
                                  allowed_symbols=allowed,calendar_check=calendar_check,lock_factory=lock_factory,
                                  allow_suspension=code in stock_symbols,recent_root=recent_root)
        except Exception as exc:
            result=dict(status='SYMBOL_REQUIRES_REVIEW',code=code,trade_day=day,
                        error_type=type(exc).__name__,production_writes='UNKNOWN')
            if isinstance(report,dict) and report.get('source_attempt') is not None:
                result['source_attempt']=report['source_attempt']
        result['phase']='HOLDINGS' if code in holdings else 'REMAINING_MARKET'
        yield result
