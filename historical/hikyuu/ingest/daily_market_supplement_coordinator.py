"""Coordinate a selected supplement with leases and final SQL acknowledgements."""
import re
import time
import uuid
from historical.hikyuu.ingest.daily_suspension import valid_receipt
from historical.hikyuu.ingest.market_daily_schedule import PERIODS


def source_only_partial(item):
    """Only retry missing source after every prior write outcome is known."""
    periods=item.get('periods')
    return (item.get('status')=='SYMBOL_PARTIAL_REQUIRES_REVIEW'
            and type(item.get('production_writes')) is bool
            and isinstance(periods,list) and len(periods)==len(PERIODS)
            and all(isinstance(p,dict) for p in periods)
            and {p.get('table') for p in periods}=={table for table,_ in PERIODS}
            and all(p.get('status') in ('VERIFIED','SOURCE_REVIEW_REQUIRED') for p in periods)
            and any(p.get('status')=='SOURCE_REVIEW_REQUIRED'
                    and p.get('source_reason')!='RETROSPECTIVE_ASOF_UNAVAILABLE' for p in periods))


def summarize(symbols, entries, day=None):
    expected = set(symbols)
    if (len(expected) != len(symbols) or any(not isinstance(x,str)
                                            or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', x)
                                            for x in symbols)):
        raise ValueError('Invalid supplement symbol scope')
    by_code = {}
    for result in entries.values():
        code, status = result.get('code'), result.get('status')
        if code not in expected or status not in ('SYMBOL_VERIFIED', 'SYMBOL_PARTIAL_REQUIRES_REVIEW',
                                                  'SYMBOL_REQUIRES_REVIEW'):
            continue
        by_code.setdefault(code,[]).append(result)
    verified = sum(all(item['status']=='SYMBOL_VERIFIED' for item in items) for items in by_code.values())
    suspended = sum(day is not None and all(valid_receipt(item,day) for item in items)
                    for items in by_code.values())
    return dict(total=len(expected), verified=verified, suspended=suspended, review=len(by_code)-verified-suspended,
                pending=len(expected)-len(by_code))


def run(index_key, manifest, *, snapshot, start_worker, write_lease, clear_lease,
        finish, stopped, deadline, clock=time.time, sleep=time.sleep):
    symbols = manifest['symbols']
    if not symbols:
        raise ValueError('Empty supplement capture scope')
    initial = snapshot()
    summary = summarize(symbols, initial, manifest.get('trade_day'))
    groups = {code:[item for item in initial.values() if item.get('code') == code] for code in symbols}
    fresh = sorted(code for code,items in groups.items() if items and all(source_only_partial(x) for x in items))
    waiting = sorted(code for code,items in groups.items() if not items)
    requested = sorted(set(waiting) | set(fresh))
    if not requested:
        return finish(index_key, manifest, summary)
    baseline = set(initial)
    completed = set()
    worker = start_worker(manifest)
    run_id = uuid.uuid4().hex
    try:
        while not stopped() and clock() < deadline:
            if worker.poll() is not None:
                raise RuntimeError('Supplement receiver exited')
            now = clock()
            write_lease(index_key, dict(schema='terminal-daily-supplement-lease-v1',
                index_key=index_key, plan_sha256=manifest['plan_sha256'], run_id=run_id,
                expires_at=min(int(now)+120, int(deadline)),symbols=requested,fresh_symbols=fresh))
            current = snapshot()
            new_by_code = {code:[item for key,item in current.items() if key not in baseline and item.get('code')==code
                                 and (code not in fresh or item.get('source_attempt')==run_id)]
                           for code in requested}
            completed = {code for code,items in new_by_code.items() if items}
            if len(completed) == len(requested):
                break
            sleep(min(20, max(0, deadline-clock())))
    finally:
        try:
            clear_lease(index_key, run_id)
        finally:
            if worker.poll() is None:
                worker.terminate()
                worker.wait()  # Never force-kill an uncertain ClickHouse write.
    if len(completed) == len(requested):
        # The receiver has drained before an externally visible completion.
        recovered = {code for code in fresh if all(x.get('status')=='SYMBOL_VERIFIED' for x in new_by_code[code])}
        effective = {key:item for key,item in current.items()
                     if not (key in baseline and item.get('code') in recovered)}
        summary = summarize(symbols, effective, manifest.get('trade_day'))
        return finish(index_key, manifest, summary)
    return dict(status='SUPPLEMENT_DEFERRED', index_key=index_key, **summary)
