"""Capture and deliver one daily security at a time; no database writes.

The controller must verify the trading calendar, start a compatible historical
worker, provide the shared symbol lock and independently handle server ACKs.
Delivery is not an import or proof that data is queryable.
"""
from contextlib import AbstractContextManager
from datetime import timedelta, timezone
import json
from pathlib import Path
import re
import tempfile
from contextlib import nullcontext

from historical.hikyuu.ingest.collect_daily_market_candidate import collect_candidate
from historical.hikyuu.ingest.daily_market_bundle import bundle_files, load_bundle, sha
from historical.hikyuu.ingest.run_terminal_holdings_backfill import load_state, save_state


class SourceDayRollover(RuntimeError):
    """The requested same-day snapshot can no longer be captured safely."""


def capture_and_deliver(api, code, day, at, root, *, lock_factory, deliver, require_same_day=False, timings=None, stage_only=False, source_attempt=None, recheck_delivered=False):
    """Stage immutable source data under one symbol/day and deliver it idempotently."""
    if not isinstance(code,str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)',code):
        raise ValueError('Invalid symbol')
    if not isinstance(day,str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}',day):
        raise ValueError('Invalid trading date')
    if source_attempt is not None and (not isinstance(source_attempt,str) or not re.fullmatch(r'[0-9a-f]{32}',source_attempt)):
        raise ValueError('Invalid recovery source attempt')
    root = Path(root)
    control = root/day/code.replace('.','_')
    control.mkdir(parents=True,exist_ok=True)
    state_path = control/'state.json'
    validated = False
    if state_path.exists():
        state = load_state(state_path)
        if (state.get('schema') != 'terminal-daily-delivery-state-v1'
                or (state.get('code'),state.get('trade_day')) != (code,day)
                or state.get('status') not in ('STAGED','DELIVERED_NOT_PUBLISHED')
                or not re.fullmatch(r'[0-9a-f]{64}',str(state.get('bundle_sha256','')))):
            raise ValueError('Daily delivery state requires review')
    else:
        lock = lock_factory(code)
        if not isinstance(lock,AbstractContextManager):
            raise ValueError('A shared symbol lock is required')
        from contextlib import ExitStack
        with ExitStack() as stack:
            with timings.measure('symbol_lock_wait') if timings else nullcontext():
                stack.enter_context(lock)
            start=at() if callable(at) else at
            if require_same_day and start.astimezone(timezone(timedelta(hours=8))).date().isoformat()!=day:
                raise SourceDayRollover('Source day changed before capture')
            with timings.measure('capture_total') if timings else nullcontext():
                report,raw = collect_candidate(api,code,day,start)
                if source_attempt is not None:
                    report['source_attempt']=source_attempt
            if require_same_day:
                end=at() if callable(at) else at
                if end.astimezone(timezone(timedelta(hours=8))).date().isoformat()!=day:
                    raise SourceDayRollover('Source day changed during capture')
        with timings.measure('bundle_encode') if timings else nullcontext():
            files = bundle_files(report,raw)
        digest = sha(files['bundle.json'])
        stage = Path(tempfile.mkdtemp(prefix='daily-source-',dir=control))
        with timings.measure('source_disk_write') if timings else nullcontext():
            for name,data in files.items():
                with (stage/name).open('xb') as out:
                    out.write(data)
                    out.flush()
                    import os
                    os.fsync(out.fileno())
        with timings.measure('source_validate') if timings else nullcontext():
            load_bundle(stage,digest)
        validated = True
        state = dict(schema='terminal-daily-delivery-state-v1',status='STAGED',code=code,trade_day=day,
                     bundle_sha256=digest,stage_name=stage.name,database_written=False,cache_deleted=False)
        with timings.measure('state_disk_write') if timings else nullcontext():
            save_state(state_path,state)
    stage_name = state.get('stage_name')
    if not isinstance(stage_name,str) or not re.fullmatch(r'daily-source-[a-zA-Z0-9_-]+',stage_name):
        raise ValueError('Invalid staged bundle directory')
    stage = control/stage_name
    if stage.is_symlink(): raise ValueError('Staged bundle cannot be a symlink')
    if not validated:
        with timings.measure('source_validate') if timings else nullcontext():
            staged_report,_=load_bundle(stage,state['bundle_sha256'])
            if source_attempt is not None and staged_report.get('source_attempt') != source_attempt:
                raise ValueError('Staged source belongs to another recovery attempt')
    replay = state['status'] == 'DELIVERED_NOT_PUBLISHED'
    if replay and (not recheck_delivered or stage_only):
        return dict(state,replay=True)
    if stage_only:
        return dict(state,replay=False)
    inventory = json.loads((stage/'bundle.json').read_bytes())['files']
    files = {name:(stage/name).read_bytes() for name in inventory}
    files['bundle.json']=(stage/'bundle.json').read_bytes()
    with timings.measure('delivery_total') if timings else nullcontext():
        returned = deliver(files)
    if returned != state['bundle_sha256']:
        raise ValueError('Delivery bundle identity differs')
    state = dict(state,status='DELIVERED_NOT_PUBLISHED')
    with timings.measure('state_disk_write') if timings else nullcontext():
        save_state(state_path,state)
    return dict(state,replay=replay)


def deliver_staged(code, day, root, deliver, timings=None, recheck_delivered=False):
    """Upload an existing immutable stage; a worker may never capture market data."""
    def no_capture(_):
        raise RuntimeError('Upload requires an existing durable source stage')
    return capture_and_deliver(None,code,day,None,root,lock_factory=no_capture,
                               deliver=deliver,timings=timings,recheck_delivered=recheck_delivered)
