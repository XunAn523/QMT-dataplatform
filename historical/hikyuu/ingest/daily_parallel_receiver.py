"""Bounded per-symbol pipeline; all table checks and durable receipts remain enabled."""
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
import json
from collections import deque
import threading
import time

from historical.hikyuu.ingest.daily_http_transport import DailyHTTPTransport
from historical.hikyuu.ingest.daily_market_coordination import ParallelWriterScope


def bounded_results(executor, items, work, workers, stopped):
    """Never queue more than workers; drain started work on a graceful stop."""
    iterator = iter(items)
    active = {}
    def fill():
        while len(active) < workers and not stopped():
            item = next(iterator, None)
            if item is None: break
            active[executor.submit(work, item)] = item
    fill()
    while active:
        done, _ = wait(active, return_when=FIRST_COMPLETED)
        for future in done:
            item = active.pop(future)
            yield item, future.result()
        fill()


def receive_parallel(*, db_class, auth, plan, calendar, incoming, acknowledgements,
                     control, minute_lock, args, stopped, pending, select_batch,
                     run, notice, activity, atomic_notice, tick=None, prepare=None):
    local = threading.local()
    transports = []
    transport_guard = threading.Lock()
    scope = ParallelWriterScope(control/'daily-writer.lock', minute_lock)
    seen = set()
    def work(item):
        if not hasattr(local, 'db'):
            local.db = db_class(auth)
            local.transport = DailyHTTPTransport()
            local.db.transport = local.transport.open
            local.db.parallel_writer_scope = scope
            with transport_guard: transports.append(local.transport)
        start = time.monotonic()
        scope.reset_metrics()
        before = local.transport.snapshot()
        result, error = None, None
        preparation_seconds=0
        entered_publisher=False
        try:
            if prepare is not None:
                preparation_start=time.monotonic()
                prepare(item)
                preparation_seconds=time.monotonic()-preparation_start
            entered_publisher=True
            result = run(local.db, plan, calendar, item['folder'], item['bundle_sha256'],
                         args.mode, control, minute_lock)
        except Exception as exc:
            message = str(exc)
            if auth.get('pwd'): message = message.replace(auth['pwd'], '[REDACTED]')
            error = dict(event='DAILY_SYMBOL_ERROR', code=item['code'],
                         bundle_sha256=item['bundle_sha256'], error_type=type(exc).__name__,
                         error=message[:200], production_writes='UNKNOWN' if entered_publisher else False)
        after = local.transport.snapshot()
        timing = dict(event='DAILY_SYMBOL_TIMING', code=item['code'],
                      delivery_replay=result.get('delivery_replay') if result else None,
                      elapsed_seconds=round(time.monotonic()-start, 4),
                      http_requests=after['requests']-before['requests'],
                      http_connections=after['connections']-before['connections'],
                      http_seconds=round(after['seconds']-before['seconds'], 4),
                      preparation_seconds=round(preparation_seconds,4),
                      table_locks=scope.metrics())
        return result, error, timing

    def emit(data): print(json.dumps(data, ensure_ascii=True), flush=True)
    try:
        # Executor joins before releasing the global daily lock, including errors.
        with scope.hold(), ThreadPoolExecutor(max_workers=args.workers) as executor:
            active, queued, reserved, active_codes = {}, deque(), set(), set()
            last_scan = last_report = time.monotonic()
            completed = fresh = verified = 0
            stop_reported = False
            while active or not stopped():
                now = time.monotonic()
                if tick is not None: tick()
                if not stopped():
                    if len(queued)<args.workers and (not active or now-last_scan>=0.5):
                        if incoming.exists() and (incoming.is_symlink() or incoming.resolve(strict=True)!=incoming):
                            raise ValueError('Unexpected incoming path')
                        # Exclude active AND queued identities before scanning. A slow
                        # security does not hold the other workers behind a batch barrier.
                        candidates=select_batch(pending(incoming,plan,seen | reserved),plan,args.phase)
                        for item in candidates:
                            key=item['folder'].name
                            if key not in reserved and key not in seen:
                                queued.append(item)
                                reserved.add(key)
                        last_scan=time.monotonic()
                    for _ in range(len(queued)):
                        if len(active)>=args.workers or stopped(): break
                        item=queued.popleft()
                        if item['code'] in active_codes:
                            queued.append(item)
                            continue
                        active_codes.add(item['code'])
                        active[executor.submit(work,item)]=item
                if not active:
                    if stopped(): break
                    time.sleep(min(args.poll_seconds,0.25))
                    continue
                done,_=wait(active,timeout=0.25,return_when=FIRST_COMPLETED)
                for future in done:
                    item=active.pop(future)
                    result,error,timing=future.result()
                    if error is not None:
                        emit(error)
                    else:
                        status=result.get('status')
                        if args.mode=='execute' and status in (
                                'SYMBOL_VERIFIED','SYMBOL_PARTIAL_REQUIRES_REVIEW','SYMBOL_REQUIRES_REVIEW'):
                            atomic_notice(acknowledgements,item['bundle_sha256'],
                                          notice(result,args.plan_sha256,item['bundle_sha256']))
                        emit(dict(event='DAILY_SYMBOL_RESULT',code=item['code'],status=status,
                                  bundle_sha256=item['bundle_sha256'],mode=args.mode,**activity(result)))
                        fresh+=not bool(result.get('delivery_replay'))
                        verified+=status=='SYMBOL_VERIFIED' and not bool(result.get('delivery_replay'))
                    seen.add(item['folder'].name)
                    reserved.discard(item['folder'].name)
                    active_codes.remove(item['code'])
                    completed+=1
                    emit(timing)
                now=time.monotonic()
                is_stopping = stopped()
                if now-last_report>=30 or (is_stopping and (not stop_reported or (not active and completed))):
                    emit(dict(event='DAILY_RECEIVER_PROGRESS',workers=args.workers,completed=completed,
                              fresh=fresh,fresh_verified=verified,active=len(active),queued=len(queued),
                              interval_seconds=round(now-last_report,4),
                              fresh_per_minute=round(fresh*60/max(now-last_report,0.000001),2)))
                    last_report=now
                    completed=fresh=verified=0
                    stop_reported = stop_reported or is_stopping
    finally:
        for transport in transports: transport.close()
