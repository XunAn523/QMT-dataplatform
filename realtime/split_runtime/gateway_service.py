"""Local-intranet gateway process and bounded ClickHouse recovery reader."""
import asyncio
from contextlib import asynccontextmanager
from datetime import date
from decimal import Decimal
import json
from pathlib import Path
import time

import uvicorn

from realtime.intraday_quote_bars.rollup import MinuteBar, build_rollup
from realtime.runtime.zmq_live_bus import ZmqLiveSubscriber
from realtime.split_runtime.gateway import GatewayPool, create_app
from realtime.split_runtime.infra import ProcessOwner
from realtime.split_runtime.protocol import MINUTE, bar_document, day_of, labels, timestamp
from realtime.ws_gateway.security import TrustedIntranetIdentityProvider


def restore_bars(config, backend, day, symbol, period, limit, *, deadline=None, clock=None):
    deadline = time.monotonic() + 5 if deadline is None else deadline
    observed = (clock or time.time_ns)()
    available = tuple(label for label in labels(day) if label + 3_000_000_000 <= observed)
    rows = []
    # At most 241 current-day minute labels for one stock; no historical scan.
    for offset in range(0, len(available), 60):
        if time.monotonic() >= deadline:
            raise RuntimeError('recovery exceeded shared request deadline')
        rows.extend(backend.read_day_versions(day=day, symbol=symbol, labels=available[offset:offset + 60]))
    grouped = {}
    for row in rows:
        grouped.setdefault(row['label_ns'], []).append(row)
    minutes, sessions = {}, {}
    for label, candidates in grouped.items():
        generation = max(row['generation'] for row in candidates)
        revision = max(row['revision'] for row in candidates if row['generation'] == generation)
        latest = [row for row in candidates if row['generation'] == generation and row['revision'] == revision]
        if len({row['content_sha256'] for row in latest}) != 1:
            continue
        row = latest[0]
        values = {key: row[key] for key in ('symbol', 'trading_date', 'label_ns', 'generation', 'revision',
            'quality', 'unit_contract', 'source', 'quality_scope')}
        values.update({name: None if row[name] is None else Decimal(row[name])
                       for name in ('open', 'high', 'low', 'close', 'amount', 'volume')})
        minutes[label] = MinuteBar(**values, committed=True)
        sessions[label] = row['source_session_id']
    if period == '1m':
        result = [dict(bar_document(minutes[label], '1m'), source_session_id=sessions[label]) for label in sorted(minutes)]
    else:
        width = int(period[:-1])
        result = []
        for start in (timestamp(day, 9, 30), timestamp(day, 13)):
            for end in range(start + width * MINUTE, start + 120 * MINUTE + 1, width * MINUTE):
                first = end - width * MINUTE
                children = tuple(first + i * MINUTE for i in range(1, width))
                auction = first == timestamp(day, 9, 30)
                if auction:
                    children = (first,) + children
                if end not in minutes or any(label not in minutes for label in children):
                    continue
                if any(sessions[label] != sessions[end] for label in children):
                    continue
                try:
                    item = build_rollup(start_ns=first, period_minutes=width,
                        history=tuple(minutes[label] for label in children), current=minutes[end],
                        include_opening_auction=auction)
                    result.append(dict(bar_document(item, period), source_session_id=sessions[end]))
                except ValueError:
                    continue
    return dict(available=True, source='CONFIRMED_CLICKHOUSE_1M', coverage_scope='CURRENT_TRADING_DAY', bars=result[-limit:])


def run_gateway(config):
    from realtime.split_runtime.service import backend, snapshot
    owner = ProcessOwner(Path(config['root']), 'gateway')
    pool = GatewayPool()
    from realtime.maintenance.preopen_reset import PreopenReset
    morning=PreopenReset('gateway',journal=owner.root/'preopen-reset-gateway.json')
    reader = backend(config)
    fatal = []
    @asynccontextmanager
    async def lifespan(app):
        from realtime.split_runtime.infra import AsyncLatestIO
        subscriber = ZmqLiveSubscriber((config['l1_output'], config['l2_output']),
            topics=('split.l1', 'split.l2'), high_watermark=4096)
        status_io=AsyncLatestIO(lambda key,value:snapshot(owner.root,'gateway',value) or 'CONFIRMED',
                               max_items=2,max_bytes=65536)
        stop = asyncio.Event()
        async def pump():
            from realtime.split_runtime.gateway_ipc import GatewayIpcPump
            cleaned = None
            last_report = 0
            def deliver(message):
                if morning.active:
                    morning.run(time.time_ns(),lambda epoch:pool.clean())
                    if not morning.allow_publication(message.payload,time.time_ns()):return
                lane = message.topic.split('.')[-1]
                if message.producer_replica_id != 'split-' + lane:
                    raise RuntimeError('unknown gateway IPC producer')
                if message.gap_start is not None:
                    pool.status(lane, False)
                value = message.payload
                if value['kind'] == 'status':
                    pool.status(lane, value['ready'], plan_verified=value.get('sdk_manifest_verified', False),
                                source_available=value.get('source_available', value['ready']),
                                source_timeline=value.get('source_timeline'))
                elif value['kind'] == 'data':
                    pool.publish(value['stream'], value['payload'],trace=value.get('timing'))
                else:
                    raise RuntimeError('invalid internal publication')
            def maintain():
                nonlocal cleaned, last_report
                if any(result!='CONFIRMED' for _,_,result in status_io.results()):
                    raise RuntimeError('gateway status persistence failed')
                now = time.time_ns()
                morning.run(now,lambda epoch:pool.clean())
                day = day_of(now)
                if now >= timestamp(day, 15, 40) and cleaned != day:
                    pool.clean(reason='DAILY_CLEANUP')
                    cleaned = day
                with pool.lock:
                    expired = [lane for lane, (ready, observed) in pool.lanes.items()
                               if ready and time.monotonic() - observed > 5]
                # Stale observer samples are runtime health, not source-time
                # evidence and cannot change the retained market payload.
                if time.monotonic() - last_report > 1:
                    value=dict(pid=__import__('os').getpid(), sampled_at_utc_ns=now,
                        manifest_sha256=config['manifest_sha256'], active_connections=pool.active,
                        preopen_reset=dict(morning.status),
                        book_send_hotpath=pool.hotpath_metrics(),book_wakeups=pool.book_wakeup_metrics(),latest_pool_bytes=pool.used_bytes,
                        book_wire_cache_bytes=pool.wire_cache_bytes,gateway_ipc=scheduler.metrics(),
                        book_population=pool.book_population_metrics(),
                        book_send_record_maxima=pool.hotpath_record_maxima(),
                        release=__import__('os').environ.get('DATA_PLATFORM_RELEASE', 'UNVERIFIED'))
                    if not status_io.offer('status',value):raise RuntimeError('gateway status budget exhausted')
                    last_report = time.monotonic()
            scheduler = GatewayIpcPump(subscriber, deliver, maintain)
            await scheduler.run(stop)
        task = asyncio.create_task(pump())
        def finished(completed):
            if not completed.cancelled() and completed.exception() is not None:
                fatal.append(type(completed.exception()).__name__)
                server.should_exit = True
        task.add_done_callback(finished)
        try:
            yield
        finally:
            stop.set()
            try:
                await task
            finally:
                subscriber.close()
                await asyncio.to_thread(status_io.close)
                if any(result!='CONFIRMED' for _,_,result in status_io.results()):
                    raise RuntimeError('gateway final status persistence failed')
                owner.close()
    app = create_app(pool=pool, l1_symbols=config['l1_symbols'], l2_symbols=config['l2_symbols'],
        identity_provider=TrustedIntranetIdentityProvider(), max_connections=config['max_connections'],
        restore=lambda *args, **kwargs: restore_bars(config, reader, *args, **kwargs), lifespan=lifespan)
    # Public exposure is via the existing approved ingress; no new all-interface listener.
    server = uvicorn.Server(uvicorn.Config(app, host='127.0.0.1', port=config['gateway_port'],
                                         workers=1, access_log=False, ws_max_size=8192,
                                         ws_max_queue=1, ws_ping_timeout=10))
    server.run()
    if fatal:
        raise RuntimeError('gateway IPC pump failed')
