"""Opt-in, separate L1 and L2 function senders; never used by original WS."""
from contextlib import asynccontextmanager
from pathlib import Path
import argparse,asyncio,json,os,re,time

from realtime.gateway_layout import INTRANET_HOST,PORTS,ROUTES,validate_bind
from realtime.split_runtime.gateway import GatewayPool,create_app
from realtime.split_runtime.protocol import day_of,timestamp
from realtime.ws_gateway.security import TrustedIntranetIdentityProvider
from realtime.split_runtime.hotpath import BOOT_ID

ROLES=('l1_features','l2_features')
META_ROUTES={'/api/v1/realtime/subscriptions','/api/realtime/subscriptions'}


class FunctionPool:
    def __init__(self,role):
        if role not in ROLES:raise ValueError('explicit function role required')
        self.role=role;self.lane=role[:2];self.pool=GatewayPool();self.cleaned_day=None
        from realtime.maintenance.preopen_reset import PreopenReset
        self.morning=PreopenReset(role)
        self.stats=dict(received=0,published=0,ignored_raw_l2=0)
        self.observation_stale={}
        self._input_cache_epoch=None
        self.gc_observer=None
        self.activity=None
        self.health_cache=None;self._health_due=0
        self.replay_cache=None
        from realtime.split_runtime.book_epoch import BookEpochFence
        self.book_epoch_fence=BookEpochFence() if self.lane=='l2' else None
        if self.lane=='l2':
            from realtime.split_runtime.gc_observation import process_observer
            self.gc_observer=process_observer()
            from realtime.split_runtime.blocking_observation import ActivityRecorder
            self.activity=ActivityRecorder(gc=self.gc_observer)
            self.pool.activity=self.activity;self.pool.gc_observer=self.gc_observer

    def deliver(self,message):
        if message.topic!='split.'+self.lane or message.producer_replica_id!='split-'+self.lane:
            raise ValueError('wrong function producer')
        self.stats['received']+=1
        if self.morning.active:
            now=time.time_ns();epoch=self.morning.cutoff(now)
            # Full lane/TTL maintenance already runs every bounded pump turn.
            # Keep the atomic 08:50 input barrier without scanning it per Book.
            if epoch!=self._input_cache_epoch:
                self.maintain();self._input_cache_epoch=epoch
            if not self.morning.allow_publication(message.payload,now):return
        value=message.payload
        if self.book_epoch_fence is not None:
            epoch=value.get('book_runtime_epoch') if value.get('kind')=='status' else value.get('payload',{}).get('book_epoch')
            decision=self.book_epoch_fence.observe(epoch,message.producer_boot_epoch)
            if decision=='REJECTED':return
            if decision=='RESET':self.clear_pool(reason='BOOK_OWNER_REPLACED')
        if message.gap_start is not None:self.pool.status(self.lane,False)
        if value['kind']=='status':
            self.pool.status(self.lane,value['ready'],plan_verified=value.get('sdk_manifest_verified',False),
                             source_available=value.get('source_available',value['ready']),
                             source_timeline=value.get('source_timeline'))
        elif value['kind']=='data':
            stream=value['stream'];allowed=('l1_tick','bars') if self.lane=='l1' else ('l2_book',)
            if self.lane=='l2' and stream in ('l2_quote','l2_order','l2_transaction'):
                self.stats['ignored_raw_l2']+=1;return
            if stream not in allowed:raise ValueError('wrong function stream')
            self.pool.publish(stream,value['payload'],trace=value.get('timing'),
                received_mono_ns=getattr(message,'received_mono_ns',None),
                prepared=getattr(message,'prepared_book',None),
                readiness_observed_mono_ns=getattr(message,'readiness_observed_mono_ns',None),
                decode_completed_mono_ns=getattr(message,'decode_completed_mono_ns',None),
                receive_observation=getattr(message,'decode_observation',None));self.stats['published']+=1
        else:raise ValueError('invalid function publication')

    def maintain(self):
        now=time.time_ns();day=day_of(now)
        self.morning.run(now,lambda epoch:self.clear_pool())
        if now>=timestamp(day,15,40) and self.cleaned_day!=day:
            self.clear_pool(reason='DAILY_CLEANUP');self.cleaned_day=day
        with self.pool.lock:
            expired=[lane for lane,(ready,observed) in self.pool.lanes.items() if ready and time.monotonic()-observed>5]
        self.observation_stale={lane:True for lane in expired}
        if self.health_cache is not None and time.monotonic()>=self._health_due:
            self.health_cache.offer(health_snapshot(self,self.health_connections,compact=True))
            self._health_due=time.monotonic()+1

    def clear_pool(self,reason='CACHE_RESET'):
        self.pool.clean(reason=reason)
        if self.replay_cache is not None:self.replay_cache.clear()


def health_snapshot(core,max_connections,*,compact=False):
    diagnostics=dict(book_send_hotpath=core.pool.hotpath_metrics(),
        l1_source_session=core.pool.l1_session_state(),observation_stale=dict(core.observation_stale),
        book_population=core.pool.book_population_metrics(),gateway_ipc=dict(getattr(core,'ipc_metrics',lambda:{})()))
    if core.book_epoch_fence is not None:diagnostics['volatile_book_owner']=core.book_epoch_fence.metrics()
    if compact:
        # pack() freezes these bounded primitives immediately on the same loop;
        # expensive JSON/base64 formatting belongs to the private child.
        with core.pool.lock:
            diagnostics['book_send_attribution']=core.pool._precise.metrics(copy=False)
            diagnostics['_raw_book_maxima']=core.pool._precise.maxima
    else:
        diagnostics.update(book_send_attribution=core.pool.precise_metrics(),
            book_send_attribution_maxima=core.pool.precise_maxima_wire())
    if core.activity is not None:diagnostics['blocking_observation']=core.pool.blocking_metrics()
    if core.gc_observer is not None:
        diagnostics['gc_observation']=dict(process=core.gc_observer.snapshot(),
            current_thread=core.gc_observer.thread_snapshot(),omitted_threads=core.gc_observer.thread_omitted,
            meaning='process_overlap_is_correlation_not_scheduler_causation')
    with core.pool.lock:
        ready,seen=core.pool.lanes.get(core.lane,(False,0))
        return dict(role=core.role,pid=os.getpid(),release=os.environ.get('DATA_PLATFORM_RELEASE','UNVERIFIED'),
            boot_id=BOOT_ID,observed_mono_ns=time.monotonic_ns(),
            ready=bool(ready and time.monotonic()-seen<=5),connections=core.pool.active,
            max_connections=max_connections,pool_bytes=core.pool.used_bytes,stats=dict(core.stats),
            preopen_reset=dict(core.morning.status),**diagnostics,contract_revision='split-realtime.v1')


def make_app(core,*,l1_symbols,l2_symbols,max_connections,restore=None,lifespan=None,clock=time.time_ns):
    if core.lane=='l2' and restore is not None:raise ValueError('L2 function gateway must not initialize Bar recovery')
    app=create_app(pool=core.pool,l1_symbols=l1_symbols,l2_symbols=l2_symbols,
        identity_provider=TrustedIntranetIdentityProvider(),max_connections=max_connections,
        restore=restore,lifespan=lifespan,clock=clock)
    if core.activity is not None:
        from realtime.split_runtime.blocking_observation import ObservedHttp
        app.add_middleware(ObservedHttp,activity=core.activity)
    app.router.routes[:]=[r for r in app.routes if r.path in ROUTES[core.role]]
    @app.get('/health')
    async def health():
        if core.health_cache is not None:
            from fastapi.responses import Response,JSONResponse
            snapshot=core.health_cache.response()
            if snapshot is None:return JSONResponse(dict(error='diagnostic_snapshot_unavailable_or_stale'),status_code=503)
            body,age=snapshot
            return Response(body,media_type='application/json',headers={'X-Health-Snapshot-Age-Ns':str(age)})
        return health_snapshot(core,max_connections)
    async def subscriptions():
        from fastapi import HTTPException
        with core.pool.lock:
            verified,seen=core.pool.plans.get(core.lane,(False,0))
            if not verified or time.monotonic()-seen>5:raise HTTPException(503,'SDK manifest unverified')
        return dict(l1=sorted(l1_symbols),l2=sorted(l2_symbols))
    for path in META_ROUTES:app.add_api_route(path,subscriptions,methods=['GET'])
    return app


def make_config(split,*,role,max_connections):
    if role not in ROLES or type(max_connections) is not int or not 1<=max_connections<=50:
        raise ValueError('explicit role connection budget required')
    c=dict(schema='function-public-gateway.v1',role=role,listen_host=INTRANET_HOST,gateway_port=PORTS[role],
        input_endpoint=split[role[:2]+'_output'],l1_symbols=list(split['l1_symbols']),l2_symbols=list(split['l2_symbols']),
        max_connections=max_connections,state_root='/var/lib/data-platform/function-public-gateway-'+role)
    if role=='l1_features':c.update(clickhouse_config=split['clickhouse_config'],database=split['database'])
    return c


def load_config(path):
    body=Path(path).read_bytes()
    if len(body)>65536:raise ValueError('function config budget')
    c=json.loads(body);role=c.get('role')
    if role not in ROLES:raise ValueError('explicit function role required')
    required={'schema','role','listen_host','gateway_port','input_endpoint','l1_symbols','l2_symbols','max_connections','state_root'}
    if role=='l1_features':required|={'clickhouse_config','database'}
    if set(c)!=required or c['schema']!='function-public-gateway.v1':raise ValueError('isolated function config required')
    validate_bind(role,c['listen_host'],c['gateway_port'])
    from realtime.runtime.business_source_service import _local_ipc
    if not _local_ipc(c['input_endpoint']):raise ValueError('existing local business output required')
    for lane in ('l1_symbols','l2_symbols'):
        values=c[lane]
        if (not isinstance(values,list) or not 1<=len(values)<=100 or len(set(values))!=len(values)
                or any(not isinstance(s,str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)',s) for s in values)):
            raise ValueError('bounded function symbols required')
        c[lane]=tuple(values)
    # L2 may contain symbols absent from L1; each role serves its own scope.
    if type(c['max_connections']) is not int or not 1<=c['max_connections']<=50:raise ValueError('bounded function connections required')
    root=Path(c['state_root'])
    if not root.is_absolute() or root.name!='function-public-gateway-'+role:raise ValueError('separate role owner root required')
    if role=='l1_features':
        from realtime.intraday_quote_bars.clickhouse_schema import validate_database
        validate_database(c['database'])
        if not Path(c['clickhouse_config']).is_absolute():raise ValueError('explicit local credential path required')
    return c


def run_gateway(c):
    import fcntl,uvicorn
    from realtime.runtime.zmq_live_bus import ZmqLiveSubscriber
    from realtime.split_runtime.gateway_ipc import GatewayIpcPump, L2BookSubscriber
    core=FunctionPool(c['role']);restore=None
    if core.lane=='l1':
        from realtime.split_runtime.service import backend
        from realtime.split_runtime.gateway_service import restore_bars
        reader=backend(c);restore=lambda *a,**kw:restore_bars(c,reader,*a,**kw)
    root=Path(c['state_root'])
    if root.is_symlink() or any(p.is_symlink() for p in root.parents):raise ValueError('owner symlink refused')
    root.mkdir(parents=True,exist_ok=True,mode=0o700)
    with (root/'owner.lock').open('a+b') as owner:
        fcntl.flock(owner,fcntl.LOCK_EX|fcntl.LOCK_NB);fatal=[]
        core.morning.journal=root/'preopen-reset.json'
        @asynccontextmanager
        async def lifespan(app):
            if core.lane=='l2':
                from realtime.split_runtime.gateway_health import GatewayHealthCache
                core.health_cache=GatewayHealthCache(root);core.health_connections=c['max_connections']
            reader=L2BookSubscriber if core.lane=='l2' else ZmqLiveSubscriber
            options={}
            from realtime.split_runtime.book_slot_transport import ENV as SLOT_ENV
            slot_mode=os.environ.get(SLOT_ENV,'disabled')
            if slot_mode not in ('disabled','v1'):raise ValueError('invalid latest slot IPC mode')
            if core.lane=='l2' and slot_mode=='v1':
                from realtime.split_runtime.book_slot_transport import LatestSlotSubscriber
                reader=LatestSlotSubscriber;options['symbols']=tuple(c['l2_symbols'])
            subscriber=reader((c['input_endpoint'],),topics=('split.'+core.lane,),high_watermark=1024,
                                         observe_receive_time=True,**options)
            core.replay_cache=getattr(subscriber,'book_replay_cache',None)
            if core.activity is not None:subscriber.activity=core.activity
            stop=asyncio.Event();scheduler=GatewayIpcPump(subscriber,core.deliver,core.maintain)
            core.ipc_metrics=scheduler.metrics
            task=asyncio.create_task(scheduler.run(stop))
            def finished(t):
                if not t.cancelled() and t.exception() is not None:fatal.append(type(t.exception()).__name__);server.should_exit=True
            task.add_done_callback(finished)
            try:yield
            finally:
                stop.set()
                try:await task
                finally:
                    subscriber.close()
                    if core.health_cache is not None:core.health_cache.close()
        app=make_app(core,l1_symbols=c['l1_symbols'],l2_symbols=c['l2_symbols'],max_connections=c['max_connections'],restore=restore,lifespan=lifespan)
        server=uvicorn.Server(uvicorn.Config(app,host=c['listen_host'],port=c['gateway_port'],workers=1,
            access_log=False,ws_max_size=8192,ws_max_queue=1,ws_ping_timeout=10));server.run()
        if fatal:raise RuntimeError('function gateway reader failed')


def render_unit(*,role,commit,config,user,clickhouse_credential=None):
    if (role not in ROLES or not re.fullmatch('[0-9a-f]{40}',commit)
            or not re.fullmatch('[a-z_][a-z0-9_-]*',user)
            or not re.fullmatch(r'/etc/data-platform/realtime/[a-z0-9_.-]+\.json',config)):
        raise ValueError('pinned isolated function unit required')
    release='/opt/data-platform/releases/'+commit
    credential=''
    if role=='l1_features':
        source=clickhouse_credential or '/etc/data-platform/hikyuu/clickhouse.json'
        if (not re.fullmatch(r'/etc/data-platform/[a-zA-Z0-9_./-]+\.json',source)
                or '..' in Path(source).parts):raise ValueError('explicit existing ClickHouse credential required')
        credential='\nLoadCredential=clickhouse.json:'+source
    elif clickhouse_credential is not None:raise ValueError('L2 gateway cannot receive ClickHouse credentials')
    return ('[Unit]\nDescription=Dedicated '+role+' public gateway\nAfter=network.target\nStartLimitIntervalSec=900\nStartLimitBurst=3\n'
        '[Service]\nUser='+user+'\nWorkingDirectory='+release+'\nEnvironment=PYTHONPATH='+release+'\nEnvironment=DATA_PLATFORM_RELEASE='+commit+
        '\nEnvironment=PYTHONDONTWRITEBYTECODE=1'+credential+'\nExecStart=/opt/data-platform/venv-realtime-core/bin/python -m realtime.function_public_gateway --execute --config '+config+
        '\nRestart=on-failure\nRestartSec=5\nSlice=functionws-'+role+'.slice\nCPUWeight=100\nCPUQuota=100%\nMemoryHigh=384M\nMemoryMax=512M\nTasksMax=64\n'
        'NoNewPrivileges=true\nProtectSystem=strict\nProtectHome=true\nPrivateTmp=true\nStateDirectory=data-platform/function-public-gateway-'+role+
        '\nStateDirectoryMode=0700\nUMask=0077\n[Install]\nWantedBy=multi-user.target\n')


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--config',type=Path,required=True)
    parser.add_argument('--execute',action='store_true');args=parser.parse_args(argv);c=load_config(args.config)
    if not args.execute:
        print(json.dumps(dict(mode='DRY_RUN_NO_NETWORK',role=c['role'],host=c['listen_host'],port=c['gateway_port'])));return 0
    run_gateway(c);return 0


if __name__=='__main__':raise SystemExit(main())
