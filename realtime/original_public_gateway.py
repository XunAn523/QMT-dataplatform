"""Opt-in original-only gateway connected directly to the existing raw IPC.

No SDK, fit engine, Bar worker, ClickHouse client, recovery query, WAL writer or
derived output IPC is initialized. Production activation is a separate action.
"""
from contextlib import asynccontextmanager
from hashlib import sha256
from pathlib import Path
import argparse
import asyncio
import json
import os
import re
import time

from realtime.split_runtime.protocol import RawLatest,day_of,timestamp
from realtime.gateway_layout import INTRANET_HOST,PORTS,L1_RAW_PATH,validate_bind

ORIGINALS={'/ws/quote':'l1_tick','/ws/poller/l2/quote':'l2_quote',
    '/ws/poller/l2/order':'l2_order','/ws/poller/l2/transaction':'l2_transaction'}
ROLE_ROUTES={role:{path:feed for path,feed in ORIGINALS.items() if (feed=='l1_tick')==(role=='l1')}
             for role in ('l1','l2')}
ROLE_ROUTES['l1'][L1_RAW_PATH]='l1_tick'


class OriginalLatest:
    """Only original data; ownership/locks/limits are never shared with derived apps."""
    def __init__(self,*,role,l1_symbols,l2_symbols):
        from realtime.split_runtime.gateway import GatewayPool
        if role not in ROLE_ROUTES:raise ValueError('explicit l1 or l2 role required')
        self.role=role
        self.l1,self.l2=tuple(l1_symbols),tuple(l2_symbols)
        self.pool=GatewayPool(max_entries=len(self.l1) if role=='l1' else 3*len(self.l2),max_bytes=16*1024**2)
        self.raw=RawLatest(self.l1 if role=='l1' else self.l2,max_bytes=8*1024**2)
        self.cleaned_day=None
        from realtime.maintenance.preopen_reset import PreopenReset
        self.morning=PreopenReset('raw-'+role)
        self.stats=dict(input=0,published=0,unauthorized=0,invalid=0,upstream_gaps=0,cleanups=0)

    def ingest(self,raw,*,authorized):
        self.stats['input']+=1
        if authorized is not True:
            self.stats['unauthorized']+=1;return False
        if self.morning.active:
            self.cleanup(time.time_ns())
            if not self.morning.allow_raw(raw,time.time_ns()):return False
        try:
            feed=raw.feed_kind.value
            allowed=self.l1 if feed=='l1_tick' else self.l2
            if feed not in ROLE_ROUTES[self.role].values() or raw.symbol not in allowed:raise ValueError('original role/scope')
            value=self.raw.accept(raw)
            if value is None:return False
            changed=self.pool.publish(feed,value)
            self.stats['published']+=int(changed)
            return changed
        except Exception:
            # One malformed original event does not invoke a derived recovery
            # path or destroy the last good value of another feed.
            self.stats['invalid']+=1;return False

    def cleanup(self,now_ns):
        def morning(epoch):
            handshake=getattr(self,'handshake',None)
            if handshake is not None:handshake.discard_pending()
            self.raw.clear();self.pool.clean();self.stats['cleanups']+=1
            return dict(raw_bytes=self.raw.bytes,pool_bytes=self.pool.used_bytes)
        reset=self.morning.run(now_ns,morning)
        day=day_of(now_ns)
        if now_ns<timestamp(day,15,40) or self.cleaned_day==day:return reset
        self.raw.clear();self.pool.clean();self.cleaned_day=day;self.stats['cleanups']+=1
        return True


def make_app(core,*,max_connections=25,lifespan=None):
    from realtime.split_runtime.gateway import create_app
    from realtime.ws_gateway.security import TrustedIntranetIdentityProvider
    app=create_app(pool=core.pool,l1_symbols=core.l1,l2_symbols=core.l2,
        identity_provider=TrustedIntranetIdentityProvider(),max_connections=max_connections,lifespan=lifespan)
    if core.role=='l1':
        # One endpoint and one latest pool: the explicit L1 URL adds no source
        # subscription, unit conversion, second SDK, or alternate message shape.
        endpoint=next(r.endpoint for r in app.routes if r.path=='/ws/quote')
        app.add_api_websocket_route(L1_RAW_PATH,endpoint,name='original_l1_quote')
    # Keep the existing URL/ACK/payload/authentication contract, not the derived
    # application's HTTP/recovery or Book/Bar execution surface.
    app.router.routes[:]=[r for r in app.routes if r.path in ROLE_ROUTES[core.role]]
    @app.get('/health')
    async def health():
        with core.pool.lock:
            lanes={k:bool(ready and time.monotonic()-at<=5) for k,(ready,at) in core.pool.lanes.items()}
            return dict(role='ORIGINAL_'+core.role.upper()+'_ONLY',pid=os.getpid(),release=os.environ.get('DATA_PLATFORM_RELEASE','UNVERIFIED'),
                        ready=lanes.get(core.role,False),lanes=lanes,stats=dict(core.stats),
                        connections=core.pool.active,pool_bytes=core.pool.used_bytes,
                        max_connections=max_connections,pending_callback_bytes=core.raw.bytes,
                        preopen_reset=dict(core.morning.status),
                        control=getattr(core,'control_metrics',lambda:{})(),contract_revision='split-realtime.v1')
    return app


def make_config(split,*,role,port=None,max_connections=25,listen_host=INTRANET_HOST):
    """Copy only existing source identity, never derived settings/credentials."""
    if role not in ROLE_ROUTES:raise ValueError('explicit role required')
    port=PORTS[role+'_raw'] if port is None else port
    validate_bind(role+'_raw',listen_host,port)
    return dict(schema='original-public-gateway.v3',role=role,listen_host=listen_host,raw_endpoint=split['raw_endpoint'],
        control_endpoint=split['control_endpoint'],source_manifest_path=split['source_manifest_path'],
        source_manifest_sha256=split['source_manifest_sha256'],l1_symbols=list(split['l1_symbols']),
        l2_symbols=list(split['l2_symbols']),gateway_port=port,max_connections=max_connections,
        state_root='/var/lib/data-platform/original-public-gateway-'+role)


def make_configs(split,*,l1_port=26001,l2_port=26002,l1_connections=25,l2_connections=25,listen_host=INTRANET_HOST):
    if (l1_port==l2_port or any(type(p) is not int or not 1024<=p<=65535 or p==26290 for p in (l1_port,l2_port))
            or any(type(n) is not int or n<1 for n in (l1_connections,l2_connections))
            or l1_connections+l2_connections>50):raise ValueError('distinct ports and total <=50 connection budget required')
    return {role:make_config(split,role=role,port=port,max_connections=count,listen_host=listen_host)
            for role,port,count in (('l1',l1_port,l1_connections),('l2',l2_port,l2_connections))}


def load_config(path):
    body=Path(path).read_bytes()
    if len(body)>65536:raise ValueError('original config budget')
    c=json.loads(body)
    required={'schema','role','listen_host','raw_endpoint','control_endpoint','source_manifest_path','source_manifest_sha256',
              'l1_symbols','l2_symbols','gateway_port','max_connections','state_root'}
    if (set(c)!=required or c['schema']!='original-public-gateway.v3' or c.get('role') not in ROLE_ROUTES):
        raise ValueError('role-specific original-only config required')
    validate_bind(c['role']+'_raw',c['listen_host'],c['gateway_port'])
    from realtime.runtime.business_source_service import _local_ipc
    if not all(_local_ipc(c[k]) for k in ('raw_endpoint','control_endpoint')) or c['raw_endpoint']==c['control_endpoint']:
        raise ValueError('existing distinct local source endpoints required')
    for lane in ('l1_symbols','l2_symbols'):
        values=c[lane]
        if (not isinstance(values,list) or not 1<=len(values)<=100 or len(set(values))!=len(values)
                or any(not isinstance(v,str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)',v) for v in values)):
            raise ValueError('bounded original symbols required')
        c[lane]=tuple(values)
    # Feed scopes are independent; the pinned SDK manifest checks each lane.
    if (type(c['gateway_port']) is not int or not 1024<=c['gateway_port']<=65535 or c['gateway_port']==26290
            or type(c['max_connections']) is not int or not 1<=c['max_connections']<=50):
        raise ValueError('separate bounded listener required')
    root=Path(c['state_root'])
    if not root.is_absolute() or root.name!='original-public-gateway-'+c['role']:raise ValueError('role-specific state root required')
    manifest=Path(c['source_manifest_path'])
    if not re.fullmatch('[0-9a-f]{64}',c['source_manifest_sha256']):raise ValueError('pinned source manifest required')
    if manifest.stat().st_size>65536 or sha256(manifest.read_bytes()).hexdigest()!=c['source_manifest_sha256']:
        raise ValueError('existing source manifest mismatch')
    from realtime.poller_owner.replay_callback_adapter import load_subscription_parity_manifest
    lanes={r['lane']:set(r['symbols']) for r in load_subscription_parity_manifest(manifest)['subscriptions']}
    if lanes.get('l1tick')!=set(c['l1_symbols']) or any(lanes.get(k)!=set(c['l2_symbols']) for k in ('l2quote','l2order','l2transaction')):
        raise ValueError('original gateway cannot add upstream subscriptions')
    return c


def run_gateway(c):
    import fcntl
    import uvicorn
    from realtime.runtime.zmq_live_bus import ZmqLiveSubscriber
    from realtime.runtime.business_source_relay import lane_topics
    from realtime.runtime.live_stages import _decode_raw_live_message,_transport_gap
    from realtime.runtime.shared_source_control import SharedSourceControlConsumer,TOPIC
    from realtime.runtime.source_epoch_fence import SourceEpochFence
    from realtime.split_runtime.l1_startup_handshake import L1StartupHandshake
    root=Path(c['state_root'])
    if root.is_symlink() or any(p.is_symlink() for p in root.parents):raise ValueError('state symlink refused')
    root.mkdir(parents=True,exist_ok=True,mode=0o700)
    with (root/'owner.lock').open('a+b') as owner:
        fcntl.flock(owner,fcntl.LOCK_EX|fcntl.LOCK_NB)
        core=OriginalLatest(role=c['role'],l1_symbols=c['l1_symbols'],l2_symbols=c['l2_symbols'])
        core.morning.journal=root/'preopen-reset.json'
        fatal=[]
        @asynccontextmanager
        async def lifespan(app):
            # Separate SUB sockets: no connection to split.l1/split.l2. A stalled
            # subscriber can lose its own PUB messages; it never requests replay
            # or changes/backpressures the single SDK owner.
            raw=ZmqLiveSubscriber((c['raw_endpoint'],),topics=lane_topics(c['role'].upper(),shard_index=0),
                                  high_watermark=1024,observe_receive_time=True)
            control=ZmqLiveSubscriber((c['control_endpoint'],),topics=(TOPIC,),high_watermark=64)
            fence=SourceEpochFence(symbols=core.l1 if core.role=='l1' else core.l2,timeout_ns=3_000_000_000)
            controls=SharedSourceControlConsumer(control,fence=fence,expected_replica='qmt-source-control',
                                                 expected_manifest_sha256=c['source_manifest_sha256'])
            core.control_metrics=controls.diagnostics
            def reject(*args):core.stats['unauthorized']+=1
            def forward(message,fact,received):
                if _transport_gap(message,fact) is not None:core.stats['upstream_gaps']+=1
                core.ingest(fact,authorized=True)
            handshake=L1StartupHandshake(fence,controls,forward=forward,reject=reject)
            core.handshake=handshake
            stop=asyncio.Event()
            async def pump():
                while not stop.is_set():
                    controls.pump(now_ns=time.monotonic_ns(),max_messages=64,timeout_ms=0)
                    handshake.pump();began=time.monotonic_ns();count=0
                    for message in raw.iter_poll(max_messages=64,timeout_ms=0):
                        try:
                            fact=_decode_raw_live_message(message)
                            size=len(getattr(fact,'raw_payload',b''))+4096
                            handshake.receive(message,fact,time.time_ns(),size=size)
                        except Exception:core.stats['invalid']+=1
                        count+=1
                        if time.monotonic_ns()-began>=1_000_000:break
                    available=controls.manifest_verified and fence.transport_available(now_ns=time.monotonic_ns())
                    core.pool.status(core.role,available,plan_verified=controls.manifest_verified,source_available=available)
                    core.cleanup(time.time_ns())
                    await asyncio.sleep(0 if count else .001)
            task=asyncio.create_task(pump())
            def finished(t):
                if not t.cancelled() and t.exception() is not None:
                    fatal.append(type(t.exception()).__name__);server.should_exit=True
            task.add_done_callback(finished)
            try:yield
            finally:
                stop.set()
                try:await task
                finally:handshake.close();raw.close();control.close()
        app=make_app(core,max_connections=c['max_connections'],lifespan=lifespan)
        server=uvicorn.Server(uvicorn.Config(app,host=c['listen_host'],port=c['gateway_port'],workers=1,
            access_log=False,ws_max_size=8192,ws_max_queue=1,ws_ping_timeout=10))
        server.run()
        if fatal:raise RuntimeError('original gateway upstream reader failed')


def render_ingress(text,*,l1_port,l2_port,expected_sha256):
    """Four exact locations only. Return a candidate; never reload nginx here."""
    if sha256(text.encode()).hexdigest()!=expected_sha256:raise ValueError('ingress changed since review')
    if l1_port==l2_port or any(type(p) is not int or not 1024<=p<=65535 or p==26290 for p in (l1_port,l2_port)):
        raise ValueError('two distinct dedicated ports required')
    output=text
    paths=list(ORIGINALS)
    if re.search(r'location\s*=\s*'+re.escape(L1_RAW_PATH)+r'\s*\{',output):paths.append(L1_RAW_PATH)
    for path in paths:
        port=l1_port if path in ROLE_ROUTES['l1'] else l2_port
        pattern=r'(location\s*=\s*'+re.escape(path)+r'\s*\{)([^{}]*)(\})'
        matches=list(re.finditer(pattern,output))
        if len(matches)!=1:raise ValueError('exact original location missing or duplicated')
        match=matches[0];body=match.group(2)
        if len(re.findall(r'\bproxy_pass\s+[^;]+;',body))!=1:raise ValueError('one reviewed upstream required')
        changed=re.sub(r'\bproxy_pass\s+[^;]+;','proxy_pass http://127.0.0.1:'+str(port)+';',body)
        output=output[:match.start(2)]+changed+output[match.end(2):]
    return output


def render_unit(*,role,commit,config,user):
    if role not in ROLE_ROUTES:raise ValueError('role-specific unit required')
    if not re.fullmatch('[0-9a-f]{40}',commit) or not re.fullmatch('[a-z_][a-z0-9_-]*',user):raise ValueError('fixed commit/user required')
    if not re.fullmatch(r'/etc/data-platform/realtime/[a-z0-9.-]+\.json',config):raise ValueError('pinned config path required')
    release='/opt/data-platform/releases/'+commit
    return ('[Unit]\nDescription=Dedicated original '+role+' latest WS\nAfter=network.target\nStartLimitIntervalSec=900\nStartLimitBurst=3\n'
        '[Service]\nType=simple\nUser='+user+'\nWorkingDirectory='+release+'\nEnvironment=PYTHONPATH='+release+
        '\nEnvironment=DATA_PLATFORM_RELEASE='+commit+'\nEnvironment=DATA_PLATFORM_ORIGINAL_ROLE='+role+'\nEnvironment=PYTHONDONTWRITEBYTECODE=1\nExecStart=/opt/data-platform/venv-realtime-core/bin/python -m realtime.original_public_gateway --execute --config '+config+
        '\nRestart=on-failure\nRestartSec=5\nSlice=originalws-'+role+'.slice\nCPUWeight=1000\nCPUQuota=100%\nMemoryHigh=192M\nMemoryMax=256M\nTasksMax=64\n'
        'NoNewPrivileges=true\nProtectSystem=strict\nProtectHome=true\nPrivateTmp=true\nStateDirectory=data-platform/original-public-gateway-'+role+'\nStateDirectoryMode=0700\nUMask=0077\n'
        '[Install]\nWantedBy=multi-user.target\n')


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config',type=Path,required=True);parser.add_argument('--execute',action='store_true')
    args=parser.parse_args(argv);c=load_config(args.config)
    if os.environ.get('DATA_PLATFORM_ORIGINAL_ROLE',c['role'])!=c['role']:raise ValueError('unit/config role mismatch')
    if not args.execute:
        print(json.dumps(dict(mode='DRY_RUN_NO_NETWORK',role=c['role'],host=c['listen_host'],port=c['gateway_port'],l1=len(c['l1_symbols']),l2=len(c['l2_symbols']),upstream_unchanged=True)));return 0
    run_gateway(c);return 0


if __name__=='__main__':raise SystemExit(main())
