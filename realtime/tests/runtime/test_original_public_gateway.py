"""Dedicated original gateway contracts; no production connection or SDK."""
import json
from dataclasses import replace
from hashlib import sha256
from pathlib import Path

from fastapi.testclient import TestClient
import pytest

from realtime.original_public_gateway import OriginalLatest, make_app, render_ingress, render_unit
from realtime.streaming.contracts import FeedKind, L2BookEvent
from realtime.tests.streaming.test_l2_book import _raw


def fact(feed=FeedKind.L2_ORDER,seq=1):
    event=None if feed is FeedKind.L1_TICK else L2BookEvent(event_time_ns=1794201000000000000,kind='quote')
    raw=_raw(seq,seq,feed,event)
    return replace(raw,symbol='600900.SH',raw_payload=json.dumps({'vendor_payload':{'time':1794201000000,'price':10,'volume':100}}).encode())


def core(role='l2'):return OriginalLatest(role=role,l1_symbols=('600900.SH',),l2_symbols=('600900.SH',))


def test_raw_projection_never_calls_fitter_bar_storage_or_derived_gateway(monkeypatch):
    import realtime.split_runtime.l2 as l2
    import realtime.split_runtime.l1_service as l1
    import realtime.split_runtime.gateway_service as gateway
    def failed(*args,**kwargs):raise RuntimeError('derived subsystem failed')
    monkeypatch.setattr(l2.L2Lane,'ingest',failed)
    monkeypatch.setattr(l1,'run_l1',failed)
    monkeypatch.setattr(gateway,'restore_bars',failed)
    value=core()
    assert value.ingest(fact(),authorized=True)
    with TestClient(make_app(value,max_connections=4)) as client:
        with client.websocket_connect('/ws/poller/l2/order?symbols=600900.SH') as ws:
            assert ws.receive_json()['event_type']=='control.subscribed'
            event=ws.receive_json()
            assert event['event_type']=='raw.latest' and event['payload']['records'][0]['volume']==100


@pytest.mark.parametrize('role',['l1','l2'])
def test_dedicated_application_has_only_its_own_original_routes_and_health(role):
    value=core(role);app=make_app(value,max_connections=4)
    routes={'/ws/poller/l1/quote','/ws/quote'} if role=='l1' else {'/ws/poller/l2/quote','/ws/poller/l2/order','/ws/poller/l2/transaction'}
    assert {r.path for r in app.routes}==routes|{'/health'}
    with TestClient(app) as client:
        for path in ('/ws/bars','/ws/l2-book','/api/v1/realtime/bars/history','/api/v1/quote/realtime'):
            assert client.get(path).status_code==404


def test_other_gateway_lock_queue_and_connection_limit_are_not_shared():
    from realtime.split_runtime.gateway import GatewayPool
    derived=GatewayPool();derived.active=50
    value=core()
    with derived.lock:
        assert value.ingest(fact(),authorized=True)
        with TestClient(make_app(value,max_connections=1)) as client:
            with client.websocket_connect('/ws/poller/l2/order?symbols=600900.SH') as ws:
                assert ws.receive_json()['event_type']=='control.subscribed'
                assert ws.receive_json()['event_type']=='raw.latest'


def test_unauthorized_or_bad_input_cannot_overwrite_a_known_latest_value():
    value=core();assert value.ingest(fact(),authorized=False) is False
    assert value.ingest(fact(),authorized=True)
    before=value.pool.current('l2_order',('600900.SH',),())
    bad=replace(fact(seq=2),raw_payload=b'not-json')
    assert value.ingest(bad,authorized=True) is False
    assert value.pool.current('l2_order',('600900.SH',),())==before
    assert value.ingest(fact(FeedKind.L2_TRANSACTION,3),authorized=True)


def test_1540_cleanup_only_clears_owned_latest_memory_and_can_accept_new_raw():
    from realtime.split_runtime.protocol import timestamp
    value=core();value.ingest(fact(),authorized=True)
    assert value.cleanup(timestamp('2026-11-09',15,39)) is False
    assert value.cleanup(timestamp('2026-11-09',15,40))
    assert not value.pool.values
    assert value.ingest(fact(seq=2),authorized=True)
    assert value.cleanup(timestamp('2026-11-09',15,41)) is False
    assert value.pool.values


def test_ingress_renderer_splits_l1_and_l2_to_two_exact_upstreams_only():
    originals=('/ws/quote','/ws/poller/l2/quote','/ws/poller/l2/order','/ws/poller/l2/transaction')
    blocks={p:'location = '+p+' {\n proxy_pass http://127.0.0.1:26290;\n proxy_read_timeout 3600s;\n}\n' for p in originals+('/ws/bars','/ws/l2-book')}
    old=''.join(blocks.values());new=render_ingress(old,l1_port=26291,l2_port=26292,expected_sha256=sha256(old.encode()).hexdigest())
    assert new.count('http://127.0.0.1:26291;')==1
    assert new.count('http://127.0.0.1:26292;')==3
    assert blocks['/ws/bars'] in new and blocks['/ws/l2-book'] in new
    with pytest.raises(ValueError):render_ingress(old,l1_port=26290,l2_port=26292,expected_sha256=sha256(old.encode()).hexdigest())
    with pytest.raises(ValueError):render_ingress(old,l1_port=26291,l2_port=26291,expected_sha256=sha256(old.encode()).hexdigest())
    with pytest.raises(ValueError):render_ingress(old+blocks['/ws/quote'],l1_port=26291,l2_port=26292,expected_sha256=sha256((old+blocks['/ws/quote']).encode()).hexdigest())


def test_units_have_distinct_resource_and_owner_boundaries():
    for role in ('l1','l2'):
        unit=render_unit(role=role,commit='a'*40,config='/etc/data-platform/realtime/original-public-'+role+'.json',user='data-platform')
        assert 'MemoryMax=256M' in unit and 'Slice=originalws-'+role+'.slice' in unit
        assert 'StateDirectory=data-platform/original-public-gateway-'+role in unit
        assert 'PartOf=' not in unit and 'BindsTo=' not in unit and 'Requires=' not in unit
        assert 'realtime.original_public_gateway' in unit and 'qmt-source.service' not in unit


def test_original_config_does_not_inherit_derived_credentials_or_endpoints(tmp_path):
    from realtime.original_public_gateway import make_config,load_config
    body=(Path(__file__).resolve().parents[1]/'fixtures/replay/sealed/subscription_parity_manifest.json').read_bytes()
    profile=dict(l1_symbols=['688525.SH'],l2_symbols=['688525.SH'])
    manifest=tmp_path/'source.json';manifest.write_bytes(body)
    split=dict(profile,raw_endpoint='ipc:///run/existing/raw.ipc',control_endpoint='ipc:///run/existing/control.ipc',
        source_manifest_path=str(manifest),source_manifest_sha256=sha256(body).hexdigest(),
        l1_output='BROKEN',l2_output='BROKEN',clickhouse_config='BROKEN',database='BROKEN')
    c=make_config(split,role='l2');c['state_root']=str(tmp_path/'original-public-gateway-l2')
    p=tmp_path/'original.json';p.write_text(json.dumps(c))
    assert load_config(p)['l2_symbols']==('688525.SH',)
    assert not set(c)&{'l1_output','l2_output','clickhouse_config','database'}
    c['l2_output']='should-not-be-read';p.write_text(json.dumps(c))
    with pytest.raises(ValueError,match='original-only'):load_config(p)


def test_config_cannot_expand_source_scope(tmp_path):
    from realtime.original_public_gateway import make_config,load_config
    body=(Path(__file__).resolve().parents[1]/'fixtures/replay/sealed/subscription_parity_manifest.json').read_bytes()
    manifest=tmp_path/'source.json';manifest.write_bytes(body)
    c=make_config(dict(raw_endpoint='ipc:///run/existing/raw.ipc',control_endpoint='ipc:///run/existing/control.ipc',
        source_manifest_path=str(manifest),source_manifest_sha256=sha256(body).hexdigest(),
        l1_symbols=['688525.SH','301551.SZ'],l2_symbols=['688525.SH']),role='l1')
    c['state_root']=str(tmp_path/'original-public-gateway-l1')
    p=tmp_path/'original.json';p.write_text(json.dumps(c))
    with pytest.raises(ValueError,match='cannot add'):load_config(p)


def test_twentyfive_clients_per_role_have_independent_connection_budgets():
    import asyncio,socket,time
    from threading import Thread
    import uvicorn,websockets
    values={role:core(role) for role in ('l1','l2')}
    values['l1'].ingest(fact(FeedKind.L1_TICK),authorized=True)
    values['l2'].ingest(fact(),authorized=True)
    listeners={};servers={};threads={};ports={}
    for role,value in values.items():
        listener=socket.socket();listener.bind(('127.0.0.1',0));ports[role]=listener.getsockname()[1];listeners[role]=listener
        server=uvicorn.Server(uvicorn.Config(make_app(value,max_connections=25),log_level='error',lifespan='off',ws='websockets'));servers[role]=server
        thread=Thread(target=server.run,kwargs={'sockets':[listener]},daemon=True);threads[role]=thread;thread.start()
    clients=[]
    async def verify():
        try:
            for role in ('l1','l2'):
                route='/ws/quote' if role=='l1' else '/ws/poller/l2/order'
                for _ in range(25):
                    ws=await websockets.connect(f'ws://127.0.0.1:{ports[role]}{route}?symbols=600900.SH',open_timeout=2)
                    clients.append(ws)
                    assert json.loads(await asyncio.wait_for(ws.recv(),2))['event_type']=='control.subscribed'
                    assert json.loads(await asyncio.wait_for(ws.recv(),2))['event_type']=='raw.latest'
            assert values['l1'].pool.active==25 and values['l2'].pool.active==25
            from websockets.exceptions import InvalidStatus
            with pytest.raises(InvalidStatus):
                async with websockets.connect(f'ws://127.0.0.1:{ports["l1"]}/ws/quote?symbols=600900.SH',open_timeout=2):pass
            assert values['l2'].ingest(fact(seq=2),authorized=True)
            event=json.loads(await asyncio.wait_for(clients[-1].recv(),2))
            assert event['payload']['native_callback_seq']==2
        finally:await asyncio.gather(*(ws.close() for ws in clients))
    try:
        deadline=time.monotonic()+3
        while not all(s.started for s in servers.values()) and time.monotonic()<deadline:time.sleep(.01)
        assert all(s.started for s in servers.values());asyncio.run(verify())
    finally:
        for server in servers.values():server.should_exit=True
        for thread in threads.values():thread.join(5)
        for listener in listeners.values():listener.close()
    assert all(not t.is_alive() for t in threads.values())


def test_l2_raw_lock_and_failures_cannot_block_l1_raw_delivery():
    l1,l2=core('l1'),core('l2')
    assert l1.pool.lock is not l2.pool.lock and l1.raw is not l2.raw
    l2.pool.active=25
    with l2.pool.lock:
        assert l1.ingest(fact(FeedKind.L1_TICK),authorized=True)
        with TestClient(make_app(l1,max_connections=1)) as client:
            with client.websocket_connect('/ws/quote?symbols=600900.SH') as ws:
                assert ws.receive_json()['event_type']=='control.subscribed'
                assert ws.receive_json()['event_type']=='raw.latest'
    assert not l2.ingest(replace(fact(),raw_payload=b'bad'),authorized=True)
    assert l1.stats['invalid']==0
    assert l1.ingest(fact(FeedKind.L2_ORDER),authorized=True) is False
    assert not l1.pool.current('l2_order',('600900.SH',),())


def test_pair_builder_keeps_two_ports_roots_and_total_connection_budget():
    from realtime.original_public_gateway import make_configs
    split=dict(raw_endpoint='ipc:///run/existing/raw.ipc',control_endpoint='ipc:///run/existing/control.ipc',
        source_manifest_path='/etc/existing.json',source_manifest_sha256='a'*64,l1_symbols=['600900.SH'],l2_symbols=['600900.SH'])
    configs=make_configs(split)
    assert configs['l1']['gateway_port']!=configs['l2']['gateway_port']
    assert configs['l1']['state_root']!=configs['l2']['state_root']
    assert configs['l1']['max_connections']+configs['l2']['max_connections']==50
    with pytest.raises(ValueError):make_configs(split,l1_port=26291,l2_port=26291)
    with pytest.raises(ValueError):make_configs(split,l1_connections=50,l2_connections=50)


def test_explicit_l1_url_is_an_exact_message_alias_without_another_feed_or_pool():
    value=core('l1');assert value.ingest(fact(FeedKind.L1_TICK),authorized=True)
    app=make_app(value,max_connections=2)
    with TestClient(app) as client:
        with client.websocket_connect('/ws/quote?symbols=600900.SH') as old:
            assert old.receive_json()['event_type']=='control.subscribed';before=old.receive_json()
            with client.websocket_connect('/ws/poller/l1/quote?symbols=600900.SH') as new:
                assert new.receive_json()['event_type']=='control.subscribed';after=new.receive_json()
                assert before['payload']==after['payload']
                assert before['event_id']==after['event_id']
                assert after['payload']['feed_kind']=='l1_tick' and after['payload']['selected_source']=='L1'
                assert len(value.pool.values)==1 and value.pool.active==2


def test_optional_compatibility_ingress_alias_is_also_routed_to_l1_only():
    paths=('/ws/quote','/ws/poller/l1/quote','/ws/poller/l2/quote','/ws/poller/l2/order','/ws/poller/l2/transaction')
    old=''.join('location = '+p+' { proxy_pass http://127.0.0.1:26290; }\n' for p in paths)
    result=render_ingress(old,l1_port=26291,l2_port=26292,expected_sha256=sha256(old.encode()).hexdigest())
    assert result.count('http://127.0.0.1:26291;')==2
    assert result.count('http://127.0.0.1:26292;')==3
