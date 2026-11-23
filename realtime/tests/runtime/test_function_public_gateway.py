"""Role-specific function gateways; only local synthetic inputs."""
import json
from types import SimpleNamespace
from fastapi.testclient import TestClient
import pytest

from realtime.function_public_gateway import FunctionPool,make_app,make_config,load_config,render_unit
from realtime.original_public_gateway import OriginalLatest,make_app as raw_app
from realtime.tests.runtime.test_original_public_gateway import fact
from realtime.streaming.contracts import FeedKind


@pytest.mark.parametrize('role,port,required,forbidden',[
    ('l1_features',26011,'/ws/bars','/ws/l2-book'),
    ('l2_features',26022,'/ws/l2-book','/ws/bars')])
def test_function_routes_cannot_serve_raw_or_another_roles_business(role,port,required,forbidden):
    pool=FunctionPool(role)
    app=make_app(pool,l1_symbols=('600900.SH',),l2_symbols=('600900.SH',),max_connections=2)
    paths={r.path for r in app.routes}
    assert required in paths and forbidden not in paths
    assert '/ws/quote' not in paths and '/ws/poller/l2/order' not in paths
    assert '/api/v1/realtime/bars/history' in paths if role=='l1_features' else '/api/v1/realtime/bars/history' not in paths


def test_l2_function_config_cannot_initialize_clickhouse(tmp_path):
    split=dict(l1_output='ipc:///run/existing/l1.ipc',l2_output='ipc:///run/existing/l2.ipc',
        l1_symbols=['600900.SH'],l2_symbols=['600900.SH'],clickhouse_config='private.json',database='realtime')
    c=make_config(split,role='l2_features',max_connections=2)
    assert c['gateway_port']==26022 and c['listen_host']=='192.168.251.1'
    assert not set(c)&{'clickhouse_config','database','raw_endpoint','control_endpoint'}
    c['state_root']=str(tmp_path/'function-public-gateway-l2_features')
    p=tmp_path/'cfg.json';p.write_text(json.dumps(c));assert load_config(p)['role']=='l2_features'
    c['clickhouse_config']='forbidden';p.write_text(json.dumps(c))
    with pytest.raises(ValueError):load_config(p)


def test_l1_recovery_failure_does_not_affect_either_original_gateway():
    pool=FunctionPool('l1_features')
    calls=[]
    def broken(*a,**kw):calls.append(True);raise RuntimeError('ClickHouse failure')
    from realtime.split_runtime.protocol import timestamp
    from realtime.tests.runtime.test_l1_source_gateway import state
    pool.pool.status('l1',True,source_timeline=state(timestamp('2026-11-09',14),symbol='600900.SH'))
    app=make_app(pool,l1_symbols=('600900.SH',),l2_symbols=('600900.SH',),max_connections=1,
                 restore=broken,clock=lambda:timestamp('2026-11-09',14))
    with TestClient(app) as client:
        # Freeze only this application's session clock; no production clock change.
        response=client.get('/api/v1/realtime/bars/history?symbols=600900.SH')
        assert response.status_code==503 and calls
    for role,feed,route in (('l1',FeedKind.L1_TICK,'/ws/quote'),('l2',FeedKind.L2_ORDER,'/ws/poller/l2/order')):
        core=OriginalLatest(role=role,l1_symbols=('600900.SH',),l2_symbols=('600900.SH',))
        with pool.pool.lock:
            assert core.ingest(fact(feed),authorized=True)
            with TestClient(raw_app(core,max_connections=1)) as client:
                with client.websocket_connect(route+'?symbols=600900.SH') as ws:
                    assert ws.receive_json()['event_type']=='control.subscribed'
                    assert ws.receive_json()['event_type']=='raw.latest'


def test_function_ipc_ignores_original_l2_records_and_rejects_wrong_producer():
    pool=FunctionPool('l2_features')
    def message(payload,producer='split-l2'):
        return SimpleNamespace(topic='split.l2',producer_replica_id=producer,producer_boot_epoch='test-owner',gap_start=None,payload=payload)
    pool.deliver(message(dict(kind='data',stream='l2_order',payload={'symbol':'600900.SH'})))
    assert not pool.pool.values
    with pytest.raises(ValueError):pool.deliver(message(dict(kind='data',stream='l2_book',payload={}),producer='split-l1'))
    pool.deliver(message(dict(kind='data',stream='l2_book',payload=dict(symbol='600900.SH',quality='PARTIAL',bids=[],asks=[]))))
    assert len(pool.pool.values)==1


def test_two_function_units_have_no_lifecycle_dependency_on_originals_or_each_other():
    for role in ('l1_features','l2_features'):
        unit=render_unit(role=role,commit='a'*40,config='/etc/data-platform/realtime/'+role+'.json',user='data-platform')
        assert 'functionws-'+role+'.slice' in unit
        assert 'PartOf=' not in unit and 'BindsTo=' not in unit and 'Requires=' not in unit
        assert 'StateDirectory=data-platform/function-public-gateway-'+role in unit


def test_only_l1_function_uses_systemd_credential_without_changing_secret_permissions():
    args=dict(commit='a'*40,config='/etc/data-platform/realtime/public-l1-features.json',user='dp-realtime-qmt')
    l1=render_unit(role='l1_features',**args)
    assert 'LoadCredential=clickhouse.json:/etc/data-platform/hikyuu/clickhouse.json' in l1
    assert 'LoadCredential=' not in render_unit(role='l2_features',**args)
    with pytest.raises(ValueError):render_unit(role='l2_features',**args,clickhouse_credential='/etc/data-platform/hikyuu/clickhouse.json')
    with pytest.raises(ValueError):render_unit(role='l1_features',**args,clickhouse_credential='/etc/data-platform/../secret.json')
