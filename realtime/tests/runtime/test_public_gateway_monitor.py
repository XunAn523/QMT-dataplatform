from copy import deepcopy
import pytest
from realtime.gateway_layout import PORTS,UNITS,INTRANET_HOST,observer_base_url
from realtime.public_gateway_monitor import collect,validate_marker


def fixture():
    marker=dict(schema='four-public-gateways.v1',host=INTRANET_HOST,ports=PORTS,
        components={u:'a'*40 for u in UNITS.values()})
    states={u:dict(ActiveState='active',MainPID=str(100+i),pythonpath='/opt/data-platform/releases/'+'a'*40)
        for i,u in enumerate(UNITS.values())}
    health={r:dict(role='ORIGINAL_'+r[:2].upper()+'_ONLY' if r.endswith('_raw') else r,
        pid=int(states[u]['MainPID']),release='a'*40,ready=True,max_connections=10,connections=0,pool_bytes=0)
        for r,u in UNITS.items()}
    return marker,states,health


def test_four_identities_are_independent_and_fail_closed_for_shared_pid_or_wrong_release():
    m,s,h=fixture();value=collect(m,state_reader=s.__getitem__,health_reader=h.__getitem__,phase='MARKET')
    assert all(value['checks'].values()) and value['market_correctness']=='UNVERIFIED'
    s[UNITS['l2_raw']]['MainPID']=s[UNITS['l1_raw']]['MainPID']
    assert not collect(m,state_reader=s.__getitem__,health_reader=h.__getitem__)['checks']['four_distinct_processes']
    m,s,h=fixture();h['l2_features']['release']='b'*40
    assert not collect(m,state_reader=s.__getitem__,health_reader=h.__getitem__)['checks']['l2_features_identity']


def test_postclose_no_book_ready_is_not_misreported_as_a_process_failure():
    m,s,h=fixture();h['l2_features']['ready']=False
    assert all(collect(m,state_reader=s.__getitem__,health_reader=h.__getitem__,phase='POSTCLOSE')['checks'].values())
    assert not collect(m,state_reader=s.__getitem__,health_reader=h.__getitem__,phase='MARKET')['checks']['l2_features_ready']
    h['l1_raw']['ready']=False
    assert not collect(m,state_reader=s.__getitem__,health_reader=h.__getitem__,phase='POSTCLOSE')['checks']['l1_raw_ready']


def test_health_failure_and_global_budget_are_explicit():
    m,s,h=fixture()
    def broken(role):raise TimeoutError()
    value=collect(m,state_reader=s.__getitem__,health_reader=broken)
    assert not all(value['checks'].values()) and set(value['errors'])==set(PORTS)
    h['l2_features']['max_connections']=25
    assert not collect(m,state_reader=s.__getitem__,health_reader=h.__getitem__)['checks']['total_connection_budget']


def test_registration_and_observer_map_do_not_accept_silent_role_port_changes():
    m,_,_=fixture();m=deepcopy(m);m['ports']['l2_raw']=26001
    with pytest.raises(ValueError):validate_marker(m)
    p=dict(gateway_layout='four-public-gateways.v1')
    for path,port in (('/ws/quote',26001),('/ws/poller/l1/quote',26001),('/ws/poller/l2/transaction',26002),('/ws/bars',26011),('/ws/l2-book',26022)):
        assert observer_base_url(p,path)==f'ws://{INTRANET_HOST}:{port}'
    assert observer_base_url(dict(base_url='ws://legacy:26001'),'/ws/bars')=='ws://legacy:26001'


def test_formal_original_probe_reads_registered_role_ports(tmp_path,monkeypatch):
    import json
    from types import SimpleNamespace
    from scripts.verify import monitor_realtime_production as monitor
    import realtime.public_gateway_monitor as public
    marker,_,_=fixture();p=tmp_path/'public.json';p.write_text(json.dumps(marker))
    monkeypatch.setattr(public,'MARKER',p);monkeypatch.setattr(monitor,'SPLIT_RELEASE_MARKER',p)
    commands=[]
    def run(args,**kw):commands.append(args);return SimpleNamespace(returncode=0)
    monkeypatch.setattr(monitor.subprocess,'run',run)
    assert monitor._original_poller_ws_ready()
    assert commands[0][-4:]==('--l1-port','26001','--l2-port','26002')
