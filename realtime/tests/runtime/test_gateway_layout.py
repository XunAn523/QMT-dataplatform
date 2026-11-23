import pytest

from realtime.gateway_layout import INTRANET_HOST,PORTS,ROUTES,listener_conflicts,validate_bind


def test_four_ports_are_exactly_the_user_allocation_and_originals_are_not_function_routes():
    assert PORTS=={'l1_raw':26001,'l2_raw':26002,'l1_features':26011,'l2_features':26022}
    assert not set(ROUTES['l1_raw']+ROUTES['l2_raw'])&set(ROUTES['l1_features']+ROUTES['l2_features'])
    assert ROUTES['l1_raw']==('/ws/poller/l1/quote','/ws/quote') and len(ROUTES['l2_raw'])==3


@pytest.mark.parametrize('role',list(PORTS))
def test_public_listener_cannot_silently_use_another_roles_port(role):
    assert validate_bind(role,INTRANET_HOST,PORTS[role])==(INTRANET_HOST,PORTS[role])
    other=next(p for p in PORTS.values() if p!=PORTS[role])
    with pytest.raises(ValueError):validate_bind(role,INTRANET_HOST,other)
    with pytest.raises(ValueError):validate_bind(role,'0.0.0.0',PORTS[role])


def test_loopback_legacy_26011_is_not_stopped_or_confused_with_the_public_bind():
    listener=dict(host='127.0.0.1',port=26011,unit='data-platform-realtime-legacy-api.service')
    assert listener_conflicts('l1_features',[listener])==[]
    assert listener['unit']=='data-platform-realtime-legacy-api.service'


@pytest.mark.parametrize('host',['0.0.0.0','::','*',INTRANET_HOST])
def test_wildcard_and_existing_public_nginx_bind_require_an_explicit_handoff(host):
    listener=dict(host=host,port=26001,unit='nginx.service')
    assert listener_conflicts('l1_raw',[listener])==[listener]
