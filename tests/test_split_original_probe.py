import pytest
from scripts.verify.probe_split_originals import validate,ROUTES

def test_new_raw_contract_and_legacy_contract_are_distinct():
    ack=dict(event_type='control.subscribed',contract_revision='split-realtime.v1')
    payload=dict(symbol='600900.SH',feed_kind='l2_order',records=[{'price':1}])
    assert validate(ROUTES[2],ack,dict(event_type='raw.latest',contract_revision='split-realtime.v1',payload=payload))=='LATEST_RECORD'
    with pytest.raises(ValueError):validate(ROUTES[2],{'type':'subscribed'},{})

def test_unavailable_is_explicit_and_never_a_market_correctness_claim():
    assert validate(ROUTES[0],dict(event_type='control.subscribed',contract_revision='split-realtime.v1'),
                    dict(event_type='unavailable'))=='EXPLICIT_UNAVAILABLE'


def test_original_probe_uses_two_explicit_ports_and_retains_legacy_single_port():
    from scripts.verify.probe_split_originals import route_port
    for route in ROUTES:
        assert route_port(route,26001)==26001
        assert route_port(route,26001,26001,26002)==(26001 if route=='/ws/quote' else 26002)
    with pytest.raises(ValueError):route_port(ROUTES[0],26001,26001,None)
    with pytest.raises(ValueError):route_port(ROUTES[0],26001,80,26002)
