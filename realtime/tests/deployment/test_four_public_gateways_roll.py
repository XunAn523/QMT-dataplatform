from hashlib import sha256
import pytest
from deploy.realtime.linux.roll_four_public_gateways import render_compatibility,LIMITS


def text():
    paths=('/ws/quote','/ws/poller/l2/quote','/ws/poller/l2/order','/ws/poller/l2/transaction',
        '/ws/l2-book','/ws/bars','/api/v1/realtime/subscriptions','/api/v1/quote/realtime',
        '/api/v1/quote/realtime/batch','/api/v1/realtime/bars/history')
    blocks=''.join('location = '+p+' { proxy_pass http://127.0.0.1:26290; proxy_read_timeout 30s; }\n' for p in paths)
    return 'server {\nlisten 192.168.251.1:26001;\nlisten 127.0.0.1:26001;\n'+blocks+'location / { proxy_pass http://legacy_backend; }\nlocation = /ws/factor { proxy_pass http://factor; }\n}'


def test_cutover_preserves_loopback_legacy_auth_history_and_only_changes_reviewed_routes():
    old=text();new=render_compatibility(old,sha256(old.encode()).hexdigest())
    assert 'listen 192.168.251.1:26080;' in new and 'listen 127.0.0.1:26001;' in new
    assert 'listen 192.168.251.1:26001;' not in new
    assert 'location / { proxy_pass http://legacy_backend; }' in new
    assert 'location = /ws/factor { proxy_pass http://factor; }' in new
    assert new.count('http://192.168.251.1:26002;')==3
    assert sum(LIMITS.values())==50
    with pytest.raises(ValueError):render_compatibility(old,'0'*64)
    with pytest.raises(ValueError):render_compatibility(old+old,sha256((old+old).encode()).hexdigest())


def test_missing_or_duplicate_original_route_prevents_any_listener_handoff():
    for changed in (text().replace('/ws/quote','/ws/not-quote'),text()+'location = /ws/quote { proxy_pass http://old; }'):
        with pytest.raises(ValueError):render_compatibility(changed,sha256(changed.encode()).hexdigest())


def test_listener_probe_matches_reuseaddr_and_still_rejects_a_live_listener():
    import socket
    from deploy.realtime.linux.roll_four_public_gateways import listener_available
    with socket.socket() as server:
        if hasattr(socket,'SO_EXCLUSIVEADDRUSE'):
            server.setsockopt(socket.SOL_SOCKET,socket.SO_EXCLUSIVEADDRUSE,1)
        else:server.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        server.bind(('127.0.0.1',0));port=server.getsockname()[1];server.listen()
        assert not listener_available('127.0.0.1',port)
    assert listener_available('127.0.0.1',port)
