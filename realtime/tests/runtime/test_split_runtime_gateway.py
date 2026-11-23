from contextlib import ExitStack

from fastapi.testclient import TestClient

from realtime.split_runtime.gateway import GatewayPool, create_app
from realtime.split_runtime.protocol import timestamp
from realtime.ws_gateway.security import TrustedIntranetIdentityProvider
from realtime.tests.runtime.test_l1_source_gateway import state


def app(pool, **kwargs):
    return create_app(pool=pool, l1_symbols=('600900.SH', '301551.SZ'), l2_symbols=('600900.SH',),
        identity_provider=TrustedIntranetIdentityProvider(), clock=lambda: timestamp('2026-11-02', 13, 5), **kwargs)


def test_url_subscription_mixed_symbols_and_latest_book_without_subscribe_message():
    pool = GatewayPool()
    pool.publish('l2_book', dict(symbol='600900.SH', quality='COMPLETE', quality_reasons=[],
                               bids=[{'price': 10, 'quantity': 100}], asks=[]))
    pool.status('l2', True)
    with TestClient(app(pool)) as client:
        with client.websocket_connect('/ws/l2-book?symbols=600900.SH,301551.SZ') as ws:
            assert ws.receive_json()['event_type'] == 'control.subscribed'
            assert ws.receive_json()['reason'] == 'NOT_SUBSCRIBED'
            book = ws.receive_json()
            assert book['payload']['symbol'] == '600900.SH'
            pool.status('l2', False)
            assert ws.receive_json()['payload']['quality'] == 'PARTIAL'


def test_fifty_real_testclient_connections_share_latest_pool():
    pool = GatewayPool()
    pool.publish('l1_tick', {'symbol': '600900.SH', 'lastPrice': 10, 'stale': None})
    with TestClient(app(pool)) as client, ExitStack() as connections:
        for _ in range(50):
            ws = connections.enter_context(client.websocket_connect('/ws/quote?symbols=600900.SH'))
            assert ws.receive_json()['event_type'] == 'control.subscribed'
            assert ws.receive_json()['payload']['stale'] is None
        assert pool.active == 50
        assert len(pool.values) == 1
    assert pool.active == 0


def test_recovery_is_bounded_and_unavailable_after_cleanup():
    pool = GatewayPool()
    pool.clean(reason='DAILY_CLEANUP')
    candidate = create_app(pool=pool, l1_symbols=('600900.SH',), l2_symbols=('600900.SH',),
        identity_provider=TrustedIntranetIdentityProvider(), clock=lambda: timestamp('2026-11-02', 15, 40))
    with TestClient(candidate) as client:
        assert client.get('/api/realtime/bars?symbol=600900.SH&limit=1000').status_code == 400
        assert client.get('/api/realtime/bars?symbol=600900.SH').json()['reason'] == 'SESSION_CLEANED'


def test_existing_bar_subscribe_message_and_numeric_wrapper_are_preserved():
    pool = GatewayPool()
    pool.publish('bars', dict(symbol='600900.SH',period='1m',close=10.5,revision=1,
                              label_ns=timestamp('2026-11-02',13,1)))
    with TestClient(app(pool)) as client:
        with client.websocket_connect('/ws/bars') as ws:
            ws.send_json(dict(op='subscribe', source_id='qmt', stream='bars', symbols=['600900.SH'], periods=['1m']))
            assert ws.receive_json()['event_type'] == 'control.subscribed'
            value = ws.receive_json()
            assert value['event_type'] == 'bar.final'
            assert value['payload']['close'] == 10.5


def test_pending_handshake_counts_against_limit_and_releases_on_disconnect():
    pool = GatewayPool()
    from starlette.websockets import WebSocketDisconnect
    import pytest
    with TestClient(app(pool, max_connections=1)) as client:
        with client.websocket_connect('/ws/bars'):
            with pytest.raises(WebSocketDisconnect):
                with client.websocket_connect('/ws/quote?symbols=600900.SH'):
                    pass
        assert pool.pending == 0 and pool.active == 0


def test_recovery_stops_after_final_grace_before_physical_cleanup():
    pool = GatewayPool()
    pool.status('l1',True,source_timeline=state(timestamp('2026-11-02',15,0,3),closed=True,symbol='600900.SH'))
    candidate = create_app(pool=pool, l1_symbols=('600900.SH',), l2_symbols=('600900.SH',),
        identity_provider=TrustedIntranetIdentityProvider(), clock=lambda: timestamp('2026-11-02', 15, 1))
    with TestClient(candidate) as client:
        assert client.get('/api/realtime/bars?symbol=600900.SH').json()['reason'] == 'SESSION_CLOSED'


def test_subscription_scope_can_be_verified_before_market_data_without_claiming_business_ready():
    pool = GatewayPool()
    pool.status('l1', False, plan_verified=True, source_available=True)
    pool.status('l2', False, plan_verified=True, source_available=True)
    with TestClient(app(pool)) as client:
        value = client.get('/api/realtime/subscriptions').json()
        assert value['l1'] == ['301551.SZ', '600900.SH']
        assert value['l2'] == ['600900.SH']
        assert set(value) == {'l1', 'l2'}
        assert client.get('/health').json()['ready'] is False


def test_versioned_http_paths_keep_subscription_shape_and_bounded_history_pagination():
    pool = GatewayPool()
    pool.status('l1', False, plan_verified=True,
        source_timeline=state(timestamp('2026-11-02',13,5),symbol='600900.SH'))
    pool.status('l2', False, plan_verified=True)
    requested = []
    label = timestamp('2026-11-02', 13, 1)
    def restore(day, symbol, period, limit, *, deadline):
        requested.append((symbol, period, deadline))
        return {'bars': [dict(symbol=symbol, period=period, quality='COMPLETE',
                              bar_label_ns=label + offset * 60_000_000_000) for offset in range(2)]}
    with TestClient(app(pool, restore=restore)) as client:
        assert set(client.get('/api/v1/realtime/subscriptions').json()) == {'l1', 'l2'}
        assert client.get('/api/v1/quote/realtime?symbol=600900.SH').json()['source_state'] == 'UNAVAILABLE'
        batch = client.get('/api/v1/quote/realtime/batch?symbols=600900.SH,301551.SZ').json()
        assert batch['count'] == 2
        params = dict(symbols='600900.SH,301551.SZ', periods='1m', limit=1)
        first = client.get('/api/v1/realtime/bars/history', params=params).json()
        # A label-only cursor must not drop another stock at the same label.
        assert len(first['bars']) == 2 and first['has_more']
        assert first['next_label_ns'] == label
        second = client.get('/api/v1/realtime/bars/history', params={**params, 'after_label_ns': label}).json()
        assert len(second['bars']) == 2 and not second['has_more']
        assert len({item[2] for item in requested[:2]}) == 1
        assert client.get('/api/v1/realtime/bars/history',
                          params={**params, 'periods': '1m,1m'}).status_code == 422
        assert client.get('/api/v1/realtime/bars/history',
                          params={**params, 'trade_date': '2026-10-30'}).status_code == 422


def test_history_read_failure_is_visible_and_releases_recovery_slot():
    def failed(*args, **kwargs):
        raise RuntimeError('synthetic unavailable storage')
    pool = GatewayPool()
    pool.status('l1',True,source_timeline=state(timestamp('2026-11-02',13,5),symbol='600900.SH'))
    with TestClient(app(pool, restore=failed)) as client:
        result = client.get('/api/v1/realtime/bars/history?symbols=600900.SH')
        assert result.status_code == 503
        assert pool.recovery_active == 0
