from datetime import datetime
import json
import pytest

from scripts.verify.probe_split_postclose import ALL_ROUTES, probe, validate_postclose, TZ


ACK = dict(event_type='control.subscribed', contract_revision='split-realtime.v1')


def test_postclose_probe_is_serial_bounded_and_cannot_claim_market_pass():
    active, peak, seen = 0, 0, []
    class Socket:
        def __enter__(self):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            self.index = 0
            return self
        def __exit__(self, *args):
            nonlocal active
            active -= 1
        def recv(self, **kwargs):
            self.index += 1
            return json.dumps(ACK if self.index == 1 else dict(event_type='unavailable', reason='SESSION_CLOSED'))
    def connect(url, **kwargs):
        assert kwargs['max_queue'] == 4 and kwargs['max_size'] == 2*1024**2
        assert url.endswith('?symbols=600900.SH')
        return Socket()
    result = probe(connector=connect, clock=lambda: datetime(2026, 11, 3, 16, tzinfo=TZ),
                   frame_sink=lambda route, wire: seen.append((route, wire)))
    assert result['passed'] and set(result['routes']) == set(ALL_ROUTES)
    assert active == 0 and peak == 1 and len(seen) == 12
    assert result['market_correctness'] == 'UNVERIFIED' and not result['g00_unlocked']


@pytest.mark.parametrize('route', ['/ws/bars', '/ws/l2-book'])
def test_derived_business_after_close_is_a_contract_failure(route):
    with pytest.raises(ValueError, match='explicitly close'):
        validate_postclose(route, ACK, dict(event_type='bar.final'))


@pytest.mark.parametrize('hour', [9, 12, 15])
def test_postclose_probe_refuses_market_window(hour):
    with pytest.raises(ValueError, match='postclose'):
        probe(clock=lambda: datetime(2026, 11, 3, hour, tzinfo=TZ))


def test_probe_does_not_reconnect_or_continue_after_contract_failure():
    seen = []
    class Socket:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def recv(self, **kwargs): return json.dumps(dict(event_type='control.resync_required'))
    result = probe(connector=lambda *args, **kwargs: seen.append(args[0]) or Socket(),
                   clock=lambda: datetime(2026, 11, 3, 16, tzinfo=TZ))
    assert not result['passed'] and len(seen) == 1
