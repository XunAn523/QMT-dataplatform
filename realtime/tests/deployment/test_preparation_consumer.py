import io
import json
import hashlib
import base64

import pytest
from scripts.verify import prepare_next_session_acceptance as tool


def test_default_is_offline(monkeypatch, capsys):
    monkeypatch.setattr(tool, 'execution_lock', lambda: pytest.fail('execution attempted'))
    assert tool.main([]) == 0
    report=json.loads(capsys.readouterr().out)
    assert report['mode'] == 'DRY_RUN_NO_NETWORK'
    assert report['plan']['symbol']=='601318.SH'
    assert report['plan']['release_reference'] is None
    assert report['plan']['live_release_verified'] is False


def test_explicit_symbol_is_in_offline_plan(capsys):
    assert tool.main(['--symbol','300342.SZ'])==0
    assert json.loads(capsys.readouterr().out)['plan']['symbol']=='300342.SZ'


@pytest.mark.parametrize('symbol',['920189.BJ','601318.SH&feeds=all','../601318','601318'])
def test_invalid_or_l1_only_symbol_rejected_before_network(symbol):
    with pytest.raises(SystemExit):tool.main(['--symbol',symbol])


def test_capture_is_exact_and_budget_includes_base64_and_index():
    sink = io.BytesIO(); capture = tool.Capture(sink)
    raw = b'\x00\xff123'
    capture.record('/ws/raw', raw, received_ns=2**60, monotonic_ns=4)
    row = json.loads(sink.getvalue())
    assert base64.b64decode(row['frame_b64']) == raw
    assert row['wire_sha256'] == hashlib.sha256(raw).hexdigest()
    assert row['recv_at_utc_ns'] == str(2**60)
    assert capture.used == len(sink.getvalue())
    bounded = tool.Capture(io.BytesIO(), limit=capture.used - 1)
    with pytest.raises(ValueError, match='capture_budget'):
        bounded.record('/ws/raw', raw, received_ns=2**60, monotonic_ns=4)
    assert bounded.frames == 0


@pytest.mark.parametrize('bad', ['{"a":NaN}', '{"a":Infinity}'])
def test_non_finite_rejected(bad):
    with pytest.raises(ValueError): tool.strict_json(bad)


def test_first_frame_and_gaps():
    assert tool.classify('/ws/quote', 'quote_snapshot',
                         dict(type='quote_snapshot', partial=False, data={}), first=True)[1] == 'initial_or_control'
    with pytest.raises(ValueError):
        tool.classify('/ws/quote', 'quote_snapshot', dict(type='heartbeat'), first=True)
    with pytest.raises(ValueError):
        tool.classify('/ws/raw', 'control.subscribed', dict(event_type='raw.gap'), first=False)


def test_only_control_never_proves_market(monkeypatch):
    calls, sent = [], []
    tick = [0.0]
    def clock():
        tick[0] += 0.25
        return tick[0]
    class WS:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def send(self, frame): sent.append(json.loads(frame))
        def recv(self, timeout):
            if not calls:
                calls.append(1)
                return json.dumps(dict(event_type='control.subscribed', stream='bars'))
            raise TimeoutError()
    def connect(url, **kwargs):
        assert url == tool.BASE + '/ws/bars'
        assert kwargs['proxy'] is None and kwargs['max_queue'] == 4
        return WS()
    monkeypatch.setattr(tool.shutil, 'disk_usage', lambda _: type('Space', (), {'free': 10**12})())
    result = tool.collect_route('/ws/bars', 'control.subscribed', tool.Capture(io.BytesIO()),
                                seconds=6, global_end=120, connector=connect, clock=clock,symbol='300342.SZ')
    assert result['connectivity'] == 'PASS'
    assert result['market_data'] == 'UNVERIFIED'
    assert len(sent) == 1
    assert sent[0]['symbols']==['300342.SZ']


def test_original_never_sends_subscription(monkeypatch):
    tick = [0.0]
    def clock(): tick[0] += 1; return tick[0]
    class WS:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def send(self, _): pytest.fail('original subscribe forbidden')
        def recv(self, timeout):
            return json.dumps(dict(type='subscribed', history_replay=False, server_ts_ns=123))
    monkeypatch.setattr(tool.shutil, 'disk_usage', lambda _: type('Space', (), {'free': 10**12})())
    result = tool.collect_route('/ws/poller/l2/order', 'subscribed', tool.Capture(io.BytesIO()),
                                seconds=6, global_end=120, connector=lambda *a, **kw: WS(), clock=clock)
    assert result['connectivity'] == 'PASS'


def test_lock_rejects_concurrent_owner(tmp_path, monkeypatch):
    monkeypatch.setattr(tool, 'ROOT', tmp_path)
    with tool.execution_lock():
        with pytest.raises(OSError):
            with tool.execution_lock(): pytest.fail('second owner entered')
    with tool.execution_lock(): pass
