import json
from types import SimpleNamespace
import pytest

from realtime.split_runtime.l2_output import encode_message, publish_encoded
from realtime.runtime.zmq_live_bus import LIVE_WIRE_VERSION


def test_book_wire_is_identical_and_sent_once_without_reencoding(monkeypatch):
    value = {'kind': 'data', 'stream': 'l2_book', 'payload': {'symbol': '600900.SH', 'bids': []}}
    original = json.dumps
    calls = []
    monkeypatch.setattr(json, 'dumps', lambda *a, **k: calls.append(1) or original(*a, **k))
    body = encode_message(value)
    sent = []
    publisher = SimpleNamespace(_max_json_payload_bytes=4096,
        _cached_topic_bytes=lambda topic: topic.encode(), _transport_header=lambda seq: str(seq).encode(),
        _send=lambda frames: sent.append(frames) or True)
    assert publish_encoded(publisher, 7, body)
    assert calls == [1]
    assert sent == [(b'split.l2', b'7', body)]
    assert json.loads(body) == {'version': LIVE_WIRE_VERSION, 'payload': value}


def test_prepared_output_rejects_nonfinite_oversize_and_invalid_sequence():
    with pytest.raises(ValueError): encode_message({'bad': float('nan')})
    publisher = SimpleNamespace(_max_json_payload_bytes=2)
    with pytest.raises(ValueError): publish_encoded(publisher, 1, b'long')
    with pytest.raises(ValueError): publish_encoded(publisher, 0, b'{}')
