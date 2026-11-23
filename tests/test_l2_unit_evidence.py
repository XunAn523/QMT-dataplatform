import base64
import gzip
from hashlib import sha256
import json

import pytest

from scripts.verify.analyze_l2_unit_evidence import read_slice, record_checks


def test_trade_identity_does_not_prove_depth_or_order_units():
    result = record_checks('l2_transaction', dict(price=29.79, volume=200, amount=5958, tradeFlag=2))
    assert result['amount_equals_price_volume'] is True
    assert result['amount_equals_price_volume_100'] is False
    assert record_checks('l2_order', dict(volume=700))['order_unit_verified'] is False
    assert record_checks('l2_quote', dict(askVol=[7770], bidVol=[954]))['depth_unit_verified'] is False


@pytest.mark.parametrize('remainder,expected', [(-50, True), (50, True), (51, False), (-51, False)])
def test_rounding_is_allowed_for_cumulative_volume_only(remainder, expected):
    result = record_checks('l2_quote', dict(volume=1000, pvolume=100000+remainder))
    assert result['cumulative_volume_100_ratio'] is expected
    assert result['depth_unit_verified'] is False


@pytest.mark.parametrize('price,volume,amount', [(0, 200, 0), (29.79, 0, 0), (29.79, 200, None), ('NaN', 100, 1)])
def test_zero_or_missing_trade_cannot_confirm_unit(price, volume, amount):
    result = record_checks('l2_transaction', dict(price=price, volume=volume, amount=amount))
    assert result == dict(unusable_trade=True)


def test_shenzhen_cancellation_not_a_trade_unit_equation():
    assert record_checks('l2_transaction', dict(price=29.79, volume=200, amount=5958, tradeFlag=3)) == dict(excluded_cancel=True)


def test_cumulative_vwap_uses_day_range_not_last_trade():
    result = record_checks('l2_quote', dict(volume=1000, pvolume=100000, amount=2500000,
                                          low=24, high=26, lastPrice=26))
    assert result['amount_per_pvolume_within_day_range'] is True


def fixture_slice(tmp_path, *, bad_frame=False, bad_offset=False):
    event = dict(event_type='raw.latest', payload=dict(feed_kind='l2_transaction', symbol='600900.SH',
                 source_session_id='test', source_generation=1, symbol_period_seq=4,
                 records=[dict(price=29.79, volume=200, amount=5958, tradeFlag=2)]))
    wire = json.dumps(event).encode()
    row = dict(kind='frame', route='/ws/poller/l2/transaction', frame_b64=base64.b64encode(wire).decode(),
               wire_length=len(wire), sha256='0'*64 if bad_frame else sha256(wire).hexdigest(),
               monotonic_ns=1, capture_shard=1, byte_offset=1 if bad_offset else 0)
    body = (json.dumps(row)+'\n').encode()
    path = tmp_path/'capture-0001.jsonl.gz'
    path.write_bytes(gzip.compress(body))
    manifest = tmp_path/'manifest.jsonl'
    entry = dict(shard=1, bytes=path.stat().st_size, logical_bytes=len(body),
                 sha256=sha256(path.read_bytes()).hexdigest(), closed_at='2026-11-06T05:30:00Z')
    manifest.write_text(json.dumps(entry)+'\n')
    return path, manifest


def test_sealed_slice_analysis_keeps_scope_and_never_approves_policy(tmp_path):
    path, manifest = fixture_slice(tmp_path)
    result = read_slice(path, manifest)
    assert result['groups'][0]['checks']['amount_equals_price_volume_true'] == 1
    assert result['groups'][0]['symbol'] == '600900.SH'
    assert result['unit_policy_approved'] is False


@pytest.mark.parametrize('kwargs,reason', [({'bad_frame': True}, 'frame hash'), ({'bad_offset': True}, 'offset')])
def test_tampered_application_evidence_rejected(tmp_path, kwargs, reason):
    path, manifest = fixture_slice(tmp_path, **kwargs)
    with pytest.raises(ValueError, match=reason):
        read_slice(path, manifest)


def test_sealed_hash_mismatch_rejected(tmp_path):
    path, manifest = fixture_slice(tmp_path)
    path.write_bytes(path.read_bytes()+b'x')
    with pytest.raises(ValueError, match='size budget or mismatch'):
        read_slice(path, manifest)


def test_wrong_hundredfold_trade_is_detected_independently():
    result = record_checks('l2_transaction', dict(price=29.79, volume=200, amount=595800, tradeFlag=1))
    assert result['amount_equals_price_volume'] is False
    assert result['amount_equals_price_volume_100'] is True


def test_conflicting_duplicate_identity_is_not_silently_deduplicated(tmp_path):
    path, manifest = fixture_slice(tmp_path)
    first = gzip.decompress(path.read_bytes())
    second = json.loads(first)
    event = json.loads(base64.b64decode(second['frame_b64']))
    event['payload']['records'][0]['volume'] = 300
    wire = json.dumps(event).encode()
    second.update(frame_b64=base64.b64encode(wire).decode(), wire_length=len(wire),
                  sha256=sha256(wire).hexdigest(), byte_offset=len(first))
    body = first + (json.dumps(second)+'\n').encode()
    path.write_bytes(gzip.compress(body))
    entry = json.loads(manifest.read_text())
    entry.update(bytes=path.stat().st_size, logical_bytes=len(body), sha256=sha256(path.read_bytes()).hexdigest())
    manifest.write_text(json.dumps(entry)+'\n')
    with pytest.raises(ValueError, match='conflicting record'):
        read_slice(path, manifest)
