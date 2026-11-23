import base64
from types import SimpleNamespace
from realtime.split_runtime.l2 import L2Lane


def test_slow_record_raw_is_bounded_hash_linked_and_offered_for_each_slow_event():
    incidents=[]
    lane=L2Lane(day='2026-11-02',symbols=('600900.SH',),admission=None,
        emit=lambda *a:True,persist=lambda *a:True,incident=lambda *a:incidents.append(a),tail_diagnostics=True)
    raw=SimpleNamespace(symbol='600900.SH',feed_kind=SimpleNamespace(value='l2_quote'),raw_payload=b'original')
    identity=dict(source_sequence=1,raw_payload_sha256='digest')
    lane._stages={'fit':dict(wall_ns=1_000_000,cpu_ns=900_000)}
    lane._capture_slow(raw,identity,1_200_000,900_000)
    lane._capture_slow(raw,identity,1_200_000,900_000)
    assert len(incidents)==2
    detail=incidents[0][2]
    assert base64.b64decode(detail['raw_payload_base64'])==raw.raw_payload
    assert detail['raw_payload_sha256']=='digest'
    assert detail['raw_omitted_bytes']==0 and detail['stages']['fit']['wall_ns']==1_000_000
    raw.raw_payload=b'x'*65537
    lane._capture_slow(raw,identity,2_000_000,900_000)
    assert incidents[-1][2]['raw_payload_base64'] is None
    assert incidents[-1][2]['raw_omitted_bytes']==65537
    assert len(lane._slow_maxima)<=len(lane.symbols)*3*2
