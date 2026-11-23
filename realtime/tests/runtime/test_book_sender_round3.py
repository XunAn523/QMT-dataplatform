import json
from realtime.split_runtime.gateway import BookPublication
from realtime.split_runtime.infra import encode


def test_one_timestamp_conversion_builds_one_exact_text_frame():
    value=dict(symbol='600900.SH',quality='PARTIAL',quality_reasons=['盘口😀'],bids=[],asks=[])
    publication=BookPublication(1,value,encode(value))
    body,size=publication.wire_frame(1794985199000000000)
    assert body==publication.wire_text(1794985199000000000)
    assert size==len(body.encode('utf8'))
    assert json.loads(body)['payload']==value
    assert publication.cache_bytes>=len(publication.payload_text.encode())+len(publication.wire_prefix.encode())
