from dataclasses import replace
import json
import pytest
from realtime.split_runtime.book_ipc import prepare_wire,decode_book
from realtime.runtime.zmq_live_bus import LiveMessage,ZmqLiveBusError
from realtime.split_runtime.infra import encode
from realtime.tests.runtime.test_precise_book_attribution import trace


def test_v2_preserves_exact_public_body_and_all_same_event_clocks():
    value=dict(kind='data',stream='l2_book',cache_reset_epoch_ns=123,timing=trace(),
        payload=dict(symbol='600900.SH',book_sequence=1,text='盘口',quality='PARTIAL'))
    body=encode(value['payload']);wire=prepare_wire(value,body,format='l2-prepared-book.v2')
    old=prepare_wire(value,body)
    assert len(wire.header)<len(old.header)
    message=LiveMessage(topic='split.l2',sequence=7,payload={},producer_replica_id='split-l2',
        binary_header=wire.header,binary_payload=body,received_mono_ns=99)
    result=decode_book(message)
    assert result.payload==value and result.prepared_book.body is body
    assert result.producer_replica_id==message.producer_replica_id and result.received_mono_ns==99
    for header in (wire.header[:-1],wire.header+b'junk',b'DPB2\x00'+b'\xff'*40):
        with pytest.raises(ZmqLiveBusError):decode_book(replace(message,binary_header=header))


@pytest.mark.parametrize('timing',[dict(boot_id='x'*1025),dict(input_mono_ns=True),dict(unknown_clock=1)])
def test_v2_rejects_unbounded_or_unknown_metadata(timing):
    with pytest.raises(ValueError):prepare_wire(dict(kind='data',stream='l2_book',timing=timing),b'{}',format='l2-prepared-book.v2')
