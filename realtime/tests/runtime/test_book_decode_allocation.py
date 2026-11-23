from realtime.runtime.zmq_live_bus import LiveMessage,ZmqLiveSubscriber
from realtime.split_runtime.book_ipc import prepare_wire
from realtime.split_runtime.gateway_ipc import L2BookSubscriber
from realtime.split_runtime.infra import encode


def test_binary_decode_constructs_one_message_and_retains_local_readiness(monkeypatch):
    import realtime.split_runtime.book_ipc as ipc
    wire=prepare_wire(dict(kind='data',stream='l2_book'),encode(dict(symbol='600900.SH')),
        format=ipc.FORMAT_V2)
    message=LiveMessage(topic='split.l2',sequence=1,payload={},producer_replica_id='split-l2',
        binary_header=wire.header,binary_payload=wire.body,received_mono_ns=20)
    monkeypatch.setattr(ZmqLiveSubscriber,'_decode',lambda *a,**k:message)
    calls=[];original=ipc.BookLiveMessage.__init__
    def counted(self,*args,**kwargs):calls.append(1);original(self,*args,**kwargs)
    monkeypatch.setattr(ipc.BookLiveMessage,'__init__',counted)
    subscriber=object.__new__(L2BookSubscriber);subscriber.activity=None
    subscriber._readiness_observed_ns=10
    result=subscriber._decode([])
    assert len(calls)==1
    assert result.readiness_observed_mono_ns==10
    assert result.decode_completed_mono_ns>=20
    assert subscriber._readiness_observed_ns is None
