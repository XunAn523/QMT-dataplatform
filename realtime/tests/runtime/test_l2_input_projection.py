from dataclasses import replace
from types import SimpleNamespace
import json
from realtime.split_runtime.l2 import L2Lane
from realtime.split_runtime.l2_source_clock import raw_source_time_ns
from realtime.tests.streaming.test_l2_book import _raw
from realtime.streaming.contracts import FeedKind,L2BookEvent,PriceLevel
from realtime.split_runtime.protocol import timestamp

def test_source_day_and_lane_share_one_decoded_document_without_metadata_clone(monkeypatch):
    from realtime.split_runtime.l2_input import decode_document
    import realtime.split_runtime.l2 as module
    monkeypatch.setattr(module,'BOOT_ID','fixture-boot')
    at=timestamp('2026-11-23',10)
    raw=_raw(1,1,FeedKind.L2_QUOTE,L2BookEvent(at,'quote',bids=(PriceLevel(10,100),),asks=(PriceLevel(11,100),)))
    raw=replace(raw,l2_book_event=None,l2_update=None,raw_payload=json.dumps(dict(operation='snapshot',
        event_time_ns=at,bids=[dict(price=10,quantity=100)],asks=[dict(price=11,quantity=100)])).encode())
    count=[];loads=json.loads
    def load(*a,**kw):count.append(1);return loads(*a,**kw)
    monkeypatch.setattr(module.json,'loads',load)
    metadata=raw.metadata;body=raw.raw_payload
    document=decode_document(raw)
    assert raw_source_time_ns(raw,_document=document)==at
    values=[]
    engine=L2Lane(day='2026-11-23',symbols=(raw.symbol,),admission=SimpleNamespace(accept=lambda **_:True),
        emit=lambda s,v:values.append(v) or True,incident=lambda *_:None,publish_raw_latest=False)
    engine.ingest(raw,at,input_received_mono_ns=1,_document=document)
    assert len(count)==1 and engine.stats['fitted']==1
    assert raw.metadata is metadata and '_split_input_received_mono_ns' not in metadata and raw.raw_payload is body
    assert values[0]['bids'][0]['price']==10 and engine.publication_trace['input_mono_ns']==1

def test_invalid_and_typed_inputs_keep_existing_source_time_rules():
    from realtime.split_runtime.l2_input import decode_document
    at=timestamp('2026-11-23',10)
    raw=_raw(1,1,FeedKind.L2_ORDER,L2BookEvent(at,'order',price=10,quantity=100,direction=1,order_id=1,order_type=1))
    assert raw_source_time_ns(raw,_document=None)==at
    assert decode_document(replace(raw,raw_payload=b'{"event_time_ns":1,"bad":NaN}')) is None
