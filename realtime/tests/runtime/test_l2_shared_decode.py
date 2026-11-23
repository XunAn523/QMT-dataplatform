"""The private decoded document fast path preserves raw and mapping semantics."""
import json
from realtime.providers.qmt.normalizer import normalize_qmt_raw
from realtime.split_runtime.protocol import RawLatest
from realtime.tests.streaming.test_l2_book import _raw
from realtime.streaming.contracts import FeedKind,L2BookEvent,PriceLevel
from dataclasses import replace


def test_shared_decode_matches_independent_projection_without_mutation():
    event=L2BookEvent(event_time_ns=1794292201000000000,kind='quote',
        bids=(PriceLevel(10,100),),asks=(PriceLevel(11,100),))
    raw=_raw(1,1,FeedKind.L2_QUOTE,event)
    body=json.dumps(dict(feed_kind='l2_quote',operation='snapshot',event_time_ns=event.event_time_ns,
        bids=[[10,100]],asks=[[11,100]],vendor_payload=dict(time=1794292201000))).encode()
    raw=replace(raw,l2_book_event=None,raw_payload=body)
    document=json.loads(body);before=json.dumps(document,sort_keys=True)
    old=RawLatest((raw.symbol,));new=RawLatest((raw.symbol,))
    assert old.accept(raw)==new.accept(raw,_document=document)
    assert normalize_qmt_raw(raw)==normalize_qmt_raw(raw,_document=document)
    assert json.dumps(document,sort_keys=True)==before and raw.raw_payload==body
