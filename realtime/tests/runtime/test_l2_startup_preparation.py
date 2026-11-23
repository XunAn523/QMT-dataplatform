from dataclasses import replace
from types import SimpleNamespace
import json
from realtime.split_runtime.l2 import L2Lane
from realtime.split_runtime.l2_preparation import prepare_lane
from realtime.split_runtime.protocol import timestamp
from realtime.streaming.contracts import FeedKind,L2BookEvent,PriceLevel
from realtime.tests.streaming.test_l2_book import _raw


def test_preparation_reads_before_first_real_input_without_binding_epoch():
    reads=[];events=[];incidents=[]
    engine=L2Lane(day='2026-11-17',symbols=('600000.SH',),admission=SimpleNamespace(accept=lambda **_:True),
        emit=lambda *args:events.append(args) or True,persist=lambda *_:True,
        incident=lambda *args:incidents.append(args),publish_raw_latest=False)
    result=prepare_lane(engine,lambda key,default=None:reads.append(key) or default,
        now_ns=timestamp('2026-11-17',9),incident=engine.incident)
    assert result['business_inputs']==0 and engine.epoch is None and not events
    assert engine.stats['input']==0 and engine.initial_epoch_prepared
    initial_incidents=len(incidents);initial_reads=list(reads)
    now=timestamp('2026-11-17',9,30)
    fact=_raw(1,1,FeedKind.L2_QUOTE,L2BookEvent(now,'quote',bids=(PriceLevel(10,100),),asks=(PriceLevel(11,100),)))
    fact=replace(fact,raw_payload=json.dumps(dict(feed_kind='l2_quote',event_time_ns=now,
        bids=[dict(price=10,quantity=100)],asks=[dict(price=11,quantity=100)],
        vendor_payload=dict(time=now//1_000_000))).encode())
    engine.ingest(fact,now)
    assert reads==initial_reads and len(incidents)==initial_incidents
    assert engine.stats['input']==engine.stats['fitted']==1 and len(events)==1
    assert engine.epoch==(fact.source_session_id,fact.source_generation)
